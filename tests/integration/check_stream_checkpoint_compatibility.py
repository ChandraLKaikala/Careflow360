"""Exercise CareFlow state with PySpark 3.5+ and local disposable checkpoints."""
import ast, json
from pathlib import Path
from shutil import copytree
from tempfile import TemporaryDirectory
from pyspark.errors import StreamingQueryException
from pyspark.sql import SparkSession, functions as F


def main():
    root_dir = Path(__file__).resolve().parents[2]
    spark=SparkSession.builder.master("local[1]").appName("careflow-transition").config("spark.ui.enabled","false").config("spark.sql.shuffle.partitions","1").config("spark.sql.session.timeZone","UTC").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    schema="event_id STRING, patient_id STRING, encounter_id STRING, event_ts TIMESTAMP, _ingest_ts TIMESTAMP"
    contract="event_ts IS NOT NULL AND _ingest_ts IS NOT NULL AND event_ts <= _ingest_ts + INTERVAL 5 MINUTES"
    silver=ast.parse((root_dir / "src/pipelines/02_silver.py").read_text(encoding="utf-8"))
    scope={"F":F,"PLAUSIBLE_EVENT_TIME":contract,"BRONZE_SOURCE_SCHEMA":""}
    names={"deduplicated_event_stream","adt_sequence"}
    nodes=[item for item in silver.body if (isinstance(item,ast.FunctionDef) and item.name in names)
           or (isinstance(item,ast.Assign) and ast.unparse(item.targets[0]) == "VALID_EVENT_KEYS")]
    exec(compile(ast.Module(body=nodes,type_ignores=[]),"careflow_silver","exec"),scope)

    def timed(eid,hour,ingest_hour=None):
        return {"event_id":eid,"patient_id":"patient","encounter_id":"encounter",
                "event_ts":hour,"_ingest_ts":ingest_hour or hour}

    def write(folder,num,records):
        with (folder/f"{num}.json").open("w") as f:
            for row in records:
                f.write(json.dumps(row)+"\n")

    def check(profile):
        with TemporaryDirectory(prefix=f"careflow-{profile}-") as temp:
            root=Path(temp)
            incoming,processed,checkpoint=(root/n for n in ("incoming","out","check"))
            incoming.mkdir()
            stream=spark.readStream.schema(schema).json(str(incoming))
            stream.createOrReplaceTempView("bronze_fixture")
            scope.update(spark=spark,STATE_PROFILE=profile)
            def run(df, checkpoint_dir=checkpoint, output_dir=processed):
                query=df.writeStream.format("json").option("checkpointLocation",str(checkpoint_dir)).trigger(availableNow=True).start(str(output_dir))
                assert query.awaitTermination(80),query.status
                return [operator for batch in query.recentProgress for operator in batch["stateOperators"]]
            write(incoming,1,[timed("original","2026-12-10T12:00:00Z")])
            if profile=="legacy":
                # Load the pre-change query, then reuse its checkpoint with the
                # exact production filter inserted before the stateful operator.
                run(stream.withWatermark("event_ts","1 day").dropDuplicates(["event_id"]))
            else:
                run(scope["deduplicated_event_stream"]("bronze_fixture"))
            write(incoming,2,[
                timed("future","2031-01-01T00:00:00Z","2026-12-10T12:30:00Z"),
                timed("original","2026-12-10T12:00:00Z","2026-12-10T12:30:00Z"),
                dict(timed("blank_encounter","2026-12-10T12:00:00Z"), encounter_id=" "),
                dict(timed("missing_patient","2026-12-10T12:00:00Z"), patient_id=None),
            ])
            run(scope["deduplicated_event_stream"]("bronze_fixture"))
            write(incoming,3,[timed("valid_late","2026-12-10T11:00:00Z","2026-12-11T15:00:00Z")])
            run(scope["deduplicated_event_stream"]("bronze_fixture"))
            records=spark.read.json(str(processed)).select("event_id").collect()
            assert sorted(row.event_id for row in records)==["original","valid_late"],records
            print(profile,"checkpoint resumed, duplicate suppressed, future rejected and legitimate late event preserved",flush=True)
            write(incoming, 4, [timed("watermark_advance", "2026-12-14T12:00:00Z")])
            metrics = run(scope["deduplicated_event_stream"]("bronze_fixture"))
            assert metrics, "Spark did not report streaming state operator metrics"
            total = metrics[-1]["numRowsTotal"]
            removed = sum(item["numRowsRemoved"] for item in metrics)
            if profile == "legacy":
                assert (total, removed) == (3, 0), (total, removed)
            else:
                assert (total, removed) == (1, 2), (total, removed)
            published = spark.read.json(str(processed)).select("event_id").collect()
            assert sorted(row.event_id for row in published) == ["original", "valid_late", "watermark_advance"]
            print(f"{profile} after watermark advance has {total} retained keys and {removed} evicted keys", flush=True)
            if profile == "legacy":
                # Test the rejected in-place switch on disposable copies, then
                # prove the original checkpoint can consume the same input.
                cloned_checkpoint = root / "cloned-checkpoint"
                cloned_output = root / "cloned-output"
                copytree(checkpoint, cloned_checkpoint)
                copytree(processed, cloned_output)
                final_event = "after_rejected_migration"
                write(incoming, 5, [timed(final_event, "2026-12-14T13:00:00Z")])
                scope["STATE_PROFILE"] = "isolated_v2"
                try:
                    run(scope["deduplicated_event_stream"]("bronze_fixture"), cloned_checkpoint, cloned_output)
                except StreamingQueryException as error:
                    message = str(error)
                    assert any(code in message for code in (
                        "StateSchemaNotCompatible", "STATE_STORE_VALUE_SCHEMA_NOT_COMPATIBLE",
                        "STREAMING_STATEFUL_OPERATOR_NOT_MATCH_IN_STATE_METADATA",
                    )), message
                else:
                    raise AssertionError("Spark unexpectedly accepted the incompatible stateful operator change")
                finally:
                    scope["STATE_PROFILE"] = "legacy"
                run(scope["deduplicated_event_stream"]("bronze_fixture"))
                resumed = spark.read.json(str(processed)).select("event_id").collect()
                assert sorted(row.event_id for row in resumed) == [final_event, "original", "valid_late", "watermark_advance"]
                print("Legacy checkpoint cloned migration rejected and original checkpoint resumed without data loss", flush=True)
            else:
                # An additive, nullable payload field leaves the deduplication
                # keys and stored value layout unchanged.
                evolved = spark.readStream.schema(schema + ", source_note STRING").json(str(incoming))
                evolved.createOrReplaceTempView("bronze_fixture")
                extra = timed("after_additive_schema", "2026-12-14T13:00:00Z")
                extra["source_note"] = "new-payload-field"
                write(incoming, 5, [extra])
                run(scope["deduplicated_event_stream"]("bronze_fixture"))
                output = {row.event_id: row.source_note for row in
                          spark.read.json(str(processed)).select("event_id", "source_note").collect()}
                assert output == {
                    "after_additive_schema": "new-payload-field",
                    "original": None, "valid_late": None, "watermark_advance": None,
                }, output
                print("Bounded checkpoint resumed after adding a nullable payload field", flush=True)

    check("legacy")
    check("isolated_v2")
    scope["STATE_PROFILE"]="isolated_v2"
    events=spark.createDataFrame([
        ("A01_ADMIT","2026-12-10T12:00:00Z","z"),
        ("A02_TRANSFER","2026-12-10T12:00:00Z","y"),
        ("A03_DISCHARGE","2026-12-10T12:00:00Z","a"),
    ],"event_type STRING,event_ts STRING,event_id STRING").withColumn("event_ts",F.to_timestamp("event_ts"))
    ordered=events.orderBy(scope["adt_sequence"]()).select("event_type").collect()
    assert [row.event_type for row in ordered]==["A01_ADMIT","A02_TRANSFER","A03_DISCHARGE"]
    print("Isolated struct sequence orders equal-time events admit → transfer → discharge",flush=True)
    spark.stop()


if __name__ == "__main__":
    main()

"""Exercise CareFlow state with PySpark 3.5+ and local disposable checkpoints."""
import argparse, ast, hashlib, json, os, platform, runpy
from pathlib import Path
from shutil import copytree
from tempfile import TemporaryDirectory
from pyspark.errors import StreamingQueryException
from pyspark.sql import SparkSession, functions as F


def main(evidence_path=None):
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
    identity_query = runpy.run_path(str(root_dir / "scripts/verify_bounded_state_candidate.py"))["event_identity_query"]
    evidence = {"execution": "LOCAL_GENERATED_SPARK_NOT_NATIVE_DATABRICKS", "python": platform.python_version(),
                "spark": spark.version, "profiles": {}, "source_sha256": {
                    name: hashlib.sha256((root_dir / name).read_bytes()).hexdigest()
                    for name in ("src/pipelines/02_silver.py", "scripts/verify_bounded_state_candidate.py",
                                 "tests/integration/check_stream_checkpoint_compatibility.py")}}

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
            evidence["profiles"][profile] = {"rows_retained": total, "rows_evicted": removed,
                "memory_used_bytes": metrics[-1]["memoryUsedBytes"],
                "state_metric_scope": "Disposable local checkpoint at the recorded watermark advance; not native quota/cost evidence"}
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

            # A repeated old timestamp after the state horizon is dropped, as
            # is a previously unseen valid late record. Retained Bronze must
            # distinguish the harmless replay from the genuinely missing row.
            before_late = sorted(row.event_id for row in spark.read.json(str(processed)).collect())
            write(incoming, 6, [timed("original", "2026-12-10T12:00:00Z", "2026-12-14T13:30:00Z"),
                                timed("late_recovery", "2026-12-10T10:00:00Z", "2026-12-14T13:30:00Z")])
            late_metrics = run(scope["deduplicated_event_stream"]("bronze_fixture"))
            after_late = sorted(row.event_id for row in spark.read.json(str(processed)).collect())
            assert after_late == before_late
            dropped = sum(item.get("numRowsDroppedByWatermark", 0) for item in late_metrics)
            assert dropped >= 2, late_metrics

            # Rehearse a fresh state from retained history in event-time order.
            # The file source emulates ordered initial ingestion; it does not
            # certify native Delta withEventTimeOrder or managed AUTO CDC.
            retained = spark.read.schema(schema + ", source_note STRING").json(str(incoming))
            legal = retained.where(contract).where(scope["VALID_EVENT_KEYS"])
            ordered = sorted((row.asDict() for row in legal.collect()),
                             key=lambda row: (row["event_ts"], row["event_id"], row["_ingest_ts"]))
            history = root / "ordered-history"
            history.mkdir()
            for number, row in enumerate(ordered):
                path = history / f"{number:04}.json"
                path.write_text(json.dumps(row, default=lambda value: value.isoformat()) + "\n")
                os.utime(path, (1000 + number, 1000 + number))
            historical_stream = (spark.readStream.schema(schema + ", source_note STRING")
                                 .option("maxFilesPerTrigger", 1).json(str(history)))
            historical_stream.createOrReplaceTempView("bronze_history_fixture")
            scope["STATE_PROFILE"] = "isolated_v2"
            try:
                run(scope["deduplicated_event_stream"]("bronze_history_fixture"),
                    root / "history-checkpoint", root / "history-output")
            finally:
                scope["STATE_PROFILE"] = profile
            recovered = spark.read.json(str(root / "history-output")).select("event_id")
            recovered_ids = sorted(row.event_id for row in recovered.collect())
            assert recovered_ids == sorted([*before_late, "late_recovery"]), recovered_ids
            live_ids = spark.read.json(str(processed)).select("event_id")
            assert recovered.exceptAll(live_ids).count() == 1
            assert live_ids.exceptAll(recovered).count() == 0
            evidence["profiles"][profile].update(late_rows_dropped=dropped, recovered_event="late_recovery",
                recovery_candidate_only=1, recovery_live_only=0,
                recovery_acceptance="BLOCKED_PARITY_DIFFERENCE_REQUIRES_EXPLICIT_RECONCILIATION")

            # Reusing an ID with a newer timestamp after eviction is not an
            # identical delivery. Bounded state may emit it; permanent Bronze
            # identity reconciliation must reject the changed payload.
            write(incoming, 7, [timed("original", "2026-12-14T14:00:00Z")])
            run(scope["deduplicated_event_stream"]("bronze_fixture"))
            emitted = spark.read.json(str(processed)).where("event_id = 'original'").count()
            assert emitted == (1 if profile == "legacy" else 2), emitted
            all_retained = spark.read.schema(schema + ", source_note STRING").json(str(incoming))
            all_retained.createOrReplaceTempView("retained_bronze_fixture")
            repeated, conflicts = spark.sql(identity_query("retained_bronze_fixture", all_retained.columns)).first()
            assert repeated == 1 and conflicts == 1, (repeated, conflicts)
            evidence["profiles"][profile].update(beyond_window_reused_id_emissions=emitted,
                retained_identity_conflicts=conflicts, conflicting_reuse_acceptance="REJECTED")
            print(f"{profile}: old replay dropped; retained late event recovered only in fresh state; changed-time ID conflict rejected", flush=True)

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
    evidence["equal_time_adt_sequence"] = [row.event_type for row in ordered]
    evidence["native_limit"] = "Managed Delta seeding, AUTO CDC intervals, effective grants, checkpoint ownership and native resource telemetry require separately authorized isolated execution."
    if evidence_path:
        with evidence_path.open("x", encoding="utf-8") as output:
            json.dump(evidence, output, indent=2)
            output.write("\n")
    spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--evidence-json", type=Path)
    main(parser.parse_args().evidence_json)

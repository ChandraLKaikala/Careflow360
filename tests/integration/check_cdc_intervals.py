"""Generated full-sequence tests for the migration SQL. No Lakeflow or workspace access."""
import sys
from pathlib import Path

from pyspark.sql import SparkSession

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
from verify_bounded_state_candidate import cdc_integrity_query


def check(spark):
    # Independent expected intervals. Two transfers share both time and rank.
    spark.sql("""
        SELECT *, timestamp '2026-01-01 12:00:00' AS event_ts,
               timestamp '2026-01-01 12:01:00' AS _ingest_ts
        FROM VALUES ('p','e','z','A01_ADMIT'), ('p','e','b','A02_TRANSFER'),
                    ('p','e','a','A02_TRANSFER'), ('p','e','0','A03_DISCHARGE'),
                    ('p','other','c','A01_ADMIT')
        AS input(patient_id, encounter_id, event_id, event_type)
    """).createOrReplaceTempView("events")
    spark.sql("""
        SELECT 'p' AS patient_id, encounter_id, event_id,
               named_struct('event_ts', ts, 'adt_precedence', pri, 'event_id', event_id) AS __START_AT,
               CASE WHEN next_event IS NOT NULL THEN named_struct(
                   'event_ts', ts, 'adt_precedence', next_pri, 'event_id', next_event) END AS __END_AT
        FROM VALUES ('e','z',1,2,'a'), ('e','a',2,2,'b'), ('e','b',2,3,'0'),
                    ('e','0',3,NULL,NULL), ('other','c',1,NULL,NULL)
        AS expected(encounter_id,event_id,pri,next_pri,next_event)
        CROSS JOIN (SELECT timestamp '2026-01-01 12:00:00' AS ts)
    """).createOrReplaceTempView("history")

    def counts(adt="SELECT * FROM events", cdc="SELECT * FROM history"):
        spark.sql(adt).createOrReplaceTempView("candidate_adt")
        spark.sql(cdc).createOrReplaceTempView("candidate_history")
        return tuple(spark.sql(cdc_integrity_query("candidate_adt", "candidate_history")).first())

    assert counts() == (5, 5, 0)
    for endpoint in ("__START_AT", "__END_AT"):
        for field, bad in (("adt_precedence", "1"), ("event_id", "'wrong'")):
            broken = f"""CASE WHEN event_id = 'a' THEN named_struct(
                'event_ts', {endpoint}.event_ts,
                'adt_precedence', {bad if field == 'adt_precedence' else endpoint + '.adt_precedence'},
                'event_id', {bad if field == 'event_id' else endpoint + '.event_id'})
                ELSE {endpoint} END"""
            fields = [f"{broken} AS {key}" if key == endpoint else key for key in ("__START_AT", "__END_AT")]
            assert counts(cdc=f"SELECT patient_id, encounter_id, event_id, {','.join(fields)} FROM history") == (5, 5, 1)
    assert counts(adt="SELECT * FROM events UNION ALL SELECT * FROM events WHERE event_id='c'") == (6, 5, 1)
    assert counts(adt="""SELECT * FROM events UNION ALL
        SELECT patient_id, encounter_id, NULL, event_type, event_ts, _ingest_ts FROM events
        UNION ALL SELECT patient_id, encounter_id, event_id, event_type, event_ts, NULL FROM events
    """) == (5, 5, 0)
    assert counts(cdc="""SELECT * FROM history WHERE event_id != '0'
        UNION ALL SELECT * FROM history WHERE event_id = 'c'""") == (5, 5, 1)


if __name__ == "__main__":
    session = (SparkSession.builder.master("local[1]").appName("careflow-cdc-receipt")
               .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "1")
               .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    try:
        check(session)
        print("Full sequence and ADT identity checks passed on generated local Spark rows.")
    finally:
        session.stop()

"""Execute the retrospective forecast SQL on six-day synthetic census and ADT fixtures."""
from pathlib import Path
from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parents[2]
spark = (SparkSession.builder.master("local[2]").appName("CareFlow retrospective census acceptance")
         .config("spark.ui.enabled", "false").config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", "2").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
try:
    spark.sql("""CREATE TEMP VIEW census_fixture AS
      SELECT snapshot_day, timestampadd(HOUR,12,cast(snapshot_day AS TIMESTAMP)) observed_at,
             department, cast(0 AS BIGINT) occupied_beds, capacity
      FROM (SELECT explode(array(date'2026-11-01',date'2026-11-05',date'2026-11-06',
                                 date'2026-11-07',date'2026-11-08',date'2026-11-09')) snapshot_day)
      CROSS JOIN VALUES ('Emergency',80),('Observation',60),('Medical',60),('Surgical',60),
                        ('ICU',40),('Telemetry',40) AS departments(department,capacity)
      WHERE NOT(snapshot_day=date'2026-11-09' AND department='ICU')""")
    spark.sql("""CREATE TEMP VIEW triage_fixture AS SELECT 'P' patient_id,'E' encounter_id,'triage1' event_id,
                 timestamp'2026-11-09 08:00:00' event_ts,timestamp'2026-11-09 09:00:00' _ingest_ts""")
    spark.sql("""CREATE TEMP VIEW adt_fixture AS SELECT 'P' patient_id,'E' encounter_id,'adt1' event_id,
                 timestamp'2026-11-09 08:30:00' event_ts,timestamp'2026-11-09 09:00:00' _ingest_ts,
                 'landing' _source_file, 'A01_ADMIT' event_type,'ICU' department,'I1' bed_id""")
    query = (ROOT / "sql/evaluate_occupancy_forecast.sql").read_text()
    for deployed, fixture in (("workspace.careflow360_gold.department_daily_occupancy", "census_fixture"),
                              ("workspace.careflow360_silver.triage", "triage_fixture"),
                              ("workspace.careflow360.bronze_adt", "adt_fixture")):
        query = query.replace(deployed, fixture)
    # Materialize individual CTEs in order on the tiny local JVM so repeated
    # references don't multiply the local planner tree. The actual SELECTs are unchanged.
    import re
    query = query[query.index("WITH settings AS ("):]
    pattern = r"(?:WITH |\), )([a-z_]+)(?:\(([^)]*)\))? AS \(\n"
    pieces = list(re.finditer(pattern, query))
    for idx, match in enumerate(pieces):
        final = idx == len(pieces) - 1
        end = query.index("\n)\nSELECT * FROM metrics", match.end()) if final else pieces[idx+1].start()
        select = query[match.end():end].strip()
        result = spark.sql(select, args={"first_day": "2026-11-07", "end_day": "2026-11-10"})
        if match[2]:
            result = result.toDF(*[c.strip() for c in match[2].split(",")])
        spark.createDataFrame(result.collect(), result.schema).createOrReplaceTempView(match[1])
    metrics = spark.table("metrics").where("department='All departments'").collect()
    assert len(metrics) == 3 and all((r.evaluated_forecast_days, r.evaluated_department_days, r.mae_beds)
                                     == (1, 6, 0.0) for r in metrics)
    print("Three methods shared one eligible origin and six department targets; partial census plus ADT did not qualify.")
finally:
    spark.stop()

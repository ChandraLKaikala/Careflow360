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
    # Neither the blank ADT identity on 11/08 nor the blank triage identity
    # on 11/07 can create an occupied bed in the reconstructed census.
    spark.sql("""CREATE TEMP VIEW triage_fixture AS SELECT * FROM VALUES
                 ('P','E','triage1',timestamp'2026-11-09 08:00:00',timestamp'2026-11-09 09:00:00'),
                 ('Q','F','triage2',timestamp'2026-11-08 08:00:00',timestamp'2026-11-08 09:00:00'),
                 ('R','G',' ',timestamp'2026-11-07 08:00:00',timestamp'2026-11-07 09:00:00')
                 AS t(patient_id, encounter_id, event_id, event_ts, _ingest_ts)""")
    spark.sql("""CREATE TEMP VIEW adt_fixture AS SELECT * FROM VALUES
                 ('P','E','adt1',timestamp'2026-11-09 08:30:00',timestamp'2026-11-09 09:00:00','landing','A01_ADMIT','ICU','I1'),
                 ('Q','F','  ',timestamp'2026-11-08 08:30:00',timestamp'2026-11-08 09:00:00','landing','A01_ADMIT','ICU','I2'),
                 ('R','G','adt3',timestamp'2026-11-07 08:30:00',timestamp'2026-11-07 09:00:00','landing','A01_ADMIT','ICU','I3')
                 AS a(patient_id, encounter_id, event_id, event_ts, _ingest_ts, _source_file, event_type, department, bed_id)""")
    query = (ROOT / "sql/evaluate_occupancy_forecast.sql").read_text()
    for deployed, fixture in (("workspace.careflow360_gold.department_daily_occupancy", "census_fixture"),
                              ("workspace.careflow360_silver.triage", "triage_fixture"),
                              ("workspace.careflow360.bronze_adt", "adt_fixture")):
        query = query.replace(deployed, fixture)
    metrics = [r for r in spark.sql(query, args={"first_day": "2026-11-07", "end_day": "2026-11-10"}).collect()
               if r.department == 'All departments']
    assert len(metrics) == 3 and all((r.evaluated_forecast_days, r.evaluated_department_days, r.mae_beds)
                                     == (1, 6, 0.0) for r in metrics)
    print("Three methods shared one eligible origin and six department targets; partial census plus ADT did not qualify.")
finally:
    spark.stop()

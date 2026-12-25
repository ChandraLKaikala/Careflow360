"""Execute the optional notebook's SQL builders against bounded synthetic Spark data."""
import ast
import os
from pathlib import Path
import unittest


SOURCE = Path(__file__).resolve().parents[1] / "src/notebooks/07_ai_functions.py"


def sql_builders():
    names = {"admission_hourly_sql", "admissions_forecast_sql",
             "complaint_category_sql", "executive_kpis_sql"}
    nodes = [node for node in ast.parse(SOURCE.read_text()).body if getattr(node, "name", "") in names]
    scope = {}
    exec(compile(ast.Module(body=nodes, type_ignores=[]), str(SOURCE), "exec"), scope)
    return scope


class DemoAnalyticsContracts(unittest.TestCase):
    def test_sql_builders_keep_coverage_and_snapshot_checks(self):
        builders = sql_builders()
        forecast = builders["admissions_forecast_sql"]("synthetic_flows")
        self.assertIn("FROM synthetic_flows", forecast)
        self.assertIn("COUNT(o.admissions) = 6", forecast)
        self.assertIn("date_trunc('HOUR', current_timestamp()) - INTERVAL 1 HOUR", forecast)
        self.assertIn("COUNT(DISTINCT trim(patient_id))", builders["executive_kpis_sql"]("synthetic_patients"))


@unittest.skipUnless(os.getenv("CAREFLOW_RUN_SPARK_ANALYTICS") == "1", "Dedicated local Spark contract")
class SparkDemoAnalytics(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession
        cls.spark = (SparkSession.builder.master("local[1]").appName("CareFlow demo analytics")
                     .config("spark.ui.enabled", "false").config("spark.sql.session.timeZone", "UTC")
                     .config("spark.sql.shuffle.partitions", "1").getOrCreate())
        cls.addClassCleanup(cls.spark.stop)
        cls.builders = sql_builders()

    def test_only_canonical_closed_hours_can_supply_a_forecast(self):
        def execute(rows):
            query = self.builders["admissions_forecast_sql"]("synthetic_flows")
            query = query.replace("current_timestamp()", "TIMESTAMP '2026-01-01 07:20:00'")
            return self.spark.sql(f"""
                WITH synthetic_flows AS (
                  SELECT * FROM VALUES {rows} AS flows(event_hour, department, event_type, event_count)
                )
                SELECT *, hour(forecast_hour) AS forecast_hour_utc FROM ({query}) ORDER BY forecast_hour
            """).collect()

        rows = ", ".join(f"(TIMESTAMP '2026-01-01 0{hour}:00:00', 'ED', 'A01_ADMIT', 4)"
                         for hour in range(1, 7))
        open_hour = "(TIMESTAMP '2026-01-01 07:00:00', 'ED', 'A01_ADMIT', 999)"
        result = execute(rows + ", " + open_hour)
        self.assertEqual(len(result), 12)
        self.assertEqual([row.observed_hours for row in result], [6] * 12)
        self.assertEqual([float(row.estimated_admissions_per_hour) for row in result], [4.0] * 12)
        self.assertEqual(result[0].forecast_hour_utc, 7)
        duplicate = "(TIMESTAMP '2026-01-01 01:00:00', 'ED', 'A01_ADMIT', 4)"
        invalid = execute(rows + ", " + duplicate)
        self.assertEqual({row.observed_hours for row in invalid}, {5})
        self.assertEqual({row.estimated_admissions_per_hour for row in invalid}, {None})
        transfer_only = execute(rows.replace("01:00:00', 'ED', 'A01_ADMIT'",
                                             "01:00:00', 'ED', 'A02_TRANSFER'"))
        self.assertEqual({row.observed_hours for row in transfer_only}, {5})
        self.assertEqual({row.estimated_admissions_per_hour for row in transfer_only}, {None})

    def test_executive_kpi_requires_distinct_known_patient_rows(self):
        query = self.builders["executive_kpis_sql"]("synthetic_patients")
        def execute(rows):
            return self.spark.sql(f"""
                WITH synthetic_patients AS (
                  SELECT * FROM VALUES {rows} AS p(patient_id, is_currently_admitted, current_department, triage_acuity)
                ) SELECT * FROM ({query})
            """).collect()
        self.assertEqual(execute("('p1', true, 'ICU', 1), ('p2', false, 'ED', 8)")[0].icu_patients, 1)
        self.assertEqual(execute("('p1', true, 'ICU', 1), ('p1', true, 'ED', 2)"), [])
        self.assertEqual(execute("('p1', CAST(NULL AS BOOLEAN), 'ICU', 1)"), [])

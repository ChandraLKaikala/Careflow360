"""Optional local UI checks with the locked App packages and generated aggregates."""

from contextlib import nullcontext
import os
from pathlib import Path
import sys
import unittest
from unittest.mock import Mock, patch

import pandas as pd
from streamlit.testing.v1 import AppTest

SRC = Path(__file__).resolve().parent / "src"
sys.path.insert(0, str(SRC))
from app_helpers import AppSettings, build_queries


class DashboardTest(unittest.TestCase):
    def setUp(self):
        # Streamlit caches across AppTest instances. Isolate each test by warehouse.
        bindings = {
            "DATABRICKS_HOST": "https://fixture.cloud.databricks.com",
            "DATABRICKS_WAREHOUSE_ID": self._testMethodName,
            "COMMAND_CENTER_TABLE": "fixture.gold.hospital_command_center",
            "PATIENT_360_TABLE": "fixture.gold.patient_360",
            "ALERTS_TABLE": "fixture.gold.live_alerts",
            "FLOW_TABLE": "fixture.gold.department_hourly",
        }
        self.enterContext(patch.dict(os.environ, bindings))
        self.enterContext(patch("databricks.sdk.core.Config"))
        cursor = Mock()
        connection = Mock()
        connection.cursor.return_value = nullcontext(cursor)
        self.enterContext(patch("databricks.sql.connect", return_value=nullcontext(connection)))
        self.queries = build_queries(AppSettings.from_env(bindings))
        self.now = pd.Timestamp.now(tz="UTC").floor("h")
        self.rows = {
            self.queries.kpi: ("active_patients ed_patients icu_patients operational_alert_patients snapshot_ts",
                               [(5, 2, 3, 0, self.now)]),
            self.queries.census: ("department patients", [("Emergency", 2), ("ICU", 3)]),
            self.queries.alerts: ("event_hour source alert_records fall_records",
                                  [(self.now, "sample", 2, 0)]),
            self.queries.flow: ("event_hour event_type events", [(self.now, "sample", 1)]),
        }

        def execute(statement):
            columns, rows = self.rows[statement]
            if isinstance(rows, Exception):
                raise rows
            cursor.description = [(name,) for name in columns.split()]
            cursor.fetchmany.side_effect = lambda limit: rows[:limit]

        cursor.execute.side_effect = execute
        self.execute = cursor.execute
        self.app = AppTest.from_file(str(SRC / "app.py"), default_timeout=15)

    def render(self, *, refresh=False, reads=4, charts=3):
        self.execute.reset_mock()
        if refresh:
            self.app.button[0].click()
        with self.assertNoLogs("streamlit.deprecation_util", level="WARNING"):
            self.app.run()
        self.assertFalse(self.app.exception)
        self.assertFalse(self.app.error)
        self.assertEqual(self.execute.call_count, reads)
        self.assertEqual(len(self.app.get("vega_lite_chart")), charts)
        return [warning.value for warning in self.app.warning]

    def test_cache_refresh_and_warehouse_change(self):
        self.assertEqual(self.render(), [])
        self.assertEqual([metric.value for metric in self.app.metric], ["5", "2", "3", "0"])
        census = self.rows[self.queries.census][1]
        census[0] = ("Emergency", 3)
        self.assertEqual(self.render(reads=0), [])
        warnings = self.render(refresh=True, charts=2)
        self.assertIn("does not match", warnings[0])
        census[0] = ("Emergency", 2)
        os.environ["DATABRICKS_WAREHOUSE_ID"] = "fixture_b"
        self.assertEqual(self.render(), [])

    def test_stale_and_future_snapshots(self):
        kpi = self.rows[self.queries.kpi][1]
        kpi[0] = (5, 2, 3, 0, self.now - pd.Timedelta(hours=31))
        self.assertIn("30 hours", self.render()[0])
        self.assertEqual(len(self.app.metric), 4)
        kpi[0] = (5, 2, 3, 0, self.now + pd.Timedelta(hours=2))
        self.assertIn("future", self.render(refresh=True, charts=2)[0])
        self.assertFalse(self.app.metric)

    def test_contradictory_patient_counts_hide_snapshot_and_census_only(self):
        kpi = self.rows[self.queries.kpi][1]
        kpi[0] = (0, 0, 0, 6, self.now)
        self.rows[self.queries.census][1].clear()
        self.assertIn("inconsistent", " ".join(self.render(charts=2)))
        self.assertFalse(self.app.metric)
        self.assertEqual(len(self.app.dataframe), 2)
        kpi[0] = (4, 2, 3, 0, self.now)
        self.assertIn("inconsistent", " ".join(self.render(refresh=True, charts=2)))
        self.assertFalse(self.app.metric)
        # Alerts can overlap ED and ICU admissions. Missing alerts remain
        # unavailable and must not prevent a valid department census.
        self.rows[self.queries.census][1].extend([("Emergency", 2), ("ICU", 3)])
        for alerts, expected in ((5, "5"), (None, "Unavailable")):
            kpi[0] = (5, 2, 3, alerts, self.now)
            self.assertEqual(self.render(refresh=True), [])
            self.assertEqual([m.value for m in self.app.metric], ["5", "2", "3", expected])

    def test_permission_error_is_redacted_and_other_charts_render(self):
        self.rows[self.queries.alerts] = ("", PermissionError("private backend detail"))
        warnings = self.render(charts=2)
        self.assertEqual(len(warnings), 1)
        self.assertIn("Alert activity is temporarily unavailable", warnings[0])
        self.assertNotIn("private backend detail", warnings[0])
        self.assertEqual(len(self.app.metric), 4)
        self.assertEqual(len(self.app.dataframe), 1)

    def test_oversized_result_only_hides_affected_section(self):
        self.rows[self.queries.flow][1][:] = [
            (self.now - pd.Timedelta(hours=i), "sample", 1) for i in range(101)
        ]
        self.assertIn("ADT patient flow is temporarily unavailable", self.render(charts=2)[0])
        self.assertEqual(len(self.app.metric), 4)
        self.assertEqual(len(self.app.dataframe), 1)


if __name__ == "__main__":
    unittest.main()

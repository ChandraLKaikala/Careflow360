"""Optional local UI checks with the locked App packages and generated aggregates."""

from contextlib import nullcontext
import os
from pathlib import Path
import sys
import unittest
from unittest.mock import Mock, patch

import pandas as pd
import importlib
import runpy
import re

SRC = Path(__file__).resolve().parent / "src"
sys.path.insert(0, str(SRC))
from app_helpers import AppSettings, build_queries


class DashboardTest(unittest.TestCase):
    def test_connector_explicitly_sets_session_timezone_for_naive_sql_timestamps(self):
        with self.module.app.test_request_context():
            self.module.query(self.queries.kpi, self.module.hostname, self.module.settings.warehouse_id)
        self.assertEqual(self.connect.call_args.kwargs["session_configuration"], {"timezone": "UTC"})

    def setUp(self):
        # Simulate an App worker restart for each set of bound resources.
        bindings = {
            "DATABRICKS_HOST": "https://fixture.cloud.databricks.com",
            "DATABRICKS_WAREHOUSE_ID": self._testMethodName,
            "COMMAND_CENTER_TABLE": "fixture.gold.hospital_command_center",
            "PATIENT_360_TABLE": "fixture.gold.patient_360",
            "ALERTS_TABLE": "fixture.gold.live_alerts",
            "FLOW_TABLE": "fixture.gold.department_hourly",
        }
        self.enterContext(patch.dict(os.environ, bindings))
        self.config = self.enterContext(patch("databricks.sdk.core.Config"))
        cursor = Mock()
        connection = Mock()
        connection.cursor.return_value = nullcontext(cursor)
        self.connect = self.enterContext(patch("databricks.sql.connect", return_value=nullcontext(connection)))
        self.queries = build_queries(AppSettings.from_env(bindings))
        self.now = pd.Timestamp.now(tz="UTC").floor("h")
        self.rows = {
            self.queries.kpi: ("active_patients ed_patients icu_patients operational_alert_patients snapshot_ts",
                               [(5, 2, 3, 0, self.now)]),
            self.queries.census: ("department patients", [("Emergency", 2), ("ICU", 3)]),
            self.queries.alerts: ("event_hour source alert_records fall_records",
                                  [(self.now, "sample", 2, 0)]),
            self.queries.flow: ("event_hour event_type events", [(self.now, "A01_ADMIT", 1)]),
        }

        def execute(statement):
            columns, rows = self.rows[statement]
            if isinstance(rows, Exception):
                raise rows
            cursor.description = [(name,) for name in columns.split()]
            cursor.fetchmany.side_effect = lambda limit: rows[:limit]

        cursor.execute.side_effect = execute
        self.execute = cursor.execute
        sys.modules.pop("app", None)
        self.module = importlib.import_module("app")
        self.module.app.testing = True
        self.client = self.module.app.test_client()

    def render(self, *, refresh=False, reads=4, charts=3):
        self.execute.reset_mock()
        response = (self.client.post("/", headers={"Sec-Fetch-Site": "same-origin"})
                    if refresh else self.client.get("/"))
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.headers["Cache-Control"], "no-store")
        self.html = response.get_data(as_text=True)
        self.assertEqual(self.execute.call_count, reads)
        self.assertEqual(self.html.count('class="chart"'), charts)
        self.metrics = re.findall(r"<b>(.*?)</b>", self.html)
        self.tables = self.html.count("<table>")
        return re.findall(r'<p role="alert">(.*?)</p>', self.html)

    def test_malformed_group_does_not_crash_healthy_sections(self):
        for label in (["unhashable"], "hidden\x00group", "hidden\u202egroup"):
            with self.subTest(label=label):
                self.rows[self.queries.alerts][1][0] = (self.now, label, 2, 0)
                self.assertTrue(self.render(refresh=True, charts=2))
                self.assertEqual(self.tables, 1)

    def test_department_labels_must_be_printable(self):
        self.rows[self.queries.census][1][0] = ("Ward\nA", 2)
        self.rows[self.queries.kpi][1][0] = (5, 0, 3, 0, self.now)
        self.assertTrue(self.render(charts=2))

    def test_invalid_activity_is_retried_without_refetching_healthy_sections(self):
        rows = self.rows[self.queries.alerts][1]
        rows[0] = (self.now, "sample", 2, 3)
        self.assertTrue(self.render(charts=2))
        rows[0] = (self.now, "sample", 2, 1)
        self.assertEqual(self.render(reads=1), [])

    def test_conflicting_census_reloads_both_cached_sources(self):
        rows = self.rows[self.queries.kpi][1]
        rows[0] = (6, 2, 3, 0, self.now)
        self.assertTrue(self.render(charts=2))
        rows[0] = (5, 2, 3, 0, self.now)
        self.assertEqual(self.render(reads=2), [])

    def test_future_snapshot_is_not_reused_after_clock_catches_up(self):
        rows = self.rows[self.queries.kpi][1]
        rows[0] = (5, 2, 3, 0, self.now + pd.Timedelta(hours=2))
        self.assertTrue(self.render(charts=2))
        rows[0] = (5, 2, 3, 0, self.now)
        self.assertEqual(self.render(reads=1), [])

    def test_very_old_snapshot_does_not_overflow_age_calculation(self):
        self.rows[self.queries.kpi][1][0] = (5, 2, 3, 0, "1700-01-01T00:00:00Z")
        self.assertIn("30 hours", self.render()[0])

    def test_string_rows_are_not_aggregate_tuples(self):
        cursor = Mock(description=[("department",), ("patients",)])
        cursor.fetchmany.return_value = ["A1"]
        with self.assertRaises(RuntimeError):
            self.module.bounded_result(cursor, 2)

    def test_invalid_adt_types_do_not_become_plotted_series(self):
        self.rows[self.queries.flow][1][0] = (self.now, "INVALID", 2)
        self.assertTrue(self.render(charts=2))

    def test_count_precision_does_not_exceed_exact_float_range(self):
        self.assertIsNone(self.module.patient_count(float(2**53 + 1)))
        self.assertEqual(self.module.patient_count(2**53 + 1), 2**53 + 1)

    def test_probes_and_startup_do_not_call_auth_or_sql(self):
        self.assertEqual(self.client.head("/").status_code, 200)
        self.assertEqual(self.client.get("/healthz").status_code, 200)
        self.execute.assert_not_called()
        self.config.assert_not_called()
        self.render()
        self.config.assert_called_once_with(host="https://fixture.cloud.databricks.com",
                                            auth_type="oauth-m2m", http_timeout_seconds=5,
                                            retry_timeout_seconds=5)

    def test_discovery_failure_is_redacted_and_next_request_recovers(self):
        self.config.side_effect = ValueError("private detail")
        warnings = self.render(reads=0, charts=0)
        self.assertTrue(warnings)
        self.assertNotIn("private detail", self.html)
        self.assertEqual(self.config.call_count, 1)
        self.config.side_effect = None
        self.assertEqual(self.render(), [])
        self.assertEqual(self.config.call_count, 2)

    def test_schema_error_does_not_poison_the_cache(self):
        original = self.rows[self.queries.kpi]
        self.rows[self.queries.kpi] = ("unrelated", [(0,)])
        self.assertTrue(self.render(charts=2))
        self.rows[self.queries.kpi] = original
        self.assertEqual(self.render(reads=1), [])

    def test_worker_binds_only_to_the_supplied_app_port(self):
        with patch.dict(os.environ, DATABRICKS_APP_PORT="8765"):
            config = runpy.run_path(str(SRC / "gunicorn.conf.py"))
            self.assertEqual(config["bind"], "0.0.0.0:8765")
            self.assertEqual(config["workers"], 1)
        for invalid in ("0", "65536", "port"):
            with patch.dict(os.environ, DATABRICKS_APP_PORT=invalid), self.assertRaises(ValueError):
                runpy.run_path(str(SRC / "gunicorn.conf.py"))

    def test_no_cross_site_refresh_or_html_injection(self):
        self.rows[self.queries.alerts][1][0] = (self.now, "<script>x</script>", 2, 0)
        self.assertEqual(self.render(), [])
        self.assertNotIn("<script>", self.html)
        self.assertIn("&lt;script&gt;", self.html)
        self.assertEqual(self.client.post("/", headers={"Sec-Fetch-Site": "cross-site"}).status_code, 403)
        self.assertEqual(self.render(reads=0), [])

    def test_cache_refresh_and_warehouse_change(self):
        self.assertEqual(self.render(), [])
        self.assertEqual(self.metrics, ["5", "2", "3", "0"])
        census = self.rows[self.queries.census][1]
        census[0] = ("Emergency", 3)
        self.assertEqual(self.render(reads=0), [])
        warnings = self.render(refresh=True, charts=2)
        self.assertIn("does not match", warnings[0])
        census[0] = ("Emergency", 2)
        self.module.settings = AppSettings.from_env({**os.environ, "DATABRICKS_WAREHOUSE_ID": "fixture_b"})
        self.assertEqual(self.render(), [])

    def test_stale_and_future_snapshots(self):
        kpi = self.rows[self.queries.kpi][1]
        kpi[0] = (5, 2, 3, 0, self.now - pd.Timedelta(hours=31))
        self.assertIn("30 hours", self.render()[0])
        self.assertEqual(len(self.metrics), 4)
        kpi[0] = (5, 2, 3, 0, self.now + pd.Timedelta(hours=2))
        self.assertIn("future", self.render(refresh=True, charts=2)[0])
        self.assertFalse(self.metrics)

    def test_contradictory_patient_counts_hide_snapshot_and_census_only(self):
        kpi = self.rows[self.queries.kpi][1]
        kpi[0] = (0, 0, 0, 6, self.now)
        self.rows[self.queries.census][1].clear()
        self.assertIn("inconsistent", " ".join(self.render(charts=2)))
        self.assertFalse(self.metrics)
        self.assertEqual(self.tables, 2)
        kpi[0] = (4, 2, 3, 0, self.now)
        self.assertIn("inconsistent", " ".join(self.render(refresh=True, charts=2)))
        self.assertFalse(self.metrics)
        # Alerts can overlap ED and ICU admissions. Missing alerts remain
        # unavailable and must not prevent a valid department census.
        self.rows[self.queries.census][1].extend([("Emergency", 2), ("ICU", 3)])
        for alerts, expected in ((5, "5"), (None, "Unavailable")):
            kpi[0] = (5, 2, 3, alerts, self.now)
            self.assertEqual(self.render(refresh=True), [])
            self.assertEqual(self.metrics, ["5", "2", "3", expected])

    def test_permission_error_is_redacted_and_other_charts_render(self):
        self.rows[self.queries.alerts] = ("", PermissionError("private backend detail"))
        warnings = self.render(charts=2)
        self.assertEqual(len(warnings), 1)
        self.assertIn("Alert activity is temporarily unavailable", warnings[0])
        self.assertNotIn("private backend detail", warnings[0])
        self.assertEqual(len(self.metrics), 4)
        self.assertEqual(self.tables, 1)

    def test_oversized_result_only_hides_affected_section(self):
        self.rows[self.queries.flow][1][:] = [
            (self.now - pd.Timedelta(hours=i), "sample", 1) for i in range(101)
        ]
        self.assertIn("ADT patient flow is temporarily unavailable", self.render(charts=2)[0])
        self.assertEqual(len(self.metrics), 4)
        self.assertEqual(self.tables, 1)


if __name__ == "__main__":
    unittest.main()

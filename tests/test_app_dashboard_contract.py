"""Offline regression tests for safe, bounded Databricks App queries."""

from __future__ import annotations

import importlib.util
import pathlib
import sys
import unittest


HELPERS = (
    pathlib.Path(__file__).resolve().parents[1]
    / "extensions/app/src/app_helpers.py"
)
spec = importlib.util.spec_from_file_location("app_helpers", HELPERS)
app_helpers = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = app_helpers
spec.loader.exec_module(app_helpers)

AppSettings = app_helpers.AppSettings
build_queries = app_helpers.build_queries
warehouse_hostname = app_helpers.warehouse_hostname


class AppDashboardContracts(unittest.TestCase):
    def setUp(self):
        self.env = {
            "DATABRICKS_WAREHOUSE_ID": "9a2b_01-warehouse",
            "COMMAND_CENTER_TABLE": "workspace.careflow360_gold.hospital_command_center",
            "PATIENT_360_TABLE": "workspace.careflow360_gold.patient_360",
            "ALERTS_TABLE": "workspace.careflow360_gold.live_alerts",
            "FLOW_TABLE": "workspace.careflow360_gold.department_hourly",
        }

    def test_accepts_bound_resources_and_trims_whitespace(self):
        env = {key: f" {value} " for key, value in self.env.items()}
        settings = AppSettings.from_env(env)
        self.assertEqual(settings.warehouse_id, self.env["DATABRICKS_WAREHOUSE_ID"])
        self.assertEqual(settings.patient_360_table, self.env["PATIENT_360_TABLE"])

    def test_mixed_schema_and_table_roles_are_rejected(self):
        env = {"DATABRICKS_WAREHOUSE_ID": "existing",
               "COMMAND_CENTER_TABLE": "workspace.careflow360_gold.hospital_command_center",
               "PATIENT_360_TABLE": "workspace.careflow360_gold.patient_360",
               "ALERTS_TABLE": "workspace.careflow360_gold.live_alerts",
               "FLOW_TABLE": "workspace.careflow360_gold.department_hourly"}
        AppSettings.from_env(env)
        for value in ("workspace.other.patient_360", "workspace.careflow360_gold.gold_patient_360",
                      "workspace.careflow360_gold.department_hourly"):
            with self.assertRaisesRegex(ValueError, "consistent CareFlow"):
                AppSettings.from_env({**env, "PATIENT_360_TABLE": value})
        unified = {key: value.replace("careflow360_gold.", "careflow360_dev.gold_")
                   for key, value in env.items()}
        AppSettings.from_env(unified)
        AppSettings.from_env({key: value.upper() for key, value in env.items()})

    def test_missing_resource_binding_fails_closed(self):
        for key in self.env:
            with self.subTest(key=key):
                env = dict(self.env)
                del env[key]
                with self.assertRaisesRegex(ValueError, "Missing app resource bindings"):
                    AppSettings.from_env(env)

    def test_rejects_sql_identifier_injection_and_partial_names(self):
        bad = (
            "workspace.schema.table;DROP TABLE x",
            "workspace.schema",
            "workspace.schema.table extra",
            "workspace.schema.table--",
            "workspace..table",
        )
        for key in ("COMMAND_CENTER_TABLE", "PATIENT_360_TABLE", "ALERTS_TABLE", "FLOW_TABLE"):
            for identifier in bad:
                with self.subTest(key=key, identifier=identifier):
                    env = dict(self.env)
                    env[key] = identifier
                    with self.assertRaises(ValueError):
                        AppSettings.from_env(env)

    def test_rejects_untrusted_warehouse_paths(self):
        for value in ("warehouse/../../test", "id?param=1", "", "bad id", "x" * 129):
            with self.subTest(value=value):
                env = dict(self.env)
                env["DATABRICKS_WAREHOUSE_ID"] = value
                with self.assertRaises(ValueError):
                    AppSettings.from_env(env)

    def test_workspace_hostname_requires_https_and_no_path_or_userinfo(self):
        self.assertEqual(
            warehouse_hostname("https://adb-123.cloud.databricks.com/"),
            "adb-123.cloud.databricks.com",
        )
        for host in (
            "http://adb.example.com",
            "https://user:secret@adb.example.com",
            "https://adb.example.com/other/path",
            "https://adb.example.com?query=1",
            "https://adb.example.com:444",
            "adb.example.com",
            "https://attacker.example.com",
            "https://dbc-123.cloud.databricks.com.example.com",
            "https://cloud.databricks.com",
            "https://127.0.0.1",
            "https://-bad.cloud.databricks.com",
            "https://dbc-123.cloud.databricks.com:",
            "https://dbc-123.cloud.databricks.com/?",
            "https://dbc-123.cloud.databricks.com/#",
        ):
            with self.subTest(host=host):
                with self.assertRaises(ValueError):
                    warehouse_hostname(host)

    def test_queries_are_aggregate_only_and_time_bounded(self):
        queries = build_queries(AppSettings.from_env(self.env))
        for statement in (queries.kpi, queries.census, queries.alerts, queries.flow):
            self.assertIn("LIMIT ", statement)
            self.assertNotIn("SELECT *", statement.upper())
        self.assertIn("LIMIT 2", queries.kpi)
        self.assertIn("WHERE snapshot_ts = (SELECT MAX(snapshot_ts)", queries.kpi)
        self.assertIn("is_currently_admitted = TRUE", queries.census)
        self.assertIn("COUNT(*) AS patients", queries.census)
        self.assertIn("INTERVAL 7 DAYS", queries.alerts)
        self.assertIn("INTERVAL 7 DAYS", queries.flow)
        self.assertIn("LIMIT 100", queries.alerts)
        self.assertIn("GROUP BY", queries.alerts)
        self.assertIn("GROUP BY", queries.flow)

    def test_recent_activity_excludes_future_hours(self):
        settings = AppSettings("existing", "workspace.careflow360_gold.hospital_command_center",
                               "workspace.careflow360_gold.patient_360", "workspace.careflow360_gold.live_alerts",
                               "workspace.careflow360_gold.department_hourly")
        queries = build_queries(settings)
        self.assertIn("AND event_ts <= CURRENT_TIMESTAMP()", queries.alerts)
        self.assertIn("AND event_hour <= DATE_TRUNC('HOUR', CURRENT_TIMESTAMP())", queries.flow)

    def test_limit_parameters_reject_out_of_range_and_noninteger_values(self):
        settings = AppSettings.from_env(self.env)
        for bad in (0, 31, -1, True, "7", 1.5):
            with self.subTest(days=bad):
                with self.assertRaises(ValueError):
                    build_queries(settings, lookback_days=bad)
        for bad in (0, 501, -1, True, "100", 1.5):
            with self.subTest(limit=bad):
                with self.assertRaises(ValueError):
                    build_queries(settings, row_limit=bad)
        queries = build_queries(settings, lookback_days=2, row_limit=25)
        self.assertIn("INTERVAL 2 DAYS", queries.flow)
        self.assertIn("LIMIT 25", queries.census)


if __name__ == "__main__":
    unittest.main()

class BoundedResultTests(unittest.TestCase):
    def test_app_result_fetch_and_schema_are_bounded(self):
        import ast
        import pandas as pd
        from types import SimpleNamespace
        source = HELPERS.with_name("app.py").read_text(encoding="utf-8")
        fn = next(n for n in ast.parse(source).body if isinstance(n, ast.FunctionDef) and n.name == "bounded_result")
        scope = {"pd": pd}
        exec(compile(ast.Module(body=[fn], type_ignores=[]), "<result>", "exec"), scope)
        fetch = scope["bounded_result"]
        cursor = SimpleNamespace(description=[("count",)], fetchmany=lambda n: [(0,)])
        self.assertEqual(fetch(cursor, 100)["count"].tolist(), [0])
        cursor.fetchmany = lambda n: [(0,)] * n
        with self.assertRaisesRegex(RuntimeError, "exceeded"):
            fetch(cursor, 100)
        cursor.description = [("count",), ("count",)]
        with self.assertRaisesRegex(RuntimeError, "schema"):
            fetch(cursor, 100)
        self.assertNotIn("cursor.fetchall()", source)
        self.assertNotIn("LOG.exception(", source)

class ChartCountTests(unittest.TestCase):
    def test_unknown_counts_never_become_observed_zeros(self):
        import ast
        import pandas as pd
        source = HELPERS.with_name("app.py").read_text(encoding="utf-8")
        tree = ast.parse(source)
        from numbers import Number
        import re
        functions = [n for n in tree.body if getattr(n, "name", None) in {"patient_count", "valid_chart_counts"}]
        scope = {"pd": pd, "Number": Number, "re": re}
        exec(compile(ast.Module(body=functions, type_ignores=[]), "<chart>", "exec"), scope)
        counts = scope["valid_chart_counts"](pd.Series([0, "2", None, -1, 1.5, float("inf")]))
        self.assertEqual(counts.iloc[:2].tolist(), [0, 2])
        self.assertTrue(counts.iloc[2:].isna().all())
        self.assertNotIn(".fillna(0)", source)

class SnapshotEvidenceTests(unittest.TestCase):
    def snapshot_verifier(self):
        import ast
        import pandas as pd
        source = HELPERS.with_name("app.py").read_text(encoding="utf-8")
        from datetime import datetime
        from numbers import Number
        import re
        functions = [n for n in ast.parse(source).body
                     if getattr(n, "name", None) in {"patient_count", "aggregate_timestamp", "verified_snapshot"}]
        scope = {"pd": pd, "datetime": datetime, "Number": Number, "re": re}
        exec(compile(ast.Module(body=functions, type_ignores=[]), "<snapshot>", "exec"), scope)
        return scope["verified_snapshot"]

    def test_rejects_inconsistent_admission_subsets(self):
        import pandas as pd
        verify = self.snapshot_verifier()
        now = pd.Timestamp("2026-12-10T10:00:00Z")
        def snapshot(active, ed, icu, alerts):
            return pd.DataFrame([dict(snapshot_ts=now, active_patients=active, ed_patients=ed,
                                      icu_patients=icu, operational_alert_patients=alerts)])
        for counts in ((0, 0, 0, 6), (5, 3, 3, 1), ("10", "6", "5", "1"),
                       (3, None, 4, None), (4, 5, None, 0)):
            with self.subTest(counts=counts), self.assertRaisesRegex(ValueError, "inconsistent"):
                verify(snapshot(*counts), now)
        for counts in ((0, 0, 0, 0), (5, 2, 3, 5), (6, 1, 2, 5), (1, 1, None, "invalid"),
                       (None, 1, 1, 4), (1, 1, True, 1)):
            with self.subTest(counts=counts):
                self.assertEqual(verify(snapshot(*counts), now)[1], now)

    def test_rejects_ambiguous_missing_and_future_kpi_snapshots(self):
        import pandas as pd
        verify = self.snapshot_verifier()
        now = pd.Timestamp("2026-12-10T10:00:00Z")
        one = pd.DataFrame({"snapshot_ts": ["2026-12-10T09:59:00Z"], "active_patients": [0]})
        row, stamp = verify(one, now)
        self.assertEqual(row["active_patients"], 0)
        self.assertLess(stamp, now)
        for invalid in (pd.concat([one, one]), one.iloc[0:0],
                        one.assign(snapshot_ts=None), one.assign(snapshot_ts=123),
                        one.assign(snapshot_ts="2026-12-10"),
                        one.assign(snapshot_ts="2026-12-10T10:01:00Z")):
            with self.assertRaises(ValueError):
                verify(invalid, now)

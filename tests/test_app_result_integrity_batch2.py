"""Additional offline checks for safe aggregate app display."""
import ast
from dataclasses import replace
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import Mock

import pandas as pd

from test_app_dashboard_contract import HELPERS, AppSettings, build_queries, warehouse_hostname, AppDashboardContracts


def extract(name, **scope):
    source = HELPERS.with_name("app.py").read_text(encoding="utf-8")
    node = next(n for n in ast.parse(source).body
                if isinstance(n, ast.FunctionDef) and n.name == name)
    exec(compile(ast.Module(body=[node], type_ignores=[]), "<app>", "exec"), scope)
    return scope[name]


class AppIntegrityBatchTwo(TestCase):
    def settings(self):
        case = AppDashboardContracts()
        case.setUp()
        return case.env

    def test_nonstring_binding_is_rejected(self):
        for value in (None, 42, True):
            with self.assertRaises(ValueError):
                AppSettings.from_env({**self.settings(), "DATABRICKS_WAREHOUSE_ID": value})

    def test_direct_settings_cannot_bypass_sql_identifier_validation(self):
        settings = AppSettings.from_env(self.settings())
        with self.assertRaises(ValueError):
            build_queries(replace(settings, patient_360_table="a.b.c; DROP TABLE x"))

    def test_raw_host_controls_are_rejected(self):
        for host in (" https://dbc-123.cloud.databricks.com",
                     "https://dbc-123.cloud.data\tbricks.com",
                     "https://dbc-123.cloud.databricks.com\n"):
            with self.assertRaises(ValueError):
                warehouse_hostname(host)

    def test_duplicate_case_insensitive_sql_columns_are_rejected(self):
        fetch = extract("bounded_result", pd=pd)
        cursor = SimpleNamespace(description=[("count",), ("COUNT",)], fetchmany=lambda _: [])
        with self.assertRaisesRegex(RuntimeError, "schema"):
            fetch(cursor, 100)

    def test_unexpected_result_columns_never_reach_dashboard(self):
        frame = pd.DataFrame({"department": ["ED"], "patients": [1], "unexpected": ["hidden"]})
        st = Mock()
        fn = extract("load_section", pd=pd, query=lambda *args: frame,
                     hostname="test", settings=SimpleNamespace(warehouse_id="test"), LOG=Mock(), st=st)
        self.assertIsNone(fn("Department census", "query"))
        st.warning.assert_called_once()
        frame.drop(columns=["unexpected"], inplace=True)
        self.assertIs(fn("Department census", "query"), frame)

    def test_boolean_chart_counts_are_not_numbers(self):
        fn = extract("valid_chart_counts", pd=pd)
        result = fn(pd.Series([True, False, 0, 2], dtype=object))
        self.assertTrue(result.iloc[:2].isna().all())
        self.assertEqual(result.iloc[2:].tolist(), [0, 2])

    def test_blank_or_nonnumeric_group_labels_are_rejected(self):
        fn = extract("hourly_chart_groups")
        for label in ("", "   ", 1):
            frame = pd.DataFrame({"event_hour": [pd.Timestamp("2026-01-01")],
                                  "source": [label], "count": [1]})
            self.assertIsNone(fn(frame, "source", "count"))

    def test_admitted_patient_grain_must_hold_across_departments(self):
        import sqlite3
        settings = AppSettings.from_env(self.settings())
        query = build_queries(settings).census.replace(settings.patient_360_table, "census")
        with sqlite3.connect(":memory:") as db:
            db.execute("CREATE TABLE census(patient_id, current_department, is_currently_admitted)")
            db.executemany("INSERT INTO census VALUES (?, ?, ?)", [("p", "ICU", 1), ("q", "ICU", 1)])
            self.assertEqual(db.execute(query).fetchall(), [("ICU", 2)])
            for key, department, admitted in (("p", "ICU", 1), ("p", "Emergency", 1),
                                              ("p", "ICU", 0), (" ", "ICU", 1), (None, "ICU", 1)):
                with self.subTest(key=key, department=department, admitted=admitted):
                    db.execute("INSERT INTO census VALUES (?, ?, ?)", (key, department, admitted))
                    self.assertTrue(any(row[1] is None for row in db.execute(query)))
                    db.execute("DELETE FROM census WHERE rowid > 2")

    def test_cached_census_needs_verified_and_matching_kpis(self):
        verify = extract("verified_census", pd=pd, valid_chart_counts=extract("valid_chart_counts", pd=pd))
        latest = {"active_patients": 3, "ed_patients": 1, "icu_patients": 2}
        data = pd.DataFrame({"department": ["Emergency", "ICU"], "patients": [1, 2]})
        self.assertEqual(verify(data, latest).patients.tolist(), [1, 2])
        self.assertEqual(verify(data.astype(str), {k: str(v) for k, v in latest.items()}).patients.tolist(), [1, 2])
        empty = data.iloc[:0]
        self.assertTrue(verify(empty, dict.fromkeys(latest, 0)).empty)
        for frame, snapshot in ((empty, latest), (data, None), (data, {**latest, "icu_patients": 1}),
                                (data, {**latest, "active_patients": True}),
                                (data, {**latest, "icu_patients": "2.5"}),
                                (data, {**latest, "icu_patients": "invalid"}),
                                (data.assign(patients=[None, 2]), latest),
                                (data.assign(department=["ICU", "ICU"]), latest),
                                (data.assign(patients=[2, 1]), latest)):
            with self.subTest(snapshot=snapshot):
                self.assertIsNone(verify(frame, snapshot))

"""Additional offline checks for safe aggregate app display."""
import ast
from datetime import datetime
from numbers import Number
import re
from dataclasses import replace
from threading import RLock
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import Mock

import pandas as pd

from test_app_dashboard_contract import HELPERS, AppSettings, build_queries, warehouse_hostname, AppDashboardContracts


def extract(name, **scope):
    source = HELPERS.with_name("app.py").read_text(encoding="utf-8")
    node = next(n for n in ast.parse(source).body
                if isinstance(n, ast.FunctionDef) and n.name == name)
    bindings = {"pd": pd, "datetime": datetime, "Number": Number, "re": re, **scope}
    exec(compile(ast.Module(body=[node], type_ignores=[]), "<app>", "exec"), bindings)
    scope = bindings
    return scope[name]


def sqlite_fixture(db, query):
    # Translate the Spark raw literal and Java regex syntax for SQLite.
    def replace(value, pattern, replacement):
        if value is None:
            return None
        return re.sub(pattern.replace("(?U)", "").replace(r"\z", r"\Z"), replacement, value)
    db.create_function("regexp_replace", 3, replace)
    return query.replace(", r'", ", '")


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
        g = Mock()
        query = Mock(return_value=frame)
        query.cache_key.return_value = "bad"
        cache = {"bad": frame, "valid": "keep"}
        fn = extract("load_section", pd=pd, query=query, cache_lock=RLock(), cache=cache,
                     hostname="test", settings=SimpleNamespace(warehouse_id="test"), LOG=Mock(), g=g)
        self.assertIsNone(fn("Department census", "query"))
        g.warnings.append.assert_called_once()
        self.assertEqual(cache, {"valid": "keep"})
        frame.drop(columns=["unexpected"], inplace=True)
        self.assertIs(fn("Department census", "query"), frame)

    def test_boolean_chart_counts_are_not_numbers(self):
        fn = extract("valid_chart_counts", patient_count=extract("patient_count"))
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
            self.assertEqual(db.execute(sqlite_fixture(db, query)).fetchall(), [("ICU", 2)])
            for key, department, admitted in (("p", "ICU", 1), ("p", "Emergency", 1),
                                              ("p", "ICU", 0), (" ", "ICU", 1), (None, "ICU", 1),
                                              ("p ", "Emergency", 0), (" padded", "ICU", 1)):
                with self.subTest(key=key, department=department, admitted=admitted):
                    db.execute("INSERT INTO census VALUES (?, ?, ?)", (key, department, admitted))
                    self.assertTrue(any(row[1] is None for row in db.execute(sqlite_fixture(db, query))))
                    db.execute("DELETE FROM census WHERE rowid > 2")

    def test_cached_census_needs_verified_and_matching_kpis(self):
        patient_count = extract("patient_count")
        verify = extract("verified_census", patient_count=patient_count,
                         valid_chart_counts=extract("valid_chart_counts", patient_count=patient_count))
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

    def test_exact_chart_counts_and_hour_coordinates(self):
        counts = extract("valid_chart_counts", patient_count=extract("patient_count"))
        raw = pd.Series([2**53 + 1, 2**63, " 1", None], dtype=object)
        self.assertEqual(counts(raw).iloc[0], 2**53 + 1)
        self.assertTrue(counts(raw).iloc[1:].isna().all())
        hours = extract("verified_hourly_data", valid_chart_counts=counts,
                        aggregate_timestamp=extract("aggregate_timestamp"),
                        hourly_chart_groups=extract("hourly_chart_groups"), LOOKBACK_DAYS=7)
        now = pd.Timestamp("2026-12-14T10:30:00Z")
        frame = pd.DataFrame({"event_hour": ["2026-12-14 10:00:00"], "source": ["ADT"],
                              "alert_records": [4], "fall_records": [2]})
        records, chart = hours(frame, "source", "alert_records", now, "fall_records")
        self.assertEqual(records["fall_records"].tolist(), [2])
        self.assertEqual(chart["ADT"].tolist(), [4])
        for bad in (frame.assign(event_hour=0), frame.assign(event_hour="2026-12-14"),
                    frame.assign(event_hour="2026-12-14T10:01:00Z"),
                    frame.assign(event_hour="2026-12-14T11:00:00Z"),
                    frame.assign(event_hour="2026-12-07T09:00:00Z"),
                    frame.assign(fall_records=None), frame.assign(fall_records=5),
                    frame.assign(fall_records=-1), frame.assign(alert_records=2.5),
                    pd.concat([frame, frame])):
            with self.subTest(values=bad.to_dict()):
                self.assertIsNone(hours(bad, "source", "alert_records", now, "fall_records"))

    def test_signed_bigint_census_sum_never_wraps_into_available_count(self):
        patient_count = extract("patient_count")
        verify = extract("verified_census", patient_count=patient_count,
                         valid_chart_counts=extract("valid_chart_counts", patient_count=patient_count))
        data = pd.DataFrame({"department": ["A", "B", "C"],
                             "patients": [2**63 - 1, 2**63 - 1, 2]})
        invalid_active = {"active_patients": 0, "ed_patients": 0, "icu_patients": 0}
        self.assertIsNone(verify(data, invalid_active))

    def test_app_transport_preserves_integer_precision_with_nullable_counts(self):
        fetch = extract("bounded_result", pd=pd)
        cursor = SimpleNamespace(description=[("count",)], fetchmany=lambda _: [(2**53 + 1,), (None,)])
        frame = fetch(cursor, 100)
        self.assertEqual(int(frame.iloc[0]["count"]), 2**53 + 1)
        self.assertIsNone(frame.iloc[1]["count"])

    def test_noncanonical_chart_labels_never_create_distinct_series(self):
        chart = extract("hourly_chart_groups")
        data = pd.DataFrame({"event_hour": [pd.Timestamp("2026-01-01")] * 2,
                             "source": ["ADT", " ADT "], "count": [1, 2]})
        self.assertIsNone(chart(data, "source", "count"))

    def test_census_rejects_padded_department_before_reconciliation(self):
        count = extract("patient_count")
        verify = extract("verified_census", patient_count=count,
                         valid_chart_counts=extract("valid_chart_counts", patient_count=count))
        data = pd.DataFrame({"department": ["ICU "], "patients": [2]})
        latest = {"active_patients": 2, "ed_patients": 0, "icu_patients": 0}
        self.assertIsNone(verify(data, latest))

    def test_census_with_missing_admission_status_cannot_report_verified_zero(self):
        import sqlite3
        settings = AppSettings.from_env(self.settings())
        query = build_queries(settings).census.replace(settings.patient_360_table, "census")
        with sqlite3.connect(":memory:") as db:
            db.execute("CREATE TABLE census(patient_id, current_department, is_currently_admitted)")
            db.execute("INSERT INTO census VALUES ('p', 'Emergency', NULL)")
            self.assertEqual(db.execute(sqlite_fixture(db, query)).fetchall(), [(None, None)])

    def test_unknown_fall_evidence_does_not_become_zero(self):
        import sqlite3
        settings = AppSettings.from_env(self.settings())
        query = build_queries(settings).alerts.replace(settings.alerts_table, "alerts")
        query = query.replace("CURRENT_TIMESTAMP() - INTERVAL 7 DAYS", "'2026-12-01'").replace("CURRENT_TIMESTAMP()", "'2026-12-08'")
        with sqlite3.connect(":memory:") as db:
            db.create_function("DATE_TRUNC", 2, lambda _, value: value)
            db.execute("CREATE TABLE alerts(event_ts, source, fall_detected, patient_id, encounter_id, operational_alert_flag)")
            db.executemany("INSERT INTO alerts VALUES ('2026-12-07', 'Synthetic', ?, ?, 'e', 1)", [(0, 'p1'), (None, 'p2')])
            self.assertEqual(db.execute(sqlite_fixture(db, query)).fetchall(), [("2026-12-07", "Synthetic", 2, None)])
            db.execute("UPDATE alerts SET fall_detected=1 WHERE fall_detected IS NULL")
            self.assertEqual(db.execute(sqlite_fixture(db, query)).fetchall(), [("2026-12-07", "Synthetic", 2, 1)])

    def test_ambiguous_flow_department_grain_does_not_inflate_totals(self):
        import sqlite3
        settings = AppSettings.from_env(self.settings())
        query = build_queries(settings).flow.replace(settings.flow_table, "flow")
        query = query.replace("CURRENT_TIMESTAMP() - INTERVAL 7 DAYS", "'2026-12-01'").replace("CURRENT_TIMESTAMP()", "'2026-12-08'")
        with sqlite3.connect(":memory:") as db:
            db.create_function("DATE_TRUNC", 2, lambda _, value: value)
            db.execute("CREATE TABLE flow(event_hour,event_type,event_count,department)")
            db.executemany("INSERT INTO flow VALUES ('2026-12-07','A01_ADMIT',?,?)", [(4,"ED"),(5,"ICU")])
            self.assertEqual(db.execute(sqlite_fixture(db, query)).fetchall(), [("2026-12-07", "A01_ADMIT", 9)])
            db.execute("INSERT INTO flow VALUES ('2026-12-07','A01_ADMIT',4,'ED')")
            self.assertEqual(db.execute(sqlite_fixture(db, query)).fetchall(), [("2026-12-07", "A01_ADMIT", None)])
            db.execute("DELETE FROM flow WHERE rowid=3")
            db.execute("UPDATE flow SET event_count=NULL WHERE department='ED'")
            self.assertEqual(db.execute(sqlite_fixture(db, query)).fetchall(), [("2026-12-07", "A01_ADMIT", None)])

    def test_missing_snapshot_timestamp_cannot_hide_beside_valid_snapshot(self):
        import sqlite3
        settings = AppSettings.from_env(self.settings())
        query = build_queries(settings).kpi.replace(settings.command_center_table, "kpi")
        with sqlite3.connect(":memory:") as db:
            db.execute("CREATE TABLE kpi(active_patients,ed_patients,icu_patients,operational_alert_patients,snapshot_ts)")
            db.executemany("INSERT INTO kpi VALUES (0,0,0,0,?)", [("2026-12-07",), (None,)])
            self.assertEqual(len(db.execute(sqlite_fixture(db, query)).fetchall()), 2)

    def test_malformed_offsets_are_not_normalized_into_valid_snapshot_times(self):
        ts = extract("aggregate_timestamp")
        for offset in ("+00:60", "-0061", "+01:90", "+25:00"):
            with self.subTest(offset=offset):
                self.assertTrue(pd.isna(ts("2026-12-24T10:00:00" + offset)))
        self.assertEqual(ts("2026-12-24T10:00:00+05:30"), pd.Timestamp("2026-12-24T04:30:00Z"))

    def test_duplicate_live_alerts_do_not_inflate_counts_across_sources(self):
        import sqlite3
        settings = AppSettings.from_env(self.settings())
        query = build_queries(settings).alerts.replace(settings.alerts_table, "alerts")
        query = query.replace("CURRENT_TIMESTAMP() - INTERVAL 7 DAYS", "'2026-12-01'").replace("CURRENT_TIMESTAMP()", "'2026-12-08'")
        with sqlite3.connect(":memory:") as db:
            db.create_function("DATE_TRUNC", 2, lambda _, value: value)
            db.execute("CREATE TABLE alerts(event_ts, source, fall_detected, patient_id, encounter_id, operational_alert_flag)")
            db.execute("INSERT INTO alerts VALUES ('2026-12-07', 'A', 0, 'p', 'e', 1)")
            self.assertEqual(db.execute(sqlite_fixture(db, query)).fetchall(), [("2026-12-07", "A", 1, 0)])
            db.execute("INSERT INTO alerts VALUES ('2026-12-06', 'B', 1, 'p', 'e', 1)")
            self.assertTrue(all(row[2] is None for row in db.execute(sqlite_fixture(db, query))))
            db.execute("DELETE FROM alerts WHERE source = 'B'")
            for col, value in (("patient_id", " "), ("encounter_id", None), ("operational_alert_flag", 0)):
                with self.subTest(col=col):
                    db.execute(f"UPDATE alerts SET {col} = ?", (value,))
                    self.assertIsNone(db.execute(sqlite_fixture(db, query)).fetchone()[2])
                    db.execute("UPDATE alerts SET patient_id='p', encounter_id='e', operational_alert_flag=1")

    def test_census_never_certifies_a_truncated_population(self):
        import sqlite3
        settings = AppSettings.from_env(self.settings())
        query = build_queries(settings, row_limit=1).census.replace(settings.patient_360_table, "census")
        with sqlite3.connect(":memory:") as db:
            db.execute("CREATE TABLE census(patient_id, current_department, is_currently_admitted)")
            db.execute("INSERT INTO census VALUES ('p', 'Emergency', 1)")
            self.assertEqual(db.execute(sqlite_fixture(db, query)).fetchall(), [("Emergency", 1)])
            db.execute("INSERT INTO census VALUES ('q', 'Ward', 1)")
            self.assertIsNone(db.execute(sqlite_fixture(db, query)).fetchone()[1])

    def test_whitespace_identifiers_cannot_certify_aggregate_counts(self):
        import sqlite3
        settings = AppSettings.from_env(self.settings())
        queries = build_queries(settings)
        census = queries.census.replace(settings.patient_360_table, "census")
        alerts = queries.alerts.replace(settings.alerts_table, "alerts")
        flow = queries.flow.replace(settings.flow_table, "flow")
        def dates(q):
            return q.replace("CURRENT_TIMESTAMP() - INTERVAL 7 DAYS", "'2026-12-01'").replace("CURRENT_TIMESTAMP()", "'2026-12-08'")
        with sqlite3.connect(":memory:") as db:
            db.create_function("DATE_TRUNC", 2, lambda _, value: value)
            db.execute("CREATE TABLE census(patient_id,current_department,is_currently_admitted)")
            db.execute("INSERT INTO census VALUES ('p','ICU',1)")
            db.execute("CREATE TABLE alerts(event_ts, source, fall_detected, patient_id, encounter_id, operational_alert_flag)")
            db.execute("CREATE TABLE flow(event_hour,event_type,event_count,department)")
            for pad in ("\t", "\n", "\u00a0", "\u2003"):
                db.execute("DELETE FROM census WHERE is_currently_admitted=0")
                db.execute("INSERT INTO census VALUES (?, 'ICU', 0)", (pad + "p",))
                with self.subTest(census=pad):
                    self.assertIsNone(db.execute(sqlite_fixture(db, census)).fetchone()[1])
                for keys in ((pad, "e"), ("p", "e" + pad)):
                    db.execute("DELETE FROM alerts")
                    db.execute("INSERT INTO alerts VALUES ('2026-12-07','A',0,?,?,1)", keys)
                    with self.subTest(alert=keys):
                        self.assertIsNone(db.execute(sqlite_fixture(db, dates(alerts))).fetchone()[2])
                db.execute("DELETE FROM flow")
                db.execute("INSERT INTO flow VALUES ('2026-12-07','A01_ADMIT',2,?)", (pad + "ICU",))
                with self.subTest(flow=pad):
                    self.assertIsNone(db.execute(sqlite_fixture(db, dates(flow))).fetchone()[2])

"""Exercise real publication boundaries with generated CDC aggregates."""
from datetime import date, timedelta
import sqlite3
import unittest

from public_data import source, publish_history


class WindowCompleteness(unittest.TestCase):
    def test_partial_geography_gap_and_truncated_start(self):
        today = date(2026, 12, 25)
        first = date(2026, 10, 31)
        rows = [{"week_ending": str(first + timedelta(weeks=n)), "jurisdiction": state}
                for n in range(7) for state in source._JURISDICTIONS]
        source.verify_window(rows, today)
        for subset in (rows[1:], rows[57:], rows[:57] + rows[114:], rows + rows[:1],
                       rows[:-1], rows + [dict(rows[-1], jurisdiction="foreign")]):
            with self.subTest(n=len(subset)), self.assertRaises(ValueError):
                source.verify_window(subset, today)

    def test_malformed_provider_metrics_never_turn_into_counts(self):
        for value in ("1_000", " 7", "2\n", "７", "1__2"):
            with self.subTest(value=value), self.assertRaises(ValueError):
                source._number(value, "beds", "BIGINT")
        for value in ("7.0", "7e0", 7):
            self.assertEqual(source._number(value, "beds", "BIGINT"), 7)

    def test_complete_history_may_grow_but_never_silently_lose_existing_keys(self):
        with sqlite3.connect(":memory:") as db:
            db.execute("CREATE TABLE incoming(source_key TEXT)")
            db.execute("CREATE TABLE existing(source_key TEXT)")
            db.executemany("INSERT INTO incoming VALUES (?)", [("a",), ("b",)])
            sql = publish_history.history_preflight("existing", "incoming", "source_key")
            for keys, expected in (([], True), (["a"], True), (["a","b"], True),
                                   (["a","a"], False), (["c"], False), ([None], False),
                                   (["a","b","c"], False), ([" a"], False)):
                db.execute("DELETE FROM existing")
                db.executemany("INSERT INTO existing VALUES (?)", [(k,) for k in keys])
                with self.subTest(keys=keys):
                    self.assertEqual(db.execute(sql).fetchone() == (2, 2), expected)

    def test_history_semantics_reject_key_dataset_geography_and_flag_drift(self):
        expected = ("2024-11-09","2024-11-06","USA","national","revised","ua7e-t2fy",
                    "https://data.cdc.gov/resource/ua7e-t2fy.json","revised|2024-11-09|USA",False,None)
        with sqlite3.connect(":memory:") as db:
            db.create_function("weekday",1,lambda value: date.fromisoformat(value).weekday())
            db.create_function("date_sub",2,lambda value, days: str(date.fromisoformat(value)-timedelta(days=days)))
            db.create_function("concat_ws",-1,lambda sep,*parts: sep.join(map(str,parts)))
            db.execute("""CREATE TABLE staged(week_ending,occupancy_observation_date,jurisdiction,jurisdiction_level,
                       report_vintage,source_dataset_id,source_url,source_key,has_out_of_range_percentage,inpatient_occupancy_pct)""")
            sql = publish_history.history_row_integrity_sql("staged", ("inpatient_occupancy_pct",))
            sql = sql.replace("DATE '2024-11-09'", "'2024-11-09'").replace("CAST(week_ending AS STRING)","CAST(week_ending AS TEXT)")
            for pos, bad in ((None,None),(1,"2024-11-05"),(3,"region"),(5,"rhwp-grxi"),(6,"https://data.cdc.gov/other"),
                             (7,"off"),(8,None),(9,100.01)):
                with self.subTest(position=pos):
                    row = list(expected)
                    if pos is not None:
                        row[pos] = bad
                    db.execute("DELETE FROM staged")
                    db.execute("INSERT INTO staged VALUES (?,?,?,?,?,?,?,?,?,?)", row)
                    self.assertEqual(db.execute(sql).fetchone(), (0 if pos is None else 1,))

    def test_invalid_metrics_and_unfinished_weeks_are_rejected_before_merge(self):
        with sqlite3.connect(":memory:") as db:
            db.create_function("weekday", 1, lambda value: date.fromisoformat(value).weekday())
            db.create_function("date_sub", 2, lambda value, days: str(date.fromisoformat(value)-timedelta(days=days)))
            db.create_function("concat_ws", -1, lambda sep, *parts: sep.join(map(str, parts)))
            db.execute("""CREATE TABLE staged(week_ending,occupancy_observation_date,jurisdiction,jurisdiction_level,
                       report_vintage,source_dataset_id,source_url,source_key,has_out_of_range_percentage,
                       inpatient_occupancy_pct,icu_beds)""")
            sql = publish_history.history_row_integrity_sql("staged", ("inpatient_occupancy_pct", "icu_beds"))
            sql = sql.replace("DATE '2024-11-09'", "'2024-11-09'").replace("CAST(week_ending AS STRING)", "CAST(week_ending AS TEXT)")
            sql = sql.replace("CURRENT_DATE", "'2024-11-16'")
            for day, pct, count, flagged, bad in [
                (9, None, 250, False, 0), (9, 101, 1, True, 0), (9, 0, 0, False, 0),
                (9, -1, 0, True, 1), (9, 90, -1, False, 1), (16, 90, 1, False, 1), (23, 90, 1, False, 1)
            ]:
                week = date(2024, 11, day)
                with self.subTest(day=day, pct=pct, count=count):
                    db.execute("DELETE FROM staged")
                    db.execute("INSERT INTO staged VALUES (?,?,?,?,?,?,?,?,?,?,?)", (
                        str(week), str(week-timedelta(days=3)), "USA", "national", "revised", "ua7e-t2fy",
                        "https://data.cdc.gov/resource/ua7e-t2fy.json", f"revised|{week}|USA", flagged, pct, count))
                    self.assertEqual(db.execute(sql).fetchone(), (bad,))

    def test_history_dashboard_never_displays_invalid_coverage(self):
        import json
        from pathlib import Path
        dashboard = Path(__file__).resolve().parents[1] / "public_data/hospital_history.lvdash.json"
        queries = {d["name"]: "".join(d["queryLines"]).replace(
            "`workspace`.`careflow360_public_history`.`observations`", "observations"
        ) for d in json.loads(dashboard.read_text())["datasets"]}
        with sqlite3.connect(":memory:") as db:
            db.execute("""CREATE TABLE observations(week_ending, occupancy_observation_date, jurisdiction,
                report_vintage, inpatient_occupancy_pct, inpatient_reporting_pct, icu_occupancy_pct,
                icu_reporting_pct, covid_admissions, covid_reporting_pct, influenza_admissions,
                influenza_reporting_pct, rsv_admissions, rsv_reporting_pct, has_out_of_range_percentage)""")
            db.execute("""INSERT INTO observations VALUES
                ('2024-11-09','2024-11-06','USA','revised',88,105,70,91,4,101,5,80,6,NULL,1)""")
            occupancy = {r[2]: r[3:5] for r in db.execute(queries["weekly_occupancy"])}
            admissions = {r[1]: r[2:4] for r in db.execute(queries["weekly_admissions"])}
            self.assertEqual(occupancy, {"Inpatient": (88, None), "ICU": (70, 91)})
            self.assertEqual(admissions, {"COVID-19": (4, None), "Influenza": (5, 80), "RSV": (6, None)})

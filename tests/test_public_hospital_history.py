"""Verify completeness, source vintages and typed output for the CDC history."""

from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
import importlib.util
from pathlib import Path
import re
import tempfile
import unittest
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit

from public_data import history


FIRST = date(2024, 11, 9)
SECOND = date(2024, 11, 16)


def reports(week, jurisdictions=history._JURISDICTIONS):
    return [{"weekendingdate": f"{week}T00:00:00.000", "jurisdiction": name}
            for name in sorted(jurisdictions)]


class FakeCDC:
    def __init__(self, rows, *, count_adjustment=0, changed=False):
        self.rows = rows
        self.count_adjustment = count_adjustment
        self.changed = changed
        self.metadata_calls = {}
        self.pages = []

    def __call__(self, url):
        address = urlsplit(url)
        dataset_id = Path(address.path).stem
        if address.path.startswith("/api/views/"):
            calls = self.metadata_calls.get(dataset_id, 0) + 1
            self.metadata_calls[dataset_id] = calls
            return {"id": dataset_id, "rowsUpdatedAt": calls if self.changed else 100}
        query = parse_qs(address.query)
        start, stop = re.findall(r"'[0-9]{4}-[0-9]{2}-[0-9]{2}T00:00:00\.000'", query["$where"][0])
        rows = [row for row in self.rows[dataset_id] if start[1:-1] <= row["weekendingdate"] < stop[1:-1]]
        if query["$select"] == ["count(*) AS row_count"]:
            return [{"row_count": str(len(rows) + self.count_adjustment)}]
        self.pages.append(query)
        return rows


class CarePublicHistoryTests(unittest.TestCase):
    def test_loads_all_partitions_and_excludes_uncompleted_reporting_week(self):
        weeks = [FIRST + timedelta(weeks=offset) for offset in range(54)]
        fake = FakeCDC({"ua7e-t2fy": [row for week in weeks for row in reports(week)]})
        rows = history._records(fake, weeks[-1], "revised", "ua7e-t2fy")
        self.assertEqual(len(rows), 53 * 67)
        self.assertEqual(len(fake.pages), 2)
        self.assertEqual([p["$limit"] for p in fake.pages], [["3485"], ["68"]])
        self.assertEqual(fake.metadata_calls, {"ua7e-t2fy": 2})
        end = history.COLUMNS.index("week_ending")
        self.assertEqual({row[end] for row in rows}, set(weeks[:-1]))

    def test_keeps_vintages_geography_dates_and_published_percentage(self):
        initial = reports(FIRST, history._STATE_AND_NATIONAL)
        national = next(row for row in initial if row["jurisdiction"] == "USA")
        national.update({"totalconfc19newadm": "0.0", "numinptbedsperchosprep": "100.6800"})
        fake = FakeCDC({"rhwp-grxi": initial})
        records = [dict(zip(history.COLUMNS, row)) for row in history._records(fake, SECOND, "initial_release", "rhwp-grxi")]
        self.assertEqual(len(records), 57)
        us = next(row for row in records if row["jurisdiction"] == "USA")
        self.assertEqual(us["source_key"], "initial_release|2024-11-09|USA")
        self.assertEqual(us["jurisdiction_level"], "national")
        self.assertEqual(us["source_dataset_id"], "rhwp-grxi")
        self.assertEqual(us["occupancy_observation_date"], date(2024, 11, 6))
        self.assertTrue(us["has_out_of_range_percentage"])
        self.assertEqual(us["inpatient_beds_reporting_pct"], Decimal("100.68"))
        self.assertEqual(us["covid_admissions"], 0)
        self.assertIsNone(us["influenza_admissions"])

    def test_flags_original_coverage_even_when_target_rounding_would_hide_the_anomaly(self):
        initial = reports(FIRST, history._STATE_AND_NATIONAL)
        national = next(row for row in initial if row["jurisdiction"] == "USA")
        national["numinptbedsperchosprep"] = "100.001"
        rows = history._records(FakeCDC({"rhwp-grxi": initial}), SECOND, "initial_release", "rhwp-grxi")
        us = next(dict(zip(history.COLUMNS, row)) for row in rows if row[0].endswith("|USA"))
        self.assertTrue(us["has_out_of_range_percentage"])
        self.assertEqual(us["inpatient_beds_reporting_pct"], Decimal("100.00"))

    def test_rejects_gaps_incomplete_partitions_duplicates_and_source_changes(self):
        third = SECOND + timedelta(weeks=1)
        for fake, message in (
            (FakeCDC({"ua7e-t2fy": reports(SECOND)}), "missing expected jurisdictions"),
            (FakeCDC({"ua7e-t2fy": reports(FIRST, history._STATE_AND_NATIONAL)}), "missing expected jurisdictions"),
            (FakeCDC({"ua7e-t2fy": reports(FIRST) + reports(SECOND)[:-1] + reports(FIRST)[:1]}), "duplicate"),
            (FakeCDC({"ua7e-t2fy": reports(FIRST)}, count_adjustment=1), "row counts differ"),
            (FakeCDC({"ua7e-t2fy": reports(FIRST)}, changed=True), "changed while reading"),
        ):
            with self.subTest(error=message), self.assertRaisesRegex(ValueError, message):
                history._records(fake, third, "revised", "ua7e-t2fy")

    @unittest.skipUnless(importlib.util.find_spec("duckdb"), "Parquet check requires DuckDB")
    def test_build_writes_typed_parquet_and_the_dashboard_uses_only_one_vintage(self):
        import duckdb

        class Clock(datetime):
            @classmethod
            def now(cls, tz=None):
                return cls(2024, 11, 17, tzinfo=timezone.utc)

        revised = reports(FIRST)
        revised[-1]["pctinptbedsocc"] = "77.1234"
        fake = FakeCDC({"ua7e-t2fy": revised, "rhwp-grxi": reports(FIRST, history._STATE_AND_NATIONAL)})
        with tempfile.TemporaryDirectory() as scratch, duckdb.connect() as database:
            path = Path(scratch) / "CDC history.parquet"
            with patch.object(history, "fetch", fake), patch.object(history, "datetime", Clock):
                history.build(path)
            database.read_parquet(str(path)).create_view("history")
            fields = database.execute("DESCRIBE history").fetchall()
            self.assertEqual(tuple(field[0] for field in fields), history.COLUMNS)
            field_types = {field[0]: field[1] for field in fields}
            self.assertEqual(field_types["week_ending"], "DATE")
            self.assertEqual(field_types["covid_admissions"], "BIGINT")
            self.assertEqual(field_types["inpatient_occupancy_pct"], "DECIMAL(12,4)")
            self.assertEqual(database.execute("SELECT count(*), count(DISTINCT source_key) FROM history").fetchone(), (124, 124))
            self.assertEqual(database.execute("SELECT max(inpatient_occupancy_pct) FROM history").fetchone(), (Decimal("77.1234"),))
            trend = database.execute(history.DASHBOARD_SQL.format(history="history")).fetchall()
            self.assertEqual([row[0] for row in trend], [FIRST])

    def test_history_rows_must_start_on_complete_saturday_boundaries(self):
        with self.assertRaisesRegex(ValueError, "reporting date"):
            history._week_ending({"weekendingdate":"2024-11-09"}, FIRST, SECOND)

    def test_history_publishes_source_row_count_for_traceable_build(self):
        from unittest.mock import Mock
        import sys
        database = Mock()
        connection = Mock()
        connection.__enter__ = Mock(return_value=database)
        connection.__exit__ = Mock(return_value=False)
        fake_duckdb = Mock()
        fake_duckdb.connect.return_value = connection
        with patch.dict(sys.modules, {"duckdb": fake_duckdb}), patch.object(history, "_records", return_value=[("fixture",)]):
            self.assertEqual(history.build(Path("fixture.parquet")), {"rows": 2})

    def test_source_count_rejects_noncanonical_and_oversized_numbers(self):
        for value in ("067", "9" * 4_500):
            with self.subTest(size=len(value)), self.assertRaisesRegex(ValueError, "invalid history count"):
                history._expected_count(lambda _: [{"row_count": value}], "resource", FIRST, SECOND)

    def test_revised_and_initial_source_ids_cannot_be_mixed(self):
        def unexpected_read(_url):
            self.fail("Invalid source identity reached the public endpoint")

        with self.assertRaisesRegex(ValueError, "source identity"):
            history._records(unexpected_read, SECOND, "revised", "rhwp-grxi")

    def test_second_feed_cannot_certify_changed_first_feed(self):
        fake = FakeCDC({
            "ua7e-t2fy": reports(FIRST),
            "rhwp-grxi": reports(FIRST, history._STATE_AND_NATIONAL),
        })
        snapshot = {}

        def read(url):
            response = fake(url)
            if "/api/views/ua7e-t2fy.json" in url and fake.metadata_calls["ua7e-t2fy"] == 3:
                return {"id": "ua7e-t2fy", "rowsUpdatedAt": 101}
            return response

        with self.assertRaisesRegex(ValueError, "changed before publication"):
            for vintage, dataset in history._DATASETS.items():
                history._records(read, SECOND, vintage, dataset, revisions=snapshot)
            history.verify_revisions(read, snapshot)

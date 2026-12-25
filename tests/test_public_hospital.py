"""Exercise the CDC public hospital adapter and its latest-week comparison."""

from datetime import date, timedelta
import sqlite3
import unittest
from urllib.parse import parse_qs, urlsplit

from public_data import source


TODAY = date(2026, 12, 20)
WEEK = "2026-12-19"


def report(jurisdiction="USA", week=WEEK, **metrics):
    return {"weekendingdate": f"{week}T00:00:00.000", "jurisdiction": jurisdiction, **metrics}


class PublicHospitalSourceTests(unittest.TestCase):
    def test_projects_only_public_fields_in_a_bounded_request(self):
        calls = []

        def fetch(url):
            calls.append(urlsplit(url))
            return [
                report("VA", totalconfc19newadm="0.0", totalconfc19newadmhosprep="7",
                       totalconfc19newadmperchosprep="95.2", ignored="not imported"),
                report(numinptbeds="682018.0", pctinptbedsocc="77.2400"),
                report("VA", "2026-12-12"),
            ]

        rows = source.feed(fetch, TODAY)
        self.assertEqual(len(calls), 1)
        self.assertEqual((calls[0].scheme, calls[0].hostname), ("https", source.HOST))
        query = parse_qs(calls[0].query)
        self.assertIn("weekendingdate >= '2026-10-25T00:00:00.000'", query["$where"][0])
        self.assertIn("weekendingdate < '2026-12-20T00:00:00.000'", query["$where"][0])
        self.assertNotIn("Region", query["$where"][0])
        self.assertEqual(query["$limit"], ["457"])
        self.assertIn("totalconfc19newadmhosprep", query["$select"][0].split(","))
        self.assertEqual([(r["week_ending"], r["jurisdiction"]) for r in rows], [
            ("2026-12-12", "VA"), (WEEK, "USA"), (WEEK, "VA"),
        ])
        self.assertEqual(rows[1]["inpatient_beds"], 682018)
        self.assertEqual(rows[1]["inpatient_occupancy_pct"], 77.24)
        self.assertEqual(rows[2]["covid_admissions"], 0)
        self.assertEqual(rows[2]["covid_reporting_hospitals"], 7)
        self.assertEqual(rows[2]["covid_reporting_pct"], 95.2)
        self.assertIsNone(rows[2]["rsv_admissions"])
        self.assertNotIn("ignored", rows[2])

    def test_rejects_ambiguous_or_invalid_reports(self):
        for payload, error in (
            ({"message": "upstream error"}, "malformed"),
            ([], "empty"),
            ([report()] * 457, "oversized"),
            ([report(), report()], "duplicate"),
            ([report(), report("Region 2")], "jurisdiction"),
            ([report("NY")], "no national row"),
            ([{"jurisdiction": "USA"}], "invalid reporting date"),
            ([report(week="2026-12-18")], "invalid reporting date"),
            ([report(week="2026-12-26")], "out-of-window"),
            ([report(week="2026-10-24")], "out-of-window"),
            ([report(totalconfc19newadm="1.5")], "invalid count"),
            ([report(totalconfc19newadm=True)], "invalid number"),
            ([report(totalconfc19newadm="-1")], "invalid number"),
            ([report(pctinptbedsocc="NaN")], "invalid number"),
        ):
            with self.subTest(error=error), self.assertRaisesRegex(ValueError, error):
                source.feed(lambda url: payload, TODAY)

    def test_out_of_range_coverage_does_not_discard_the_snapshot(self):
        rows = source.feed(lambda url: [
            report(),
            report("WI", pctinptbedsocc="76.8", pctinptbedsoccperchosprep="100.68"),
            report("VA", pctinptbedsoccperchosprep="95.2"),
        ], TODAY)
        by_jurisdiction = {row["jurisdiction"]: row for row in rows}
        self.assertIsNone(by_jurisdiction["WI"]["inpatient_reporting_pct"])
        self.assertEqual(by_jurisdiction["WI"]["inpatient_occupancy_pct"], 76.8)
        self.assertEqual(by_jurisdiction["VA"]["inpatient_reporting_pct"], 95.2)

    def test_rounds_to_the_target_decimal_and_rejects_values_that_cannot_fit(self):
        rows = source.feed(lambda url: [report(
            pctinptbedsocc="77.12345", numinptbedsperchosprep="100.001",
            numicubedsperchosprep="99.995")], TODAY)
        self.assertEqual(rows[0]["inpatient_occupancy_pct"], 77.1235)
        self.assertIsNone(rows[0]["inpatient_beds_reporting_pct"])
        self.assertEqual(rows[0]["icu_beds_reporting_pct"], 100.0)
        for fields in ({"pctinptbedsocc": "99999999.99995"}, {"numinptbedsperchosprep": "9999.995"}):
            with self.subTest(fields=fields), self.assertRaisesRegex(ValueError, "invalid percentage"):
                source.feed(lambda url: [report(**fields)], TODAY)

    def test_gold_uses_latest_week_and_only_comparable_observations(self):
        payload = [
            report(totalconfc19newadm="12", totalconfc19newadmhosprep="90",
                   totalconfc19newadmperchosprep="90", pctinptbedsocc="75.30",
                   pctinptbedsocchosprep="92", pctinptbedsoccperchosprep="92",
                   totalconfrsvnewadm="0", totalconfrsvnewadmhosprep="90",
                   totalconfrsvnewadmperchosprep="90"),
            report(week="2026-12-12", totalconfc19newadm="9", totalconfc19newadmhosprep="89",
                   totalconfc19newadmperchosprep="89", pctinptbedsocc="75.00",
                   pctinptbedsocchosprep="92", pctinptbedsoccperchosprep="92",
                   totalconfrsvnewadm="2", totalconfrsvnewadmhosprep="90",
                   totalconfrsvnewadmperchosprep="90"),
            report("CA", totalconfc19newadm="30"),
            report("CA", "2026-12-05", totalconfc19newadm="28"),
            report("AZ", "2026-12-12", totalconfc19newadm="10"),
        ]
        rows = source.feed(lambda url: payload, TODAY)
        with sqlite3.connect(":memory:") as database:
            database.row_factory = sqlite3.Row
            database.create_function("DATE_SUB", 2, lambda day, count: (
                date.fromisoformat(day) - timedelta(days=count)
            ).isoformat())
            database.create_function("DATEDIFF", 2, lambda later, early: (
                date.fromisoformat(later) - date.fromisoformat(early)
            ).days)
            data_columns = tuple(rows[0])
            database.execute(f"CREATE TABLE silver ({', '.join(data_columns)}, observed_at, source_name, source_url)")
            placeholders = ", ".join("?" for _ in range(len(data_columns) + 3))
            database.executemany(f"INSERT INTO silver VALUES ({placeholders})", [
                (*row.values(), "2026-12-20T04:00:00", source.SOURCE_NAME, source.SOURCE_URL)
                for row in rows
            ])
            sql = source.GOLD_SQL.format(silver="silver").replace("CURRENT_DATE()", f"'{TODAY}'")
            result = {row["jurisdiction"]: row for row in database.execute(sql)}

        self.assertEqual(set(result), {"CA", "USA"})
        national = result["USA"]
        self.assertEqual(national["jurisdiction_level"], "national")
        self.assertEqual(national["occupancy_observation_date"], "2026-12-16")
        self.assertEqual(national["week_ending"], WEEK)
        self.assertEqual(national["data_lag_days"], 1)
        self.assertIsNone(national["covid_admissions_change"])
        self.assertEqual(national["rsv_admissions_change"], -2)
        self.assertAlmostEqual(national["inpatient_occupancy_change_pp"], 0.30)
        self.assertIsNone(result["CA"]["previous_week_ending"])

    def test_date_only_row_is_not_a_provider_timestamp(self):
        with self.assertRaisesRegex(ValueError, "reporting date"):
            source.feed(lambda _: [{"weekendingdate": WEEK, "jurisdiction": "USA"}], TODAY)

    def test_exact_cdc_metrics_allow_decimal_inputs_without_binary_rounding(self):
        from decimal import Decimal
        self.assertEqual(source._number(Decimal("77.123449999999999999"), "occupancy", "DECIMAL(12, 4)"),
                         Decimal("77.1234"))


if __name__ == "__main__":
    unittest.main()

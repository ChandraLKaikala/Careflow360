"""Checks across CDC response parsing and the local publication boundary."""
from datetime import datetime, timezone
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from public_data import history, refresh, source
from test_public_window import SHA, ROWS, OK, window
from test_public_hospital import TODAY, report


class PublicObservations(unittest.TestCase):
    def test_rounded_occupancy_cannot_cross_the_comparison_boundary(self):
        row = source.feed(lambda _: [report(pctinptbedsocc="100.00001", pcticubedsocc="100")], TODAY)[0]
        self.assertIsNone(row["inpatient_occupancy_pct"])
        self.assertEqual(row["icu_occupancy_pct"], 100)

    def test_wrong_dataset_metadata_cannot_attest_to_revision(self):
        with self.assertRaises(ValueError):
            history._source_version(lambda _: {"id": "rhwp-grxi", "rowsUpdatedAt": 100}, "ua7e-t2fy")

    def test_noncanonical_receipt_time_cannot_certify_write(self):
        now = datetime.now(timezone.utc).isoformat()
        snapshot = refresh.digest(refresh.pack(ROWS))
        receipt = [[snapshot, snapshot, SHA, now.replace("T", "!"), source.SOURCE_NAME, source.SOURCE_URL, "1"]]
        with patch.object(refresh, "install"), patch.object(refresh, "statement", side_effect=[OK, [], OK, receipt]):
            with self.assertRaisesRegex(ValueError, "readback"):
                refresh.publish(ROWS, now, SHA)

    def test_matching_digest_cannot_admit_unreviewed_or_missing_fields(self):
        self.refuse(lambda row: row.update(unknown="extra"))
        self.refuse(lambda row: row.pop("icu_beds"))

    def test_sql_cast_must_not_hide_invalid_staged_counts(self):
        for value in (-1, True, "12", 1.5, 2**63):
            with self.subTest(value=value):
                self.refuse(lambda row: row.update(icu_beds=value))

    def test_staged_percentages_must_already_be_normalized(self):
        for value in (-1, 100.01, 99.999, "95", True):
            with self.subTest(value=value):
                self.refuse(lambda row: row.update(icu_reporting_pct=value))

    def refuse(self, mutate):
        now = datetime.now(timezone.utc)
        rows = window(None, now.date())
        mutate(rows[0])
        observed = now.isoformat()
        digest = refresh.staged_digest(observed, SHA, refresh.pack(rows))
        with TemporaryDirectory() as root, patch.dict(os.environ, {
                "RUNNER_TEMP": root, "GITHUB_REF": "refs/heads/main", "GITHUB_SHA": SHA,
        }, clear=True), patch.object(refresh, "publish") as publish:
            (Path(root) / "public-window.json").write_text(json.dumps([observed, rows, SHA, digest]))
            with self.assertRaisesRegex(ValueError, "observation"):
                refresh.main("publish")
            publish.assert_not_called()

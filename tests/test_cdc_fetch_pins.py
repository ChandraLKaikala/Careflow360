"""Exercise the separate GitHub fetch and publish trust boundary without credentials."""
import hashlib
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from public_data import refresh, publish_history
from test_public_window import SHA, window


class FetchPins(unittest.TestCase):
    def setUp(self):
        root = Path(self.enterContext(TemporaryDirectory()))
        self.output = root / "outputs"
        self.enterContext(patch.dict(os.environ, {
            "GITHUB_ACTIONS": "true", "GITHUB_SHA": SHA, "GITHUB_REF": "refs/heads/main",
            "GITHUB_OUTPUT": str(self.output), "RUNNER_TEMP": str(root),
        }, clear=True))
        self.root = root

    def test_snapshot_replacement_with_new_internal_hash(self):
        with patch.object(refresh.source, "feed", side_effect=window):
            refresh.main("fetch")
        path = self.root / "public-window.json"
        digest = hashlib.sha256(path.read_bytes()).hexdigest()
        os.environ["CDC_SNAPSHOT_DIGEST"] = digest
        with patch.object(refresh, "publish") as publish:
            refresh.main("publish")
            publish.assert_called_once()
            observed, rows, rev, _ = json.loads(path.read_bytes())
            rows.reverse()
            path.write_text(refresh.encode([observed, rows, rev,
                                            refresh.staged_digest(observed, rev, refresh.pack(rows))]))
            with self.assertRaisesRegex(ValueError, "fetch digest"):
                refresh.main("publish")
            publish.assert_called_once()
        self.assertEqual(self.output.read_text(), f"receipt_sha256={digest}\n")

    def test_history_pair_replacement_and_missing_digest(self):
        path = self.root / "public-history.parquet"
        receipt = path.with_suffix(".json")
        def build(p):
            p.write_bytes(b"PAR1originalPAR1")
            return {"rows": 1}

        with patch.object(publish_history.history, "build", side_effect=build):
            publish_history.main("fetch")
        digest = hashlib.sha256(receipt.read_bytes()).hexdigest()
        with patch.object(publish_history, "publish") as publish:
            for invalid in ("", "0" * 64, digest.upper()):
                os.environ["CDC_HISTORY_DIGEST"] = invalid
                with self.assertRaisesRegex(ValueError, "fetch digest"):
                    publish_history.main("publish")
            publish.assert_not_called()
            os.environ["CDC_HISTORY_DIGEST"] = digest
            publish_history.main("publish")
            path.write_bytes(b"PAR1replacementPAR1")
            receipt.write_text(json.dumps({**json.loads(receipt.read_bytes()), "digest": publish_history.file_digest(path)}))
            with self.assertRaisesRegex(ValueError, "fetch digest"):
                publish_history.main("publish")
            publish.assert_called_once()
        self.assertEqual(self.output.read_text(), f"receipt_sha256={digest}\n")

    def test_fetch_receipt_binds_count_and_rejects_partial_first_install(self):
        def build(path):
            path.write_bytes(b"PAR1originalPAR1")
            return {"rows": 2}

        with patch.object(publish_history.history, "build", side_effect=build):
            publish_history.main("fetch")
        receipt = (self.root / "public-history.json").read_bytes()
        os.environ.update(CDC_HISTORY_DIGEST=hashlib.sha256(receipt).hexdigest(),
                          GITHUB_RUN_ID="15", GITHUB_RUN_ATTEMPT="1")
        marker = publish_history.MARKER
        responses = [[], [[marker]], [], [[marker, "MANAGED"]], [], [["1", "1", "30", "0"]]]
        with patch.object(publish_history, "files_request"), patch.object(
                refresh, "statement", side_effect=responses) as sql:
            with self.assertRaisesRegex(ValueError, "row count"):
                publish_history.main("publish")
            self.assertFalse(any("CREATE TABLE" in c.args[0] or "MERGE INTO" in c.args[0]
                                 for c in sql.call_args_list))

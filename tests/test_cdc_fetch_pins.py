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
        with patch.object(publish_history.history, "build", side_effect=lambda p: p.write_bytes(b"PAR1originalPAR1")):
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
            receipt.write_text(json.dumps({"revision": SHA, "digest": publish_history.file_digest(path)}))
            with self.assertRaisesRegex(ValueError, "fetch digest"):
                publish_history.main("publish")
            publish.assert_called_once()
        self.assertEqual(self.output.read_text(), f"receipt_sha256={digest}\n")

"""Offline replay evidence and validation-folder guards."""
import ast
import json
import math
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest import TestCase

ROOT = Path(__file__).resolve().parents[1]
GEN = ROOT / "src/notebooks/01_generate_sample_data.py"
STREAMS = ("adt", "triage", "vitals", "chief_complaints")

def load(path, names, scope):
    nodes = [n for n in ast.parse(path.read_text(encoding="utf-8")).body if isinstance(n, ast.FunctionDef) and n.name in names]
    exec(compile(ast.Module(body=nodes, type_ignores=[]), str(path), "exec"), scope)
    return scope

class ReplayEvidence(TestCase):
    def test_parser_rejects_duplicate_and_oversized_receipts(self):
        parse = load(GEN, {"parse_manifest_text"}, {"json": json})["parse_manifest_text"]
        for value in ('{"a":1,"a":2}', '{"x":{"a":1,"a":2}}', '{"delay": NaN}',
                      '{"value": 1e99999}', " " * 65536):
            with self.assertRaises(ValueError):
                parse(value)

    def test_manifest_metadata_fails_closed(self):
        inventory = load(GEN, {"manifest_inventory"}, dict(math=math, re=re, datetime=datetime, timedelta=timedelta, timezone=timezone, STREAMS=STREAMS, run_id="test"))["manifest_inventory"]
        valid = dict(format_version=1, num_batches=2, num_patients=50,
                     generated_at_utc="2026-12-10T00:00:00Z", seconds_between_batches=0,
                     batches={name: {"batch_test_0000.json": "a"*64, "batch_test_0001.json": "b"*64} for name in STREAMS})
        inventory(valid)
        for key, value in (("format_version", True), ("generated_at_utc", "bad"), ("generated_at_utc", "2099-01-01T00:00:00Z"), ("generated_at_utc", "2026-12-10T00:00:00"), ("seconds_between_batches", True), ("seconds_between_batches", float("nan"))):
            with self.assertRaises(ValueError):
                inventory({**valid, key: value})
        with self.assertRaisesRegex(ValueError, "total waiting"):
            inventory({**valid, "num_batches": 3, "seconds_between_batches": 200})

    def test_committed_retry_checks_landing_before_staging_lookup(self):
        source = GEN.read_text(encoding="utf-8")
        cleanup = source.split("def clean_committed_staging", 1)[1].split("def pending_landing_files", 1)[0]
        self.assertLess(cleanup.index("verify_committed_landing(manifest)"), cleanup.index("list_names(base)"))
        self.assertIn("Invalid landing backlog count", source)
        self.assertIn("Unsafe nested landing directory", source)
        self.assertIn("Landing directory traversal exceeds", source)

    def test_canonical_validation_folder(self):
        from pathlib import PurePosixPath
        validate = load(ROOT / "scripts/submit_temporal_training_check.py", {"validation_folder"}, {"PurePosixPath": PurePosixPath})["validation_folder"]
        self.assertEqual(str(validate("/Workspace/Users/example/archive/check")), "/Workspace/Users/example/archive/check")
        for path in ("/Workspace/Users/example/archive/../check", "/Workspace/Users/example/archive//check", "/Workspace/Users/example/archive/check\n", "/Workspace/Users/example"):
            with self.assertRaises(ValueError):
                validate(path)

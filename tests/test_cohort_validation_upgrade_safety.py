"""Offline cohort and upgrade evidence checks."""
import ast
import json
import posixpath
import re
import sqlite3
from pathlib import Path
from types import SimpleNamespace as NS
from unittest import TestCase
from unittest.mock import Mock

ROOT = Path(__file__).resolve().parents[1]

def load(file, name, scope):
    tree = ast.parse((ROOT / "src/notebooks" / file).read_text(encoding="utf-8"))
    fn = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == name)
    exec(compile(ast.Module(body=[fn], type_ignores=[]), file, "exec"), scope)
    return scope[name]

class Evidence(TestCase):
    def test_manifest_guards_before_read(self):
        fs = Mock()
        fn = load("06_validate.py", "expected_stream_counts_from_manifest", dict(re=re,json=json,dbutils=NS(fs=fs)))
        for args in (("../run",50,"workspace","schema","landing"),("run",True,"workspace","schema","landing"),("run",50,"workspace","../schema","landing")):
            with self.assertRaises(ValueError):
                fn(*args)
        fs.head.assert_not_called()
        for raw in ('{"run_id":"run","run_id":"other"}', " " * 65536):
            fs.head.return_value=raw
            with self.assertRaises(RuntimeError):
                fn("run",50,"workspace","schema","landing")
        fs.head.return_value=json.dumps(dict(run_id="run",num_patients=50,format_version=True,rows=dict(triage=50,vitals=150,adt=50,chief_complaints=50)))
        with self.assertRaisesRegex(RuntimeError,"format version"):
            fn("run",50,"workspace","schema","landing")

    def test_lifecycle_rejects_invalid_counts_and_binds_prefix(self):
        spark=Mock()
        spark.sql.return_value.first.return_value={"total":50,"unique_patients":50,"invalid":False}
        fn=load("06_validate.py","validate_replay_adt",dict(spark=spark,re=re))
        self.assertTrue(fn("workspace.silver.adt","run",50))
        self.assertEqual(spark.sql.call_args.kwargs["args"], {"prefix":"Prun-"})
        sql=spark.sql.call_args.args[0]
        self.assertIn("invalid_type > 0",sql)
        self.assertIn("invalid_identity > 0",sql)
        with self.assertRaises(ValueError):
            fn("unsafe;sql","run",50)

    def test_replay_lifecycle_queries_order_and_location(self):
        class CountIf:
            def __init__(self):
                self.count = 0

            def step(self, condition):
                self.count += bool(condition)

            def finalize(self):
                return self.count

        with sqlite3.connect(":memory:") as db:
            db.row_factory = sqlite3.Row
            db.execute("""CREATE TABLE adt (patient_id TEXT, encounter_id TEXT,
                event_type TEXT, event_ts TEXT, department TEXT, bed_id TEXT)""")
            db.create_aggregate("count_if", 1, CountIf)
            db.create_function("startswith", 2, lambda value, prefix: value.startswith(prefix))
            def sql(statement, args):
                return NS(first=lambda: db.execute(statement.replace("workspace.silver.adt", "adt"), args).fetchone())
            fn = load("06_validate.py", "validate_replay_adt", dict(spark=NS(sql=sql), re=re))
            admit = ("A01_ADMIT", "2026-12-10T01:10:00", "Emergency", None)
            transfer = ("A02_TRANSFER", "2026-12-10T01:20:00", "ICU", None)
            discharge = ("A03_DISCHARGE", "2026-12-10T01:30:00", "ICU", None)
            for events, valid in [
                ([admit], True),
                ([admit, transfer, discharge], True),
                ([admit, ("A03_DISCHARGE", discharge[1], "Emergency", None)], True),
                ([admit, transfer, discharge, ("A02_TRANSFER", "2026-12-10T01:25:00", "Medical", None)], False),
                ([admit, ("A02_TRANSFER", admit[1], "ICU", None), discharge], False),
                ([admit, ("A02_TRANSFER", discharge[1], "ICU", None), discharge], False),
                ([admit, transfer, ("A03_DISCHARGE", discharge[1], "Emergency", None)], False),
                ([admit, ("A02_TRANSFER", transfer[1], "Emergency", None)], False),
                ([admit, ("A02_TRANSFER", transfer[1], None, None)], False),
                ([("A01_ADMIT", admit[1], "ICU", None)], False),
            ]:
                with self.subTest(events=events):
                    db.execute("DELETE FROM adt")
                    db.executemany("INSERT INTO adt VALUES (?,?,?,?,?,?)",
                                   [("Prun-1", "encounter", *row) for row in events])
                    self.assertEqual(not fn("workspace.silver.adt", "run", 1), valid)

    def test_upgrade_requires_canonical_root(self):
        fn=load("08_upgrade_existing_daily_job.py","canonical_notebook_root",{})
        self.assertEqual(fn("/Workspace/Users/test/project/src/notebooks"),"/Workspace/Users/test/project/src/notebooks")
        for value in ("/Users/test/../project/src/notebooks","/Users/test/project/src/notebooks\n","/Users/test/project"):
            with self.assertRaises(ValueError):
                fn(value)

    def test_pipeline_rejects_duplicate_extra_and_nested_paths(self):
        fn=load("08_upgrade_existing_daily_job.py","pipeline_source_paths",dict(posixpath=posixpath,SCHEMA="careflow360"))
        root="/Users/test/project/src/notebooks"
        base="/Users/test/project/src/pipelines/"
        good=[base+x+".py" for x in ("01_bronze","02_silver","03_gold")]
        for paths in (good+[good[0]], good+[base+"extra.py"], good+[base+"nested/01_bronze.py"], good+[base+"../pipelines/extra.py"]):
            spec=NS(catalog="workspace",schema="careflow360",target=None,continuous=False,root_path=None,libraries=[NS(as_dict=lambda p=p:{"file":{"path":p}}) for p in paths])
            with self.assertRaises(RuntimeError):
                fn(spec,root)

    def test_manifest_cannot_certify_counts_from_a_malformed_batch_inventory(self):
        from test_deployment_readiness_contract import generate_run, read_manifest
        fs, dbutils = generate_run('daily-proof')
        path = '/Volumes/workspace/careflow360/landing/manifests/daily-proof.json'
        original = fs.files[path]
        for field, value in [('format_version', None), ('generated_at_utc', 'invalid'),
                             ('generated_at_utc', '2099-12-31T00:00:00Z'), ('num_batches', 0),
                             ('seconds_between_batches', float('nan')), ('seconds_between_batches', 200),
                             ('batches', {})]:
            with self.subTest(field=field):
                data = json.loads(original)
                if field == 'format_version':
                    data.pop(field)
                else:
                    data[field] = value
                fs.files[path] = json.dumps(data)
                with self.assertRaises(RuntimeError):
                    read_manifest(dbutils, 'daily-proof')

    def test_lifecycle_rejects_two_encounters_for_one_manifest_patient(self):
        spark = Mock()
        spark.sql.return_value.first.return_value = {"total": 2, "invalid": 0, "unique_patients": 1}
        fn = load("06_validate.py", "validate_replay_adt", dict(spark=spark, re=re))
        self.assertTrue(fn("workspace.silver.adt", "run", 2))

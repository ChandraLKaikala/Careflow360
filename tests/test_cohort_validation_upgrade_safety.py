"""Offline cohort and upgrade evidence checks."""
import ast
import json
import posixpath
import re
from pathlib import Path
from types import SimpleNamespace as NS
from unittest import TestCase
from unittest.mock import Mock

ROOT = Path(__file__).resolve().parents[1]

def load(file, name, scope):
    tree = ast.parse((ROOT / "src/notebooks" / file).read_text())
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
        spark.sql.return_value.first.return_value={"total":50,"invalid":False}
        fn=load("06_validate.py","validate_replay_adt",dict(spark=spark,re=re))
        self.assertTrue(fn("workspace.silver.adt","run",50))
        self.assertEqual(spark.sql.call_args.kwargs["args"], {"prefix":"Prun-"})
        sql=spark.sql.call_args.args[0]
        self.assertIn("invalid_type > 0",sql)
        self.assertIn("invalid_identity > 0",sql)
        with self.assertRaises(ValueError):
            fn("unsafe;sql","run",50)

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

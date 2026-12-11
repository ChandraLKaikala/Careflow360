"""Screenshot requirements: isolate experimental targets and fail closed on occupancy."""
import ast
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import Mock
import yaml

ROOT = Path(__file__).resolve().parents[1]


class ScreenshotSafety(unittest.TestCase):
    def test_target_namespaces_and_unpaused_schedules(self):
        bundle = yaml.safe_load((ROOT / "databricks.yml").read_text(encoding="utf-8"))
        uc = yaml.safe_load((ROOT / "resources/01_uc.yml").read_text(encoding="utf-8"))["resources"]
        # Both dev and free targets have UNPAUSED schedules for Free Edition
        self.assertEqual(bundle["targets"]["dev"]["resources"]["jobs"]["careflow360_job"]["schedule"]["pause_status"], "UNPAUSED")
        self.assertEqual(bundle["targets"]["free"]["resources"]["jobs"]["careflow360_job"]["schedule"]["pause_status"], "UNPAUSED")
        for target in ("dev", "free"):
            config = bundle["targets"][target]
            for key in ("schema", "bronze_schema", "silver_schema", "gold_schema", "experiment_suffix"):
                self.assertIn(target, config["variables"][key])
                self.assertNotEqual(config["variables"][key], bundle["variables"][key]["default"])
        for layer in ("bronze", "silver", "gold"):
            self.assertEqual(uc["schemas"][layer + "_schema"]["name"], "${var." + layer + "_schema}")

    def load(self, spark, schema="careflow360"):
        tree = ast.parse((ROOT / "src/notebooks/01_generate_sample_data.py").read_text(encoding="utf-8"))
        fn = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == "load_open_beds")
        scope = dict(spark=spark, catalog="workspace", schema=schema, iso=str,
                     timedelta=timedelta, BED_POOLS={"ED": ("ED", 2)},
                     open_beds_sql=lambda table, cutoff: table)
        exec(compile(ast.Module(body=[fn], type_ignores=[]), "<occupancy>", "exec"), scope)
        return scope["load_open_beds"](datetime.now(timezone.utc))

    def test_existing_unreadable_table_is_not_treated_as_empty(self):
        spark = Mock()
        spark.catalog.tableExists.return_value = True
        spark.sql.side_effect = PermissionError("unavailable")
        with self.assertRaises(PermissionError):
            self.load(spark)

    def test_bound_and_isolated_fallback(self):
        spark = Mock()
        spark.catalog.tableExists.return_value = True
        spark.sql.return_value.limit.return_value.collect.return_value = [{"bed": str(i)} for i in range(3)]
        with self.assertRaisesRegex(RuntimeError, "capacity"):
            self.load(spark)
        spark.sql.return_value.limit.assert_called_once_with(3)
        spark.reset_mock()
        spark.catalog.tableExists.return_value = False
        self.assertEqual(self.load(spark, "careflow360_dev_pipeline"), set())
        self.assertEqual(spark.catalog.tableExists.call_count, 2)

    def test_explicit_upgrade_root(self):
        source = (ROOT / "src/notebooks/08_upgrade_existing_daily_job.py").read_text(encoding="utf-8")
        self.assertNotIn("getContext().notebookPath()", source)
        self.assertIn("Supply notebook_root explicitly", source)

    def test_explicit_reviewed_presentation_columns(self):
        source = (ROOT / "src/notebooks/03_create_views.py").read_text(encoding="utf-8")
        tree = ast.parse(source)
        assignment = next(n for n in tree.body if isinstance(n, ast.Assign)
                          and any(isinstance(x, ast.Name) and x.id == "PRESENTATION_COLUMNS" for x in n.targets))
        mapping = ast.literal_eval(assignment.value)
        self.assertEqual(len(mapping), 15)
        self.assertNotIn('AS SELECT * FROM {CATALOG}.{PIPELINE_SCHEMA}', source)
        for table, names in mapping.items():
            self.assertTrue(names, table)
            self.assertEqual(len(set(names)), len(names), table)
        self.assertIn("encounter_id", mapping["gold_patient_360"])
        self.assertIn("rejection_reason", mapping["silver_triage_quarantine"])

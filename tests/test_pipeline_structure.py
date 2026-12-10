"""Static per-cell compilation and Spark Declarative Pipeline dependency audit.

This verifies source contracts; it does NOT execute a Spark or Databricks pipeline.
"""
import ast
import pathlib
import re
from types import SimpleNamespace
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[1]
PIPELINES = ROOT / "src/pipelines"
NOTEBOOKS = [ROOT / "src/notebooks", ROOT / "presentations"]


def constant_string(node):
    return node.value if isinstance(node, ast.Constant) and isinstance(node.value, str) else None


def keyword(call, name):
    return next((constant_string(v.value) for v in call.keywords if v.arg == name), None)


class CellAndPipelineTests(unittest.TestCase):
    def test_every_databricks_source_cell_compiles(self):
        cells_checked = 0
        for root in NOTEBOOKS:
            for path in root.glob("*.py"):
                source = path.read_text(encoding="utf-8")
                sections = source.split("# COMMAND ----------")
                for cell_index, cell in enumerate(sections):
                    ast.parse(cell, filename=f"{path}:{cell_index}")
                    cells_checked += 1
        self.assertGreater(cells_checked, 30)

    def test_declared_pipeline_tables_and_input_dependencies(self):
        declared = set()
        referenced = set()
        collected = {}
        for path in sorted(PIPELINES.glob("*.py")):
            tree = ast.parse(path.read_text(encoding="utf-8"))
            functions = [node for node in tree.body if isinstance(node, ast.FunctionDef)]
            for function in functions:
                for decorator in function.decorator_list:
                    if isinstance(decorator, ast.Call) and isinstance(decorator.func, ast.Attribute) and decorator.func.attr in ("table", "materialized_view"):
                        name = keyword(decorator, "name")
                        if name is None and decorator.args:
                            name = constant_string(decorator.args[0])
                        if name:
                            self.assertNotIn(name, declared, f"Duplicate pipeline table {name}")
                            declared.add(name)
                            collected[name] = path.name
            for call in (node for node in ast.walk(tree) if isinstance(node, ast.Call)):
                if isinstance(call.func, ast.Attribute) and call.func.attr == "create_streaming_table":
                    name = keyword(call, "name") or (constant_string(call.args[0]) if call.args else None)
                    if name:
                        self.assertNotIn(name, declared, f"Duplicate pipeline table {name}")
                        declared.add(name)
                if isinstance(call.func, ast.Attribute) and call.func.attr == "table" and call.args:
                    name = constant_string(call.args[0])
                    if name:
                        referenced.add(name)
                if isinstance(call.func, ast.Name) and call.func.id == "latest_per_patient" and call.args:
                    name = constant_string(call.args[0])
                    if name:
                        referenced.add(name)
                if isinstance(call.func, ast.Attribute) and call.func.attr == "create_auto_cdc_flow":
                    target = keyword(call, "target")
                    source = keyword(call, "source")
                    self.assertEqual(target, "silver_patient_location_history")
                    self.assertEqual(source, "silver_adt")
                    self.assertEqual(keyword(call, "stored_as_scd_type"), "2")
                    sequence_by = next(item.value for item in call.keywords if item.arg == "sequence_by")
                    self.assertEqual(ast.unparse(sequence_by), "adt_sequence()")
                    excluded = next(item.value for item in call.keywords if item.arg == "except_column_list")
                    self.assertNotIn("_event_seq", ast.literal_eval(excluded))
        self.assertEqual(len(declared), 15)
        self.assertEqual(referenced - declared, set(), f"Pipeline depends on undefined tables: {referenced - declared}")
        self.assertTrue({
            "bronze_triage", "silver_triage", "silver_patient_location_history",
            "gold_patient_360", "gold_hospital_command_center", "gold_triage_training",
        }.issubset(declared))

    def test_gold_external_bronze_source_requires_a_distinct_isolated_schema(self):
        tree = ast.parse((PIPELINES / "03_gold.py").read_text(encoding="utf-8"))
        configuration = []
        for node in tree.body:
            if isinstance(node, (ast.Assign, ast.If)):
                configuration.append(node)
            if isinstance(node, ast.Assign) and ast.unparse(node.targets[0]) == "BRONZE_ADT_SOURCE":
                break
        module = compile(ast.Module(body=configuration, type_ignores=[]), "gold_source_config", "exec")

        def bronze_source(overrides):
            scope = {"spark": SimpleNamespace(conf=overrides), "re": re}
            exec(module, scope)
            return scope["BRONZE_ADT_SOURCE"]

        self.assertEqual(bronze_source({}), "bronze_adt")
        isolated = {
            "careflow.catalog": "test_catalog",
            "careflow.schema": "careflow_probe_state_v2",
            "careflow.streaming_state_profile": "isolated_v2",
            "careflow.bronze_source_schema": "careflow360",
        }
        self.assertEqual(bronze_source(isolated), "test_catalog.careflow360.bronze_adt")
        for key, value in (
            ("careflow.schema", "careflow360"),
            ("careflow.schema", "ordinary_schema"),
            ("careflow.streaming_state_profile", "legacy"),
            ("careflow.bronze_source_schema", "catalog.schema"),
        ):
            with self.subTest(key=key, value=value), self.assertRaisesRegex(ValueError, "fresh isolated v2"):
                bronze_source({**isolated, key: value})

    def test_operational_gold_uses_asof_and_nonempty_identity_filters(self):
        source = (PIPELINES / "03_gold.py").read_text(encoding="utf-8")
        tree = ast.parse(source)
        constants = [node for node in tree.body if isinstance(node, ast.Assign)
                     and ast.unparse(node.targets[0]) in {
                         "PLAUSIBLE_EVENT_TIME", "OPERATIONAL_EVENT_TIME", "OPERATIONAL_EVENT_KEYS"
                     }]
        scope = {}
        exec(compile(ast.Module(body=constants, type_ignores=[]), "gold_asof", "exec"), scope)
        self.assertIn("event_ts <= current_timestamp()", scope["OPERATIONAL_EVENT_TIME"])
        for key in ("event_id", "patient_id", "encounter_id"):
            self.assertIn(f"{key} IS NOT NULL AND length(trim({key})) > 0",
                          scope["OPERATIONAL_EVENT_KEYS"])
        functions = {node.name: ast.unparse(node) for node in tree.body
                     if isinstance(node, ast.FunctionDef)}
        for name in ("latest_per_patient", "reconcile_latest_adt", "gold_department_hourly"):
            self.assertIn("where(OPERATIONAL_EVENT_TIME)", functions[name])
            self.assertIn("where(OPERATIONAL_EVENT_KEYS)", functions[name])
        self.assertIn("where(PLAUSIBLE_EVENT_TIME)", functions["gold_triage_training"])

    def test_silver_identity_predicate_rejects_null_or_blank_keys(self):
        import sqlite3
        source = (PIPELINES / "02_silver.py").read_text(encoding="utf-8")
        tree = ast.parse(source)
        node = next(node for node in tree.body if isinstance(node, ast.Assign)
                    and ast.unparse(node.targets[0]) == "VALID_EVENT_KEYS")
        scope = {}
        exec(compile(ast.Module(body=[node], type_ignores=[]), "<keys>", "exec"), scope)
        with sqlite3.connect(":memory:") as db:
            db.execute("CREATE TABLE events(event_id TEXT, patient_id TEXT, encounter_id TEXT)")
            db.executemany("INSERT INTO events VALUES(?,?,?)", [
                ("event", "patient", "encounter"), (None, "patient", "encounter"),
                ("event", " ", "encounter"), ("event", "patient", ""),
            ])
            self.assertEqual(db.execute("SELECT count(*) FROM events WHERE " + scope["VALID_EVENT_KEYS"]).fetchone()[0], 1)
        self.assertLess(source.index(".where(VALID_EVENT_KEYS)"), source.index(".withWatermark("))
        self.assertIn("~F.expr(VALID_EVENT_KEYS)", source)
        self.assertIn('F.lit("missing_encounter_id")', source)

    def test_all_materialized_gold_views_have_unique_names(self):
        path = PIPELINES / "03_gold.py"
        tree = ast.parse(path.read_text(encoding="utf-8"))
        names = []
        for node in ast.walk(tree):
            if isinstance(node, ast.FunctionDef) and node.name.startswith("gold_"):
                names.append(node.name)
                self.assertTrue(any(
                    isinstance(d, ast.Call) and isinstance(d.func, ast.Attribute)
                    and d.func.attr == "materialized_view"
                    for d in node.decorator_list
                ), f"Gold source {node.name} has no materialized_view decorator")
        self.assertEqual(len(names), 5)


if __name__ == "__main__":
    unittest.main(verbosity=2)

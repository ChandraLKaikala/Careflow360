"""Executable offline contracts for insert-new-patients and insert-only Delta MERGE.

These mocks do not replace a Databricks/Lakeflow runtime integration run.
"""
import ast
import pathlib
import sqlite3
import types
import unittest

import yaml

ROOT = pathlib.Path(__file__).resolve().parents[1]
VALIDATION_PATH = ROOT / "src/notebooks/06_validate.py"
ML_PATH = ROOT / "src/notebooks/04_train_triage_model.py"
GENERATOR_PATH = ROOT / "src/notebooks/01_generate_sample_data.py"


def function_from_notebook(path, name, globals_):
    tree = ast.parse(path.read_text(encoding="utf-8"))
    fns = [n for n in ast.walk(tree) if isinstance(n, ast.FunctionDef) and n.name == name]
    assert len(fns) == 1, (path, name, fns)
    scope = dict(globals_)
    exec(compile(ast.Module(body=fns, type_ignores=[]), str(path), "exec"), scope)
    return scope[name]


class Column:
    def __init__(self, name):
        self.name = name

    def startswith(self, prefix):
        return ("prefix", self.name, prefix)

    def __gt__(self, value):
        return ("gt", self.name, value)

    def isNull(self):
        return NullCheck(self.name)


class NullCheck:
    """Fake Column.isNull() supporting the __or__ used by the null-key
    prediction-grain check in 06_validate."""

    def __init__(self, name):
        self.name = name

    def __or__(self, other):
        assert isinstance(other, NullCheck)
        return ("isnull_or", self.name, other.name)


class Aggregate:
    def __init__(self, expression):
        self.expression = expression

    def alias(self, alias):
        return self


class Functions:
    @staticmethod
    def col(name):
        return Column(name)

    @staticmethod
    def count(_):
        return Aggregate("count")

    @staticmethod
    def countDistinct(_):
        return Aggregate("countDistinct")


class FakeTable:
    def __init__(self, rows):
        self.rows = rows
        self.columns = ["patient_id", "encounter_id", "predicted_triage_acuity"]

    def where(self, predicate):
        if isinstance(predicate, str):
            import sqlite3
            with sqlite3.connect(":memory:") as db:
                db.execute("CREATE TABLE pairs (patient_id TEXT, encounter_id TEXT)")
                db.executemany("INSERT INTO pairs VALUES (?, ?)",
                               [(row.get("patient_id"), row.get("encounter_id")) for row in self.rows])
                matched = db.execute(f"SELECT rowid FROM pairs WHERE {predicate}")
                return FakeTable([self.rows[index - 1] for index, in matched])
        operation, column, value = predicate
        if operation == "prefix":
            return FakeTable([r for r in self.rows if r[column].startswith(value)])
        if operation == "gt":
            return FakeTable([r for r in self.rows if r[column] > value])
        if operation == "isnull_or":
            return FakeTable([r for r in self.rows
                              if r[column] is None or r[value] is None])
        raise ValueError(predicate)

    def agg(self, *args):
        rows = self.rows
        return types.SimpleNamespace(
            first=lambda: {"rows": len(rows), "unique_patients": len({r["patient_id"] for r in rows})}
        )

    def groupBy(self, *names):
        groups = {}
        for row in self.rows:
            key = tuple(row[name] for name in names) if len(names) > 1 else row[names[0]]
            groups[key] = groups.get(key, 0) + 1
        return FakeGrouped(groups)

    def limit(self, n):
        return FakeTable(self.rows[:n])

    def count(self):
        return len(self.rows)


class FakeGrouped:
    def __init__(self, groups):
        self.groups = groups

    def count(self):
        rows = []
        for key, n in self.groups.items():
            if isinstance(key, tuple):
                row = dict(zip(("patient_id", "encounter_id"), key))
            else:
                row = {"patient_id": key}
            row["count"] = n
            rows.append(row)
        return FakeTable(rows)


class FakeSpark:
    def __init__(self, datasets):
        self.datasets = datasets
        self.catalog = types.SimpleNamespace(tableExists=lambda name: name in self.datasets)

    def table(self, name):
        return FakeTable(self.datasets[name])


class PredictionSpark(FakeSpark):
    """Run the notebook count query on SQLite, simulating Delta statement receipts."""
    def __init__(self, rows):
        super().__init__({"predictions": rows} if rows is not None else {})
        self.staged = None
        self.sql_calls = []

    def source(self, rows):
        return types.SimpleNamespace(
            columns=FakeTable(rows).columns,
            createOrReplaceTempView=lambda name: self.stage(name, rows),
        )

    def stage(self, name, rows):
        assert name == "careflow_new_intake_predictions"
        self.staged = rows

    def sql(self, statement):
        statement = " ".join(statement.split())
        self.sql_calls.append(statement)
        if statement.startswith("SELECT"):
            with sqlite3.connect(":memory:") as db:
                db.row_factory = sqlite3.Row
                db.execute("CREATE TABLE predictions (patient_id TEXT, encounter_id TEXT)")
                db.executemany("INSERT INTO predictions VALUES (:patient_id, :encounter_id)",
                               self.datasets["predictions"])
                row = db.execute(statement).fetchone()
                return types.SimpleNamespace(first=lambda: row)
        if statement.startswith("CREATE"):
            assert statement == ("CREATE TABLE predictions USING DELTA AS SELECT * "
                                 "FROM careflow_new_intake_predictions")
            assert "predictions" not in self.datasets
            self.datasets["predictions"] = list(self.staged)
            return
        assert statement == ("MERGE INTO predictions AS t USING careflow_new_intake_predictions AS s "
                             "ON t.patient_id = s.patient_id AND t.encounter_id = s.encounter_id "
                             "WHEN NOT MATCHED THEN INSERT *")
        target = self.datasets["predictions"]
        existing = {(r["patient_id"], r["encounter_id"]) for r in target}
        inserted = [r for r in self.staged if (r["patient_id"], r["encounter_id"]) not in existing]
        target.extend(inserted)
        return types.SimpleNamespace(first=lambda: types.SimpleNamespace(
            asDict=lambda: {"num_inserted_rows": len(inserted), "num_affected_rows": len(inserted),
                            "num_deleted_rows": 0, "num_updated_rows": 0}))


class InsertValidationTests(unittest.TestCase):
    def contract(self, data):
        spark = FakeSpark(data)
        return function_from_notebook(VALIDATION_PATH, "verify_new_patient_inserts", {"spark": spark, "F": Functions})

    @staticmethod
    def datasets(n=100):
        old = [{"patient_id": f"P{i:06d}"} for i in range(1, 601)]
        new = [{"patient_id": f"Pjob123-{i:06d}"} for i in range(1, n + 1)]
        return {
            "bronze": old + new,
            "silver": old + new,
            "patient_360": old + new,
            "predictions": old + new,
        }

    @staticmethod
    def assets():
        return [("bronze_triage", "bronze"), ("silver_triage", "silver"),
                ("gold_patient_360", "patient_360"),
                ("gold_triage_predictions", "predictions")]

    def test_600_existing_plus_100_new_in_every_layer(self):
        data = self.datasets()
        func = self.contract(data)
        self.assertEqual(func("job123", 100, self.assets()), [])
        self.assertEqual(len(data["patient_360"]), 700)

    def test_silent_refresh_without_new_gold_rows_is_rejected(self):
        data = self.datasets()
        data["patient_360"] = data["patient_360"][:600]
        errors = self.contract(data)("job123", 100, self.assets())
        self.assertEqual(len(errors), 1)
        self.assertIn("gold_patient_360", errors[0])
        self.assertIn("got rows=0", errors[0])

    def test_duplicates_and_incomplete_predictions_are_rejected(self):
        data = self.datasets()
        data["predictions"] = data["predictions"][:-1]
        data["silver"].append({"patient_id": "Pjob123-000001"})
        errors = self.contract(data)("job123", 100, self.assets())
        self.assertEqual(len(errors), 2)
        self.assertTrue(any("silver_triage" in err and "rows=101" in err for err in errors))
        self.assertTrue(any("gold_triage_predictions" in err and "distinct=99" in err for err in errors))

    def test_missing_source_table_fails(self):
        data = self.datasets()
        del data["bronze"]
        errors = self.contract(data)("job123", 100, self.assets())
        self.assertEqual(len(errors), 1)
        self.assertIn("missing table", errors[0])


class PredictionMergeTests(unittest.TestCase):
    def setUp(self):
        scope = {"encounter_keys": ["patient_id", "encounter_id"]}
        for name in ("merge_prediction_rows", "intake_history_count", "insert_new_patient_predictions"):
            scope[name] = function_from_notebook(ML_PATH, name, scope)
        self.insert = scope["insert_new_patient_predictions"]

    @staticmethod
    def prediction(patient, encounter, acuity):
        return dict(patient_id=patient, encounter_id=encounter, predicted_triage_acuity=acuity)

    def test_merge_preserves_old_predictions_and_adds_new_only(self):
        old = self.prediction("P000001", "old", 2)
        spark = PredictionSpark([old.copy()])
        incoming = [self.prediction("P000001", "old", 5),
                    self.prediction("P000001", "new", 4),
                    self.prediction("Pjob123-000001", "new", 1)]
        self.assertEqual(self.insert(spark, "predictions", spark.source(incoming), 3), (2, 3))
        self.assertEqual(self.insert(spark, "predictions", spark.source(incoming), 3), (0, 3))
        self.assertEqual(spark.datasets["predictions"], [old, *incoming[1:]])

    def test_existing_duplicate_patient_encounter_pairs_are_rejected(self):
        spark = PredictionSpark([self.prediction("P1", "E1", 2), self.prediction("P1", "E1", 3)])
        with self.assertRaisesRegex(RuntimeError, r"duplicate \(patient_id, encounter_id\) pairs"):
            self.insert(spark, "predictions", spark.source([self.prediction("P2", "E1", 3)]), 1)
        self.assertIsNone(spark.staged)

    def test_returning_patient_history_rows_are_not_duplicates(self):
        spark = PredictionSpark([self.prediction("P1", "E1", 2), self.prediction("P1", "E2", 3)])
        new = self.prediction("P2", "E9", 1)
        self.assertEqual(self.insert(spark, "predictions", spark.source([new]), 1), (1, 3))
        self.assertEqual(spark.datasets["predictions"][-1], new)

    def test_bootstrap_and_intervening_insert_are_reconciled(self):
        spark = PredictionSpark(None)
        first, extra = self.prediction("P1", "E1", 2), self.prediction("P2", "E2", 3)
        committed, prior = self.insert(spark, "predictions", spark.source([first]), 1)
        self.assertEqual((committed, prior), (1, 1))
        spark.datasets["predictions"].append(extra)
        with self.assertRaisesRegex(RuntimeError, "Reconcile"):
            self.insert(spark, "predictions", spark.source([extra]), 1, prior)
        self.assertEqual(spark.datasets["predictions"], [first, extra])
        # A clean retry takes a fresh baseline and never reports someone else's inserts.
        self.assertEqual(self.insert(spark, "predictions", spark.source([extra]), 1), (0, 2))

    def test_invalid_history_or_schema_mismatch_rejected_before_staging(self):
        for patient, encounter in ((None, "e"), ("p", None), (" ", "e"), ("p", "")):
            spark = PredictionSpark([self.prediction(patient, encounter, 1)])
            with self.assertRaisesRegex(RuntimeError, "invalid patient"):
                self.insert(spark, "predictions", spark.source([self.prediction("p", "e", 1)]), 1)
            self.assertIsNone(spark.staged)
        spark = PredictionSpark([])
        source = spark.source([self.prediction("p", "e", 1)])
        source.columns.append("new_field")
        with self.assertRaisesRegex(RuntimeError, "schema"):
            self.insert(spark, "predictions", source, 1)
        self.assertIsNone(spark.staged)

    def test_postwrite_duplicates_fail_even_when_total_rows_agree(self):
        row = self.prediction("P1", "E1", 1)
        with self.assertRaisesRegex(RuntimeError, "duplicate"):
            spark = PredictionSpark(None)
            self.insert(spark, "predictions", spark.source([row, row]), 2)


class JobParameterTests(unittest.TestCase):
    def test_schedule_uses_unique_run_id_and_verified_insert_counts(self):
        job = yaml.safe_load((ROOT / "resources/03_jobs.yml").read_text(encoding="utf-8"))["resources"]["jobs"]["careflow360_job"]
        by = {task["task_key"]: task for task in job["tasks"]}
        gen = by["generate_sample_events"]["notebook_task"]["base_parameters"]
        validation = by["validate_project"]["notebook_task"]["base_parameters"]
        self.assertEqual(gen["run_id"], "{{job.run_id}}")
        self.assertEqual(gen["num_patients"], "random")
        self.assertEqual(gen["reset_events"], "false")
        self.assertEqual(validation["expected_run_id"], "{{tasks.generate_sample_events.values.run_id}}")
        self.assertEqual(validation["expected_new_patients"], "{{tasks.generate_sample_events.values.num_patients}}")
        self.assertIn('taskValues.set(key="run_id"', GENERATOR_PATH.read_text(encoding="utf-8"))
        self.assertIn('taskValues.set(key="num_patients"', GENERATOR_PATH.read_text(encoding="utf-8"))


class PredictionPairGrainTests(unittest.TestCase):
    def check(self, rows):
        spark = FakeSpark({"workspace.careflow360_gold.triage_predictions": rows})
        verify = function_from_notebook(
            VALIDATION_PATH, "verify_prediction_pair_grain",
            {"spark": spark, "F": Functions},
        )
        return verify("workspace.careflow360_gold.triage_predictions")

    def test_same_patient_multiple_encounters_is_valid_history(self):
        rows = [
            {"patient_id": "P1", "encounter_id": "E1", "predicted_triage_acuity": 3},
            # A returning patient keeps predictions for earlier encounters.
            {"patient_id": "P1", "encounter_id": "E2", "predicted_triage_acuity": 4},
            # encounter_id alone is not unique across patients: the composite
            # key is what must be unique.
            {"patient_id": "P2", "encounter_id": "E1", "predicted_triage_acuity": 2},
        ]
        self.assertEqual(self.check(rows), [])

    def test_duplicate_pair_is_reported(self):
        rows = [
            {"patient_id": "P1", "encounter_id": "E1", "predicted_triage_acuity": 3},
            {"patient_id": "P1", "encounter_id": "E1", "predicted_triage_acuity": 4},
        ]
        self.assertTrue(any("duplicate" in f for f in self.check(rows)))

    def test_null_keys_are_reported(self):
        rows = [
            {"patient_id": "P1", "encounter_id": "E1", "predicted_triage_acuity": 3},
            {"patient_id": None, "encounter_id": "E9", "predicted_triage_acuity": 3},
        ]
        self.assertTrue(any("null" in f for f in self.check(rows)))


    def test_blank_or_padded_pair_keys_cannot_pass(self):
        for patient, encounter in (("", "E1"), ("P1", "   "), (" P1", "E1"), ("P1", "E1 ")):
            with self.subTest(patient=patient, encounter=encounter):
                self.assertTrue(self.check([{"patient_id": patient, "encounter_id": encounter}]))


if __name__ == "__main__":
    unittest.main(verbosity=2)

"""Exercise both shipped prediction view definitions over generated SQL fixtures."""
import re
from pathlib import Path
import sqlite3
import unittest


ROOT = Path(__file__).resolve().parents[1]
SOURCES = (
    ROOT / "src/notebooks/03_create_views.py",
    ROOT / "src/notebooks/04_train_triage_model.py",
)
TABLES = {
    "{prediction_table}": "stored_predictions",
    "{source_table}": "stored_labels",
    "{current_patient_table}": "patients",
    "{CATALOG}.{GOLD_SCHEMA}.triage_predictions": "stored_predictions",
    "{CATALOG}.{GOLD_SCHEMA}.triage_training": "stored_labels",
    "{CATALOG}.{GOLD_SCHEMA}.patient_360": "patients",
    "{catalog}.{schema}.triage_model_quality": "quality",
}


def projection(source, view):
    code = source.read_text()
    pattern = rf"CREATE OR REPLACE VIEW .*?\.{view}(?: AS|\s+COMMENT '[^']+'\s+AS)\s+(.*?)\"\"\""
    query = re.search(pattern, code, re.DOTALL).group(1)
    for token, name in TABLES.items():
        query = query.replace(token, name)
    return query.replace("{{", "{").replace("}}", "}")


class PredictionProjectionEvidence(unittest.TestCase):
    def setUp(self):
        self.database = sqlite3.connect(":memory:")
        self.addCleanup(self.database.close)
        self.database.executescript("""
          CREATE TABLE stored_predictions(patient_id TEXT, encounter_id TEXT,
             predicted_triage_acuity INT, model_version TEXT, model_run_id TEXT);
          CREATE TABLE stored_labels(patient_id TEXT, encounter_id TEXT, triage_acuity INT);
          CREATE TABLE patients(patient_id TEXT, encounter_id TEXT, triage_acuity INT);
          INSERT INTO stored_predictions VALUES ('ok','1',4,'19','run'), ('b','1',4,'19','run'),
            ('b','1',4,'19','run'), ('c','1',4,'19','run'), ('d','1',8,'19','run'), (' e','1',4,'19','run');
          INSERT INTO stored_labels VALUES ('ok','1',4), ('b','1',4), ('c','1',4), ('c','1',4),
            ('d','1',4), (' e','1',4);
          INSERT INTO patients VALUES ('ok','1',4), ('b','1',4), ('c','1',4), ('c','2',4),
            ('d','1',4), (' e','1',4);
        """)
        self.database.create_function("regexp", 2, lambda pattern, value: value is not None and bool(re.fullmatch(pattern, value)))

    def test_identical_prediction_or_label_duplicates_and_noncanonical_pairs_are_excluded(self):
        for file in SOURCES:
            with self.subTest(file=file.name):
                self.assertEqual(self.database.execute(projection(file, "triage_model_quality")).fetchall(),
                                 [("ok",4,4,1,"1")])

    def test_current_view_requires_single_patient_and_prediction_with_valid_keys_and_classes(self):
        for file in SOURCES:
            with self.subTest(file=file.name):
                self.assertEqual(self.database.execute(projection(file, "triage_predictions_current")).fetchall(),
                                 [("ok","1",4,4,1)])

    def test_version_agreement_never_groups_unverified_lineage_as_measured(self):
        self.database.executescript("""
          DELETE FROM stored_predictions;
          INSERT INTO stored_predictions VALUES ('ok','1',4,'19','run'),
            ('b','1',4,'Champion','run'), ('d','1',4,'19',' padded '), ('c','1',4,NULL,NULL);
          CREATE TABLE quality AS SELECT patient_id, encounter_id, 1 AS correct FROM stored_predictions;
        """)
        sql = projection(SOURCES[1], "triage_version_agreement")
        sql = sql.replace(" AS STRING)", " AS TEXT)").replace(" RLIKE ", " REGEXP ")
        rows = self.database.execute(sql.replace("count(DISTINCT struct(model_version, model_run_id))",
              "count(DISTINCT coalesce(model_version,'') || ':' || coalesce(model_run_id,''))")).fetchall()
        self.assertEqual(sum(count for _,count,pct,_ in rows if pct is not None), 1)
        self.assertEqual(sum(row[1] for row in rows), 4)

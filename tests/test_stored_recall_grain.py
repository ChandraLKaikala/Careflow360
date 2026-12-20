import pathlib
import sqlite3
import unittest

class StoredRecallGrain(unittest.TestCase):
    def test_duplicate_and_missing_rows_do_not_inflate_recall(self):
        root = pathlib.Path(__file__).resolve().parents[1]
        sql = (root / "sql/evaluate_triage_class_recall.sql").read_text(encoding="utf-8").replace("workspace.careflow360_gold.", "")
        with sqlite3.connect(":memory:") as db:
            db.executescript("""
              CREATE TABLE triage_predictions(patient_id TEXT, encounter_id TEXT, model_version TEXT, model_run_id TEXT, predicted_triage_acuity INT);
              CREATE TABLE triage_training(patient_id TEXT, encounter_id TEXT, triage_acuity INT);
              INSERT INTO triage_predictions VALUES ('a','1','19','run',4), ('b','2','19','run',4),
                ('b','2','19','run',4), ('c','3','19','run',4), ('d','4','19','run',4),
                ('  ','5','19','run',4), ('e','','19','run',4);
              INSERT INTO triage_training VALUES ('a','1',4), ('b','2',4), ('d','4',4), ('d','4',5), ('  ','5',4), ('e','',4);
            """)
            rows = db.execute(sql).fetchall()
        self.assertEqual(rows, [('19','run',None,'EXCLUDED_INVALID_OR_UNMATCHED',6,None,None),
                                ('19','run',4,'EVALUABLE',1,1,1.0)])

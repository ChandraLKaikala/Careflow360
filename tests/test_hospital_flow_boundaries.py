import re
import sqlite3
import unittest
from datetime import datetime
from pathlib import Path


QUERY = Path(__file__).resolve().parents[1] / "sql/inspect_synthetic_hospital_flow.sql"


class PercentileFixture:
    def __init__(self):
        self.values = []
        self.quantile = None

    def step(self, value, quantile):
        self.quantile = quantile
        if value is not None:
            self.values.append(value)

    def finalize(self):
        if self.values:
            return sorted(self.values)[int(self.quantile * (len(self.values) - 1))]
        return None


class HospitalFlowBoundaries(unittest.TestCase):
    def test_original_admission_and_exact_encounter_boundaries(self):
        with sqlite3.connect(":memory:") as db:
            db.create_aggregate("approx_percentile", 2, PercentileFixture)
            db.create_function("minutes", 2, lambda a, b: (
                (datetime.fromisoformat(b) - datetime.fromisoformat(a)).total_seconds() // 60 if b else None))
            db.executescript("""
                CREATE TABLE encounter_journeys (
                  patient_id text, encounter_id text, admitted_at text, discharged_at text,
                  completed_stay_hours real, journey text);
                CREATE TABLE adt (patient_id text, encounter_id text, event_type text, event_ts text, department text);
                CREATE TABLE triage (patient_id text, encounter_id text, event_ts text);

                INSERT INTO encounter_journeys VALUES
                  ('p','ok','2026-12-09 10:00','2026-12-09 12:00',2.0,'[later ICU transfer only]'),
                  ('p','post','2026-12-09 08:00','2026-12-09 09:00',1.0,'[later Surgery transfer only]'),
                  ('p','open','2026-12-09 13:00',NULL,NULL,'[present]'),
                  ('x','invalid','2026-12-09 10:00','2026-12-09 08:00',NULL,'[present]'),
                  ('z','future','2026-12-11 11:00',NULL,NULL,'[future admission]'),
                  ('w','bad-discharge','2026-12-09 10:00','2026-12-11 08:00',46.0,'[future discharge]'),
                  ('g','blank-department','2026-12-09 10:00',NULL,NULL,'[missing department]'),
                  ('d','duplicate','2026-12-09 10:00',NULL,NULL,'[one]'),
                  ('d','duplicate','2026-12-09 11:00',NULL,NULL,'[two]');
                INSERT INTO adt VALUES
                  ('p','ok','A01_ADMIT','2026-12-09 10:00','ED'),
                  ('p','ok','A02_TRANSFER','2026-12-09 11:00','ICU'),
                  ('p','post','A01_ADMIT','2026-12-09 08:00','ED'),
                  ('p','open','A01_ADMIT','2026-12-09 13:00','ED'),
                  ('x','invalid','A01_ADMIT','2026-12-09 10:00','ED'),
                  ('x','invalid','A01_ADMIT','2026-12-09 10:00','ICU'),
                  ('w','bad-discharge','A01_ADMIT','2026-12-09 10:00','ED'),
                  ('g','blank-department','A01_ADMIT','2026-12-09 10:00','  ');
                INSERT INTO triage VALUES
                  ('p','ok','2026-12-09 09:45'),('p','ok','2026-12-09 10:12'),
                  ('p','post','2026-12-09 10:00'),('p','open','2026-12-11 08:00'),
                  ('x','invalid','2026-12-09 10:00');
            """)
            query = re.sub(r"workspace\.careflow360_(?:gold|silver)\.", "", QUERY.read_text(encoding="utf-8"))
            query = query.replace("current_timestamp() - INTERVAL 14 DAYS", "'2026-11-26 14:00'")
            query = query.replace("current_timestamp()", "'2026-12-10 14:00'")
            query = query.replace("timestampdiff(MINUTE, ", "minutes(")
            result = db.execute(query).fetchall()
        self.assertEqual(result, [
            (None, 2, 0, None, None, 0, None, 1, 1),
            ("ED", 4, 2, 1.0, 1.0, 1, 12.0, 1, 1),
        ])

    def test_admission_grain_and_duration_consistency_are_required(self):
        query = re.sub(r"workspace\.careflow360_(?:gold|silver)\.", "", QUERY.read_text())
        query = query.replace("current_timestamp() - INTERVAL 14 DAYS", "'2026-11-26 14:00'")
        query = query.replace("current_timestamp()", "'2026-12-10 14:00'")
        query = query.replace("timestampdiff(MINUTE, ", "minutes(")
        with sqlite3.connect(":memory:") as db:
            db.create_aggregate("approx_percentile", 2, PercentileFixture)
            db.create_function("minutes", 2, lambda a, b:
                               int((datetime.fromisoformat(b)-datetime.fromisoformat(a)).total_seconds()/60) if b else None)
            db.executescript("""
              CREATE TABLE encounter_journeys(patient_id,encounter_id,admitted_at,discharged_at,completed_stay_hours);
              CREATE TABLE adt(patient_id,encounter_id,event_type,event_ts,department);
              CREATE TABLE triage(patient_id,encounter_id,event_ts);
              INSERT INTO encounter_journeys VALUES
                  ('p','valid','2026-12-09 10:00','2026-12-09 12:00',2.0),
                  ('p','wrong-lo-s','2026-12-09 10:00','2026-12-09 12:00',9.0),
                  ('p','rounded','2026-12-09 10:00','2026-12-09 10:01',0.016667),
                  ('p','dup-admit','2026-12-09 10:00','2026-12-09 12:00',2.0),
                  (' p','padded','2026-12-09 10:00','2026-12-09 12:00',2.0);
              INSERT INTO adt VALUES
                  ('p','valid','A01_ADMIT','2026-12-09 10:00','ED'),
                  ('p','wrong-lo-s','A01_ADMIT','2026-12-09 10:00','ED'),
                  ('p','rounded','A01_ADMIT','2026-12-09 10:00','ED'),
                  ('p','dup-admit','A01_ADMIT','2026-12-09 10:00','ED'),
                  ('p','dup-admit','A01_ADMIT','2026-12-09 10:00','ED'),
                  (' p','padded','A01_ADMIT','2026-12-09 10:00','ED');
            """)
            result = db.execute(query).fetchall()
        self.assertEqual(result, [(None,1,1,2.0,2.0,0,None,0,0),("ED",3,2,0.016667,0.016667,0,None,0,1)])

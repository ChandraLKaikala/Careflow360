"""Exercise actual backtest eligibility and bed-conflict SQL on isolated fixtures."""
import sqlite3
from pathlib import Path
import unittest

REPORT = (Path(__file__).resolve().parents[1] / "sql/evaluate_occupancy_forecast.sql").read_text()
CAPACITIES = dict(Emergency=80, Observation=60, Medical=60, Surgical=60, ICU=40, Telemetry=40)


def body(name, following):
    return REPORT.split(name + " AS (", 1)[1].split("), " + following, 1)[0]


class EligibleCensus(unittest.TestCase):
    def test_census_excludes_blank_operational_identities_before_ranking(self):
        # Use integer minutes for Spark interval arithmetic. Each malformed
        # event is later than the valid one and would otherwise win a rank.
        triage = body("triage_ranked", "adt").replace("workspace.careflow360_silver.triage", "events")
        adt = body("adt", "identified").replace("workspace.careflow360.bronze_adt", "events")
        adt = adt.replace("cast(date_sub(w.first_day,9) AS TIMESTAMP)", "0")
        adt = adt.replace("cast(w.end_day AS TIMESTAMP)", "100")
        with sqlite3.connect(":memory:") as db:
            db.executescript("""
                CREATE TABLE settings(first_day,end_day);
                INSERT INTO settings VALUES (1, 100);
                CREATE TABLE complete_days(snapshot_day, as_of);
                INSERT INTO complete_days VALUES (1,100);
                CREATE TABLE events(patient_id,encounter_id,event_id,event_ts,_ingest_ts,event_type);
                INSERT INTO events VALUES ('P','E','valid',10,10,'A01_ADMIT');
            """)
            for key in range(3):
                for value in (None, "", "  "):
                    keys = ["P", "E", "later"]
                    keys[key] = value
                    db.execute("DELETE FROM events WHERE event_ts = 20")
                    db.execute("INSERT INTO events VALUES (?,?,?,20,20,'A01_ADMIT')", keys)
                    for query in (triage, adt):
                        with self.subTest(key=key, value=value, source=query[:35]):
                            rows = db.execute(query.replace("INTERVAL 5 MINUTES", "5")).fetchall()
                            self.assertEqual(len(rows), 1)

    def test_complete_immutable_observation(self):
        query = body("complete_days", "triage_ranked").replace("count_if(", "sum(")
        with sqlite3.connect(":memory:") as db:
            db.create_function("fixture_now", 0, lambda: "2026-12-08 13:00:00")
            query = query.replace("current_timestamp()", "fixture_now()")
            db.execute("CREATE TABLE captured(snapshot_day, observed_at, department, occupied_beds, capacity, beds)")
            for i, (department, capacity) in enumerate(CAPACITIES.items()):
                db.execute("INSERT INTO captured VALUES ('2026-12-08','2026-12-08 12:00:00',?,0,?,?)",
                           (department, capacity, capacity))
                self.assertEqual(len(db.execute(query).fetchall()), int(i == 5))
            db.execute("UPDATE captured SET observed_at='2026-12-08 12:00:01' WHERE department='ICU'")
            self.assertEqual(db.execute(query).fetchall(), [])
            db.execute("UPDATE captured SET observed_at='2026-12-08 12:00:00', occupied_beds=99 WHERE department='ICU'")
            self.assertEqual(db.execute(query).fetchall(), [])

    def test_conflicting_shared_bed_and_unreconciled_census_exclude_day(self):
        query = body("bad_days", "census")
        with sqlite3.connect(":memory:") as db:
            db.executescript("""
                CREATE TABLE assigned(snapshot_day,department,bed_id,assignments);
                CREATE TABLE capacities(department,beds);
                CREATE TABLE captured(snapshot_day,department,occupied_beds);
                CREATE TABLE occupied AS SELECT snapshot_day,department,count(*) AS beds FROM assigned GROUP BY 1,2;
                INSERT INTO capacities VALUES ('ICU',40),('Medical',60);
                INSERT INTO assigned VALUES ('a','ICU','I01',2),('b','ICU','I01',1),('b','Medical','I01',1),
                ('c', 'Unknown','X',1),('ok','ICU','I01',1);
                INSERT INTO captured VALUES ('mismatch','ICU',1),('zero','ICU',0),('ok','ICU',1);
                INSERT INTO occupied VALUES ('ok','ICU',1);
            """)
            self.assertEqual({r[0] for r in db.execute(query)}, {"a", "b", "c", "mismatch"})


class GeneratedLengthOfStay(unittest.TestCase):
    def test_discharged_and_censored_encounters_have_distinct_contracts(self):
        from datetime import datetime
        from test_end_to_end_contracts import FakeDbutils, FakeFs, FakeSpark, GENERATOR, event_rows, execute_code

        storage = FakeFs()
        execute_code(GENERATOR, FakeSpark(), FakeDbutils({"run_id": "occupancy-los-170",
                     "num_patients": "500", "num_batches": "5"}, storage))
        events = event_rows(storage, "adt")
        admissions = {r["encounter_id"]: datetime.fromisoformat(r["event_ts"])
                      for r in events if r["event_type"] == "A01_ADMIT"}
        discharges = {r["encounter_id"]: datetime.fromisoformat(r["event_ts"])
                      for r in events if r["event_type"] == "A03_DISCHARGE"}
        self.assertEqual(len(admissions), 500)
        self.assertTrue(0 < len(discharges) < len(admissions))
        completed = [(when-admissions[encounter]).total_seconds()/60 for encounter, when in discharges.items()]
        self.assertTrue(all(220 <= minutes <= 470 for minutes in completed))

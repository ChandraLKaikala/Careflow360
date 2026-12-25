"""Delta maintenance contracts for CareFlow360 (offline, no Spark).

Covers sql/maintenance.sql, src/notebooks/10_maintenance.py, the 7th job
task in resources/03_jobs.yml, and the guarded in-place upgrade in
src/notebooks/08_upgrade_existing_daily_job.py. A Databricks workspace run
is still required to prove OPTIMIZE/VACUUM against the live tables.
"""
import ast
import copy
import pathlib
import posixpath
import re
import unittest
from unittest.mock import patch
import sys
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import yaml

ROOT = pathlib.Path(__file__).resolve().parents[1]
SQL = ROOT / "sql/maintenance.sql"
NOTEBOOK = ROOT / "src/notebooks/10_maintenance.py"
JOB_YML = ROOT / "resources/03_jobs.yml"
UPGRADER = ROOT / "src/notebooks/08_upgrade_existing_daily_job.py"
PIPELINE_ID = "dde7c33b-8715-4666-8f6b-ad2af0848966"

# The 13 owned Delta-backed tables: 9 SDP streaming tables in the pipeline
# working schema plus 4 physical Delta tables in the gold presentation
# schema. Materialized views and presentation views are excluded by design.
EXPECTED_TABLES = {
    "workspace.careflow360.bronze_triage",
    "workspace.careflow360.bronze_vitals",
    "workspace.careflow360.bronze_adt",
    "workspace.careflow360.bronze_chief_complaints",
    "workspace.careflow360.silver_triage",
    "workspace.careflow360.silver_vitals",
    "workspace.careflow360.silver_adt",
    "workspace.careflow360.silver_chief_complaints",
    "workspace.careflow360.silver_patient_location_history",
    "workspace.careflow360_gold.triage_predictions",
    "workspace.careflow360_gold.triage_vital_prediction_history",
    "workspace.careflow360_gold.policy_chunks",
    "workspace.careflow360_gold.chief_complaint_categories",
}

EXCLUDED_MATERIALIZED_VIEWS = {
    "gold_patient_360",
    "gold_hospital_command_center",
    "gold_department_hourly",
    "gold_live_alerts",
    "gold_triage_training",
    "silver_triage_quarantine",
}


def statement_lines(text, keyword):
    return [line.strip() for line in text.splitlines()
            if line.strip().startswith(keyword)]


def load_make_plan():
    tree = ast.parse(UPGRADER.read_text(encoding="utf-8"))
    target = next(n for n in tree.body
                  if isinstance(n, ast.FunctionDef) and n.name == "make_plan")
    global_vars = {
        "copy": copy, "posixpath": posixpath, "re": re, "PIPELINE_ID": PIPELINE_ID,
        "JOB_NAME": "CareFlow360 Daily Incremental Pipeline",
        "CRON": "0 0 2 * * ?",
        "SCHEMA": "careflow360",
        "GOLD": "careflow360_gold",
    }
    exec(compile(ast.Module(body=[target], type_ignores=[]),
                 str(UPGRADER), "exec"), global_vars)
    return global_vars["make_plan"]


class MaintenanceSqlTests(unittest.TestCase):
    def test_maintenance_sql_inspects_13_tables_without_mutations(self):
        text = SQL.read_text(encoding="utf-8")
        declared = statement_lines(text, "DESCRIBE DETAIL")
        self.assertEqual(len(declared), 13, declared)
        self.assertEqual({line.split()[2].rstrip(";") for line in declared}, EXPECTED_TABLES)
        self.assertFalse(statement_lines(text, "OPTIMIZE"))
        self.assertFalse(statement_lines(text, "VACUUM"))

    def test_maintenance_sql_documents_excluded_views(self):
        text = SQL.read_text(encoding="utf-8")
        self.assertIn("Materialized views", text)
        self.assertIn("Presentation views", text)
        for view in EXCLUDED_MATERIALIZED_VIEWS:
            self.assertNotIn(view, set(
                line.split()[1].rstrip(";")
                for line in statement_lines(text, "DESCRIBE DETAIL")))


class MaintenanceNotebookTests(unittest.TestCase):
    def test_notebook_tables_match_sql_and_use_retain_168_hours(self):
        text = NOTEBOOK.read_text(encoding="utf-8")
        self.assertTrue(text.startswith("# Databricks notebook source"))
        self.assertNotIn("RETAIN 7 DAYS", text)
        self.assertNotIn("7 DAYS", text)
        self.assertIn("VACUUM {table_fqn} RETAIN 168 HOURS", text)
        # TABLES list entries are f"{PIPELINE}.<name>" / f"{GOLD}.<name>".
        gold = {f"careflow360_gold.{n}" for n in
                re.findall(r'f"\{GOLD\}\.([a-z_]+)"', text)}
        pipeline = {f"workspace.careflow360.{n}" for n in
                    re.findall(r'f"\{PIPELINE\}\.([a-z_]+)"', text)}
        tables = pipeline | {f"workspace.{g}" for g in gold}
        self.assertEqual(tables, EXPECTED_TABLES)
        for view in EXCLUDED_MATERIALIZED_VIEWS:
            self.assertNotIn(view, text.split("TABLES = [")[1].split("]")[0])
        self.assertIn("MAINTAINED", text)
        self.assertIn("Maintenance incomplete: missing table", text)
        self.assertIn("spark.conf.set(\"spark.sql.session.timeZone\", \"UTC\")", text)

    def test_notebook_python_parses(self):
        # Strip Databricks magic/comment lines, then AST-parse the code.
        code = "\n".join(
            line for line in NOTEBOOK.read_text(encoding="utf-8").splitlines()
            if not line.lstrip().startswith("# MAGIC"))
        ast.parse(code, filename=str(NOTEBOOK))


class MaintenanceExecutionTests(unittest.TestCase):
    def run_maintenance(self, progress, files, event_log_failure=False, pending=0, consumers=True, pending_after=None, names=None, detail_rows=None):
        statements = []

        def sql(statement, args=None):
            statements.append(statement)
            if "event_log(" in statement:
                if event_log_failure:
                    raise PermissionError("event log unavailable")
                return SimpleNamespace(first=progress if callable(progress) else lambda: progress)
            if statement.startswith("DESCRIBE DETAIL"):
                index = sum(stmt.startswith("DESCRIBE DETAIL") for stmt in statements) - 1
                row = detail_rows[index] if detail_rows else {"format": "delta", "numFiles": files,
                                                              "id": "00000000-0000-0000-0000-000000000001"}
                return SimpleNamespace(first=lambda: row)
            if "cloud_files_state(" in statement:
                observed = pending_after if pending_after is not None and sum("cloud_files_state(" in stmt for stmt in statements) > 4 else pending
                return SimpleNamespace(first=lambda: {"files": 12, "pending": observed() if callable(observed) else observed})
            return SimpleNamespace(collect=lambda: [])

        definitions = {"delta_detail", "checkpoint_health", "permits_vacuum", "input_backlog", "maintain_tables"}
        tree = ast.parse(NOTEBOOK.read_text(encoding="utf-8"))
        tree.body = [node for node in tree.body
                     if isinstance(node, ast.FunctionDef) and node.name in definitions]
        scope = {
            "spark": SimpleNamespace(sql=sql, catalog=SimpleNamespace(tableExists=lambda _: True)),
            "PIPELINE": "workspace.careflow360",
            "TABLES": names or ["workspace.careflow360.bronze_adt"],
            "catalog": "workspace", "pipeline_schema": "careflow360", "landing_volume": "landing",
            "consumer_retention_verified": consumers,
            "print": lambda *_: None,
        }
        exec(compile(tree, str(NOTEBOOK), "exec"), scope)
        with patch.dict(sys.modules, {"careflow_support.landing": SimpleNamespace(
                managed_root=lambda *_: "bucket/volume")}):
            scope["maintain_tables"]()
        return statements

    def test_preflight_physical_identity_and_skip_unapproved_checkpoint_queries(self):
        row = {"format": "delta", "numFiles": 32, "id": "00000000-0000-0000-0000-000000000001"}
        names = ["workspace.careflow360.bronze_adt", "workspace.careflow360.silver_adt"]
        with self.assertRaisesRegex(RuntimeError, "same physical"):
            self.run_maintenance(None, 32, names=names, detail_rows=[row, row])
        with self.assertRaisesRegex(RuntimeError, "physical Delta ID"):
            self.run_maintenance(None, 32, names=names, detail_rows=[row, {**row, "id": ""}])
        with self.assertRaisesRegex(RuntimeError, "changed before maintenance"):
            self.run_maintenance(None, 32, consumers=False, detail_rows=[
                row, {**row, "id": "00000000-0000-0000-0000-000000000002"}])
        statements = self.run_maintenance(None, 32, consumers=False, detail_rows=[row, {**row, "numFiles": 31}])
        self.assertFalse(any("event_log(" in stmt or "cloud_files_state(" in stmt or
                             stmt.startswith(("OPTIMIZE", "VACUUM")) for stmt in statements))

    def test_vacuum_cannot_ignore_invalid_checkpoint_metadata(self):
        now = datetime(2026, 12, 18, 2, tzinfo=timezone.utc)
        baseline = {"state":"COMPLETED","update_id":"refresh-A","prior_update_id":"refresh-Z",
                    "observed_at":now,"latest_success":now-timedelta(hours=2),
                    "prior_success":now-timedelta(hours=4),"latest_age_hours":2,
                    "prior_age_hours":4,"completed_flows":1,"latest_error":None}
        for override in ({"latest_age_hours":1}, {"prior_age_hours":7}):
            with self.subTest(override=override):
                statements = self.run_maintenance({**baseline, **override}, 32)
                self.assertFalse(any(item.startswith("VACUUM") for item in statements))

    def test_noncanonical_physical_delta_identity_stops_before_writes(self):
        metadata = {"format":"delta","numFiles":32,"id":"00000000000000000000000000000001"}
        with self.assertRaisesRegex(RuntimeError, "physical Delta ID"):
            self.run_maintenance(None, 32, consumers=False, detail_rows=[metadata, metadata])

    def test_only_executor_telemetry_can_follow_completion_without_masking_it(self):
        # Exercise the actual flow-ranking CTEs with offline equivalents for
        # Spark's JSON accessor, RLIKE operator, struct fields and clock.
        import sqlite3
        query = next(q for q in self.run_maintenance(None, 32) if "event_log(" in q)
        flows = query.split("), flow_updates AS (", 1)[1].split("), flows AS (", 1)[0]
        flows = (flows.replace("event_log(TABLE(workspace.careflow360.bronze_adt))", "events AS origin")
                 .replace("current_timestamp() - INTERVAL 36 HOURS", "0")
                 .replace("current_timestamp()", "100")
                 .replace("get_json_object", "json_extract")
                 .replace(" RLIKE ", " REGEXP "))
        sql = f"WITH flow_updates AS ({flows}) SELECT count(*) FROM completed_flow_heads"
        db = sqlite3.connect(":memory:")
        self.addCleanup(db.close)
        db.create_function("regexp", 2, lambda pattern, s: int(bool(s and re.search(pattern, s))))
        db.execute("CREATE TABLE events(update_id,flow_name,timestamp,event_type,level,details)")
        insert = "INSERT INTO events VALUES ('u','workspace.careflow360.bronze_adt',?,'flow_progress',?,?)"
        completed = '{"flow_progress":{"status":"COMPLETED"}}'
        times = '{"flow_progress":{"metrics":{"executor_time_ms":118362,"executor_cpu_time_ms":5919}}}'
        db.execute(insert, (40, "INFO", completed))
        for level, payload, expected in [
            ("METRICS", times, 1), ("INFO", times, 0), ("ERROR", times, 0),
            ("METRICS", times.replace("5919", "-1"), 0),
            ("METRICS", times.replace('"metrics"', '"status":null,"metrics"'), 0),
            ("METRICS", times.replace('"metrics"', '"status":"FAILED","metrics"'), 0),
            ("METRICS", None, 0), ("INFO", '{"flow_progress":{"status":"RUNNING"}}', 0),
        ]:
            with self.subTest(level=level, payload=payload):
                db.execute("DELETE FROM events WHERE timestamp > 40")
                db.execute(insert, (60, level, payload))
                self.assertEqual(db.execute(sql).fetchone()[0], expected)
        db.execute("DELETE FROM events")
        db.execute(insert, (60, "METRICS", times))
        self.assertEqual(db.execute(sql).fetchone()[0], 0)
        db.executemany(insert, [(40, "INFO", completed)] * 2)
        self.assertEqual(db.execute(sql).fetchone()[0], 0)

    def test_ambiguous_or_future_flow_evidence_is_not_counted(self):
        statements = self.run_maintenance(None, 32)
        query = next(stmt for stmt in statements if "event_log(" in stmt)
        self.assertIn("HAVING count(*) = 1 AND max(tied) = 1", query)
        self.assertIn("prior.tied = 1", query)
        self.assertIn("completed_flow_heads", query)
        self.assertIn("HAVING count(*) = 1 AND max(status) = 'COMPLETED'", query)
        self.assertIn("AND timestamp <= current_timestamp()", query)
        backlog = next(stmt for stmt in statements if "cloud_files_state(" in stmt)
        self.assertIn("ingestion_state IS NULL OR ingestion_state <> 'INGESTED'", backlog)

    def test_invalid_progress_cannot_uncover_an_older_vacuum_approval(self):
        # Exercise the full notebook query with integer hours and SQLite
        # equivalents for JSON, clocks, event_log and struct access.
        import sqlite3
        query = next(q for q in self.run_maintenance(None, 1) if "event_log(" in q)
        query = (query.replace("event_log(TABLE(workspace.careflow360.bronze_adt))", "events AS origin")
                 .replace("current_timestamp() - INTERVAL 14 DAYS", "-236")
                 .replace("current_timestamp() - INTERVAL 36 HOURS", "64")
                 .replace("current_timestamp()", "100")
                 .replace("timestampdiff(HOUR, ", "timestampdiff('HOUR', ")
                 .replace("get_json_object", "json_extract")
                 .replace(" RLIKE ", " REGEXP "))
        db = sqlite3.connect(":memory:")
        self.addCleanup(db.close)
        db.row_factory = sqlite3.Row
        db.create_function("regexp", 2, lambda pattern, s: int(bool(s and re.search(pattern, s))))
        db.create_function("timestampdiff", 3, lambda unit, a, b: None if a is None else b - a)
        db.execute("CREATE TABLE events(update_id,flow_name,timestamp,event_type,level,details)")
        completed = '{"update_progress":{"state":"COMPLETED"}}'
        flow = "workspace.careflow360.bronze_adt"
        db.executemany("INSERT INTO events VALUES (?,?,?,?,'INFO',?)", [
            ("a", None, 75, "update_progress", completed),
            ("b", None, 95, "update_progress", completed),
            ("b", flow, 90, "flow_progress", '{"flow_progress":{"status":"COMPLETED"}}'),
        ])

        def vacuum_allowed():
            row = db.execute(query).fetchone()
            if not row:
                return False
            progress = dict(row)
            for field in ("observed_at", "latest_success", "prior_success"):
                if progress[field] is not None:
                    progress[field] = datetime(2026, 1, 1, tzinfo=timezone.utc) + timedelta(hours=progress[field])
            return any(q.startswith("VACUUM") for q in self.run_maintenance(progress, 1))

        self.assertTrue(vacuum_allowed())
        # A flow head newer than the completion receipt invalidates the cut,
        # even before update_progress arrives for an independent update.
        for owner in ("b", "new", None):
            for state in ("RUNNING", "COMPLETED", "FAILED"):
                with self.subTest(newer_flow=state, owner=owner):
                    db.execute("INSERT INTO events VALUES (?,?,96,'flow_progress','INFO',?)",
                               (owner, flow, '{"flow_progress":{"status":"' + state + '"}}'))
                    self.assertFalse(vacuum_allowed())
                db.execute("DELETE FROM events WHERE timestamp = 96")
        for state in ("RUNNING", "INITIALIZING", "WAITING_FOR_RESOURCES", "CANCELLING"):
            with self.subTest(overlapping_update=state):
                db.execute("INSERT INTO events VALUES ('overlap',NULL,85,'update_progress','INFO',?)",
                           ('{"update_progress":{"state":"' + state + '"}}',))
                self.assertFalse(vacuum_allowed())
                db.execute("INSERT INTO events VALUES ('overlap',NULL,86,'update_progress','INFO',?)",
                           ('{"update_progress":{"state":"CANCELED"}}',))
                self.assertTrue(vacuum_allowed())
            db.execute("DELETE FROM events WHERE update_id = 'overlap'")
        for state in ("FAILED", "RUNNING", "COMPLETED"):
            with self.subTest(future_flow=state):
                db.execute("DELETE FROM events WHERE timestamp = 101")
                db.execute("INSERT INTO events VALUES ('b',?,101,'flow_progress','INFO',?)",
                           (flow, '{"flow_progress":{"status":"' + state + '"}}'))
                self.assertFalse(vacuum_allowed())
        db.execute("DELETE FROM events WHERE timestamp = 101")
        db.execute("""INSERT INTO events VALUES (NULL,NULL,97,'update_progress','INFO',
                      '{"update_progress":{"state":"RUNNING"}}')""")
        with self.subTest(missing_latest_id=True):
            self.assertFalse(vacuum_allowed())
        db.execute("DELETE FROM events WHERE timestamp = 97")
        for identity in ("a", None, "foreign"):
            with self.subTest(unrelated_flow_id=identity):
                db.execute("UPDATE events SET update_id = ? WHERE timestamp = 90", (identity,))
                self.assertFalse(vacuum_allowed())
        db.execute("UPDATE events SET update_id = 'b' WHERE timestamp = 90")
        # A preceding valid completion must not mask a newer invalid prior.
        for older in (False, True):
            if older:
                db.execute("INSERT INTO events VALUES ('older',NULL,70,'update_progress','INFO',?)", (completed,))
            for identity in ("  ", "", None, "\t", "\n ", "\u00a0", " a "):
                with self.subTest(prior_id=identity, older=older):
                    db.execute("UPDATE events SET update_id = ? WHERE timestamp = 75", (identity,))
                    self.assertFalse(vacuum_allowed())
            db.execute("UPDATE events SET update_id = 'a' WHERE timestamp = 75")
            self.assertTrue(vacuum_allowed())
        for tied_id in ("a", "other"):
            with self.subTest(ambiguous_prior=tied_id):
                db.execute("INSERT INTO events VALUES (?,NULL,75,'update_progress','INFO',?)", (tied_id, completed))
                self.assertFalse(vacuum_allowed())
                db.execute("DELETE FROM events WHERE rowid = last_insert_rowid()")
        self.assertTrue(vacuum_allowed())

    def test_vacuum_requires_prior_success_inside_the_current_retention_window(self):
        checked = datetime(2026, 12, 18, 2, tzinfo=timezone.utc)
        def observation(age):
            return {"state": "COMPLETED", "update_id": "refresh-A", "latest_age_hours": 20,
                    "observed_at": checked, "latest_success": checked - timedelta(hours=20),
                    "prior_success": checked - age, "prior_update_id": "refresh-Z",
                    "prior_age_hours": int(age.total_seconds() // 3600),
                    "completed_flows": 1, "latest_error": None}

        within = observation(timedelta(hours=168) - timedelta(seconds=1))
        at_limit = observation(timedelta(hours=168))
        for progress, allowed in [
            (within, True), (at_limit, False), (observation(timedelta(hours=180)), False),
            ({**within, "prior_age_hours": None}, False),
            ({**within, "prior_age_hours": 19}, False),
            ({**within, "prior_age_hours": 167.0}, False),
            ({**within, "observed_at": checked + timedelta(seconds=2)}, False),
            ({**within, "observed_at": None}, False),
            ({**within, "latest_success": checked + timedelta(seconds=1)}, False),
            ({**within, "completed_flows": True}, False),
        ]:
            with self.subTest(progress=progress):
                statements = self.run_maintenance(progress, 32)
                self.assertTrue(any(stmt.startswith("OPTIMIZE") for stmt in statements))
                self.assertEqual(any(stmt.startswith("VACUUM") for stmt in statements), allowed)

        # Approval at preflight must expire even when the two updates stay unchanged.
        later = {**within, "prior_age_hours": 168}
        reads = iter((within, later))
        statements = self.run_maintenance(lambda: next(reads), 32)
        self.assertEqual(sum("event_log(" in stmt for stmt in statements), 2)
        self.assertFalse(any(stmt.startswith("VACUUM") for stmt in statements))

    def test_pipeline_change_during_final_inventory_blocks_remaining_cleanup(self):
        now = datetime.now(timezone.utc)
        healthy = {"state": "COMPLETED", "update_id": "refresh-A", "latest_age_hours": 2,
                   "observed_at": now, "latest_success": now - timedelta(hours=2), "prior_age_hours": 26,
                   "prior_success": now - timedelta(hours=26), "prior_update_id": "refresh-Z", "completed_flows": 2, "latest_error": None}
        names = ["workspace.careflow360.bronze_adt", "workspace.careflow360.silver_adt"]
        details = [{"format": "delta", "numFiles": 1, "id": f"00000000-0000-0000-0000-{i:012}"}
                   for i in (1, 2)]
        for change in ({"state": "RUNNING"}, {"update_id": "refresh-B"},
                       {"update_id": None}, {"update_id": " "}, {"prior_age_hours": 168},
                       {"prior_update_id": "changed"}, {"prior_update_id": "refresh-A"},
                       {"observed_at": now, "latest_success": now - timedelta(hours=2, seconds=1)},
                       {"prior_success": now - timedelta(hours=26, seconds=1)}):
            with self.subTest(change=change):
                current = healthy.copy()
                reads = []
                def progress():
                    reads.append(current.copy())
                    return reads[-1]

                def during_inventory():
                    current.update(change)
                    return 0

                statements = self.run_maintenance(progress, 1, names=names, detail_rows=details * 2,
                                                  pending_after=during_inventory)
                self.assertFalse(any(q.startswith("VACUUM") for q in statements))
                self.assertEqual(reads, [healthy, {**healthy, **change}])

    def test_vacuum_requires_a_stable_nonempty_update_id(self):
        now = datetime.now(timezone.utc)
        healthy = {"state": "COMPLETED", "latest_age_hours": 2, "prior_age_hours": 26,
                   "observed_at": now, "latest_success": now - timedelta(hours=2), "prior_success": now - timedelta(hours=26), "prior_update_id": "refresh-Z",
                   "completed_flows": 1, "latest_error": None}
        for invalid in (None, False, 1, "", "  ", "\t", " a "):
            with self.subTest(update_id=invalid):
                statements = self.run_maintenance({**healthy, "update_id": invalid}, 1)
                self.assertFalse(any(q.startswith("VACUUM") for q in statements))

    def test_invalid_metadata_and_backlog_cannot_authorize_vacuum(self):
        now = datetime.now(timezone.utc)
        healthy = {"state": "COMPLETED", "update_id": "refresh-A", "latest_age_hours": 2, "prior_age_hours": 26,
                   "observed_at": now, "latest_success": now, "prior_success": now - timedelta(days=1), "prior_update_id": "refresh-Z",
                   "completed_flows": 1, "latest_error": None}
        for invalid in (-1, True, 3.5):
            with self.subTest(files=invalid), self.assertRaisesRegex(RuntimeError, "Delta file metadata"):
                self.run_maintenance(healthy, invalid)
        for invalid in (False, 0.0, 13):
            self.assertFalse(any(stmt.startswith("VACUUM") for stmt in
                                 self.run_maintenance(healthy, 32, pending=invalid)))
        self.assertFalse(any(stmt.startswith("VACUUM") for stmt in
                             self.run_maintenance(healthy, 32, pending_after=1)))

    def test_vacuum_uses_health_and_optimize_uses_file_threshold(self):
        now = datetime.now(timezone.utc)
        healthy = {
            "state": "COMPLETED", "update_id": "refresh-A", "latest_age_hours": 0, "prior_age_hours": 24, "observed_at": now, "latest_success": now,
            "prior_success": now - timedelta(days=1), "prior_update_id": "refresh-Z",
            "completed_flows": 1, "latest_error": None,
        }
        table = "workspace.careflow360.bronze_adt"
        self.assertEqual([stmt for stmt in self.run_maintenance(healthy, 32)
                          if stmt.startswith(('OPTIMIZE', 'VACUUM'))],
                         [f"OPTIMIZE {table}", f"VACUUM {table} RETAIN 168 HOURS"])
        self.assertNotIn(f"OPTIMIZE {table}", self.run_maintenance(healthy, 31))
        statements = self.run_maintenance(healthy, 32)
        backlog = [statement for statement in statements if "cloud_files_state(" in statement]
        self.assertEqual(len(backlog), 8)
        for statement in backlog:
            self.assertIn("files.file_count <> 1", statement)
            self.assertIn("state.receipt_count <> 1", statement)
            self.assertIn("state.unsettled <> 0", statement)
            self.assertIn("files.relative_path = ''", statement)
            self.assertIn("LEFT JOIN state USING(relative_path)", statement)
        self.assertTrue(any("boundary.timestamp <= current_timestamp()" in stmt for stmt in statements))
        for progress in (None, {**healthy, "state": "FAILED"},
                         {**healthy, "latest_age_hours": 36},
                         {**healthy, "completed_flows": 0},
                         {**healthy, "latest_error": now - timedelta(hours=1)},
                         {**healthy, "prior_success": now - timedelta(days=7)}):
            self.assertNotIn(f"VACUUM {table} RETAIN 168 HOURS", self.run_maintenance(progress, 32))
        for unavailable in ({"event_log_failure": True}, {"pending": 1},
                            {"pending": None}, {"pending": -1}, {"consumers": False}):
            self.assertEqual(self.run_maintenance(healthy, 32, **unavailable)[-1],
                             f"OPTIMIZE {table}")


class MaintenanceJobTests(unittest.TestCase):
    def test_job_has_seventh_maintenance_task_after_validate(self):
        cfg = yaml.safe_load(JOB_YML.read_text(encoding="utf-8"))
        job = cfg["resources"]["jobs"]["careflow360_job"]
        tasks = job["tasks"]
        self.assertEqual(len(tasks), 7)
        by_key = {t["task_key"]: t for t in tasks}
        self.assertEqual(len(by_key), len(tasks))
        maintenance = by_key["maintenance"]
        self.assertEqual(tasks[-1]["task_key"], "maintenance")
        self.assertEqual(maintenance["depends_on"],
                         [{"task_key": "validate_project"}])
        self.assertEqual(maintenance["max_retries"], 0)
        notebook_task = maintenance["notebook_task"]
        self.assertEqual(notebook_task["notebook_path"],
                         "../src/notebooks/10_maintenance.py")
        self.assertEqual(notebook_task["base_parameters"]["catalog"],
                         "${var.catalog}")
        self.assertEqual(notebook_task["base_parameters"]["pipeline_schema"],
                         "${resources.schemas.pipeline_schema.name}")
        self.assertEqual(notebook_task["base_parameters"]["gold_schema"],
                         "${resources.schemas.gold_schema.name}")
        self.assertEqual(job["max_concurrent_runs"], 1)
        self.assertEqual(job["schedule"]["pause_status"], "UNPAUSED")


class MaintenanceUpgradePlanTests(unittest.TestCase):
    def _paths(self):
        return {stem + ".py": "/Workspace/Users/demo/Careflow360/src/notebooks/" + stem
                for stem in ["01_generate_sample_data", "03_create_views",
                             "04_train_triage_model", "05_create_policy_docs",
                             "06_validate", "10_maintenance"]}

    def _old_tasks(self, keys=("generate_daily_patients", "refresh_pipeline",
                               "create_presentation_views", "train_ml_model",
                               "create_policy_docs", "validate_project")):
        tasks = [
            {"task_key": "generate_daily_patients", "timeout_seconds": 1800,
             "notebook_task": {"notebook_path": "/old/generator",
                               "base_parameters": {"num_patients": "100"}}},
            {"task_key": "refresh_pipeline",
             "pipeline_task": {"pipeline_id": PIPELINE_ID, "full_refresh": True},
             "depends_on": [{"task_key": "generate_daily_patients"}]},
            {"task_key": "create_presentation_views", "timeout_seconds": 600,
             "depends_on": [{"task_key": "refresh_pipeline"}],
             "notebook_task": {"notebook_path": "/old/views", "base_parameters": {}}},
            {"task_key": "train_ml_model", "timeout_seconds": 1200,
             "depends_on": [{"task_key": "create_presentation_views"}],
             "notebook_task": {"notebook_path": "/old/ml",
                               "base_parameters": {
                                   "experiment_path": "/Users/demo/careflow360/triage_experiment",
                                   "model_name": "triage_acuity_model"}}},
        ]
        if "create_policy_docs" in keys:
            tasks.append({"task_key": "create_policy_docs",
                          "depends_on": [{"task_key": "create_presentation_views"}],
                          "notebook_task": {"notebook_path": "/old/policy",
                                            "base_parameters": {}}})
        if "validate_project" in keys:
            tasks.append({"task_key": "validate_project",
                          "depends_on": [{"task_key": "create_policy_docs"},
                                         {"task_key": "train_ml_model"}],
                          "notebook_task": {"notebook_path": "/old/validate",
                                            "base_parameters": {}}})
        return tasks

    def test_upgrader_adds_maintenance_after_validate_and_is_idempotent(self):
        planner = load_make_plan()
        for start in (self._old_tasks(keys=("generate_daily_patients",
                                            "refresh_pipeline",
                                            "create_presentation_views",
                                            "train_ml_model")),
                      self._old_tasks()):
            plan = planner(start, self._paths(), "a" * 64)
            self.assertEqual(len(plan), 7)
            tasks = {t["task_key"]: t for t in plan}
            self.assertEqual(tasks["maintenance"]["depends_on"],
                             [{"task_key": "validate_project"}])
            self.assertIn("10_maintenance",
                          tasks["maintenance"]["notebook_task"]["notebook_path"])
            self.assertTrue(
                tasks["maintenance"]["notebook_task"]["notebook_path"]
                .endswith("10_maintenance"),
                "Databricks notebook paths carry no .py extension")
            self.assertEqual(
                tasks["maintenance"]["notebook_task"]["base_parameters"],
                {"catalog": "workspace", "pipeline_schema": "careflow360",
                 "gold_schema": "careflow360_gold"})
            self.assertEqual(plan[-1]["task_key"], "maintenance")
            self.assertEqual(planner(plan, self._paths(), "a" * 64), plan,
                             "Rerunning the upgrade must not add tasks")

    def test_upgrader_checks_maintenance_notebook_markers(self):
        source = UPGRADER.read_text(encoding="utf-8")
        self.assertIn('"10_maintenance.py": [', source)
        self.assertIn('"RETAIN 168 HOURS"', source)
        self.assertIn("(4, 6, 7)", source)


if __name__ == "__main__":
    unittest.main(verbosity=2)

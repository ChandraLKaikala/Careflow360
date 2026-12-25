"""End-to-end offline manifest/medallion and policy refresh integration contracts.

These mocks exercise actual synthetic files and actual validator logic;
a Databricks workspace run is still required for Spark, Auto Loader and MLflow.
"""
import json
import pathlib
import sys
import types
import unittest
from unittest.mock import patch

from test_end_to_end_contracts import (
    FakeDbutils, FakeFs, FakeSpark, execute_code, event_rows,
)
from test_incremental_insert_contract import (
    FakeSpark as LayerSpark, Functions, function_from_notebook,
)

ROOT = pathlib.Path(__file__).resolve().parents[1]
GENERATOR = ROOT / "src/notebooks/01_generate_sample_data.py"
VALIDATOR = ROOT / "src/notebooks/06_validate.py"
POLICY = ROOT / "src/notebooks/05_create_policy_docs.py"


def generate_run(run_id="contract-run-01", patients=50):
    fs = FakeFs()
    dbutils = FakeDbutils({
        "catalog": "workspace", "schema": "careflow360",
        "volume": "landing", "num_patients": str(patients),
        "num_batches": "3", "run_id": run_id,
        "reset_events": "false", "seconds_between_batches": "0",
    }, fs)
    execute_code(GENERATOR, FakeSpark(), dbutils)
    return fs, dbutils


def read_manifest(dbutils, run_id="contract-run-01", patients=50):
    parser = function_from_notebook(
        VALIDATOR, "expected_stream_counts_from_manifest",
        {"dbutils": dbutils, "json": json},
    )
    return parser(run_id, patients, "workspace", "careflow360", "landing")


class RealGeneratorToValidatorTests(unittest.TestCase):
    def test_real_generator_10_layer_stream_contract(self):
        run_id = "contract-run-01"
        fs, dbutils = generate_run(run_id)
        counts = read_manifest(dbutils, run_id)
        streams = ("triage", "vitals", "adt", "chief_complaints")
        self.assertEqual(counts["triage"], 50)
        self.assertEqual(counts["chief_complaints"], 50)
        self.assertGreaterEqual(counts["adt"], 50)
        self.assertGreaterEqual(counts["vitals"], 50)
        data = {}
        assets = []
        older = [{"patient_id": f"P{i:06d}"} for i in range(1, 601)]
        for stream in streams:
            rows = event_rows(fs, stream)
            self.assertEqual(len(rows), counts[stream])
            for layer in ("bronze", "silver"):
                name = f"{layer}_{stream}"
                data[name] = older + rows
                assets.append((name, name, counts[stream]))
        new_patients = [{"patient_id": f"P{run_id}-{i:06d}"} for i in range(1, 51)]
        for name in ("gold_patient_360", "gold_triage_predictions"):
            data[name] = older + new_patients
            assets.append((name, name, 50))
        validate = function_from_notebook(
            VALIDATOR, "verify_new_patient_inserts",
            {"spark": LayerSpark(data), "F": Functions},
        )
        self.assertEqual(len(assets), 10)
        self.assertEqual(validate(run_id, 50, assets), [])
        # An entire missing ADT batch must make the run fail, even if triage
        # and Patient 360 each received all their expected new patients.
        data["silver_adt"].pop()
        errors = validate(run_id, 50, assets)
        self.assertEqual(len(errors), 1)
        self.assertIn("silver_adt", errors[0])

    def test_immutable_manifest_rejects_wrong_run_or_missing_records(self):
        run_id = "contract-run-02"
        fs, dbutils = generate_run(run_id)
        path = f"/Volumes/workspace/careflow360/landing/manifests/{run_id}.json"
        saved = fs.files[path]
        self.assertEqual(read_manifest(dbutils, run_id)["triage"], 50)
        with self.assertRaisesRegex(RuntimeError, "disagrees"):
            read_manifest(dbutils, run_id, 51)
        manifest = json.loads(saved)
        manifest["rows"]["vitals"] = 10
        fs.files[path] = json.dumps(manifest)
        with self.assertRaisesRegex(RuntimeError, "invalid vitals count"):
            read_manifest(dbutils, run_id)
        fs.files[path] = saved
        manifest = json.loads(saved)
        manifest["run_id"] = "unexpected"
        fs.files[path] = json.dumps(manifest)
        with self.assertRaisesRegex(RuntimeError, "disagrees"):
            read_manifest(dbutils, run_id)

    def test_validation_and_job_source_use_same_landing_schema(self):
        job = (ROOT / "resources/03_jobs.yml").read_text(encoding="utf-8")
        self.assertIn("schema: ${resources.schemas.pipeline_schema.name}", job)
        self.assertIn("landing_volume: ${resources.volumes.landing_volume.name}", job)
        validation = VALIDATOR.read_text(encoding="utf-8")
        self.assertIn("expected_stream_counts_from_manifest(", validation)
        self.assertIn('("triage", "vitals", "adt", "chief_complaints")', validation)
        self.assertIn("len(asset) == 2", validation)


class PolicyMergeContractTests(unittest.TestCase):
    def test_policy_refresh_is_non_destructive_and_changes_only_modified_rows(self):
        policy = POLICY.read_text(encoding="utf-8")
        self.assertNotIn('.mode("overwrite")', policy)
        self.assertIn(".whenMatchedUpdateAll(condition=", policy)
        self.assertIn(".whenNotMatchedInsertAll()", policy)
        self.assertIn("delta.enableChangeDataFeed", policy)

        state = {"POL-001-C01": {
            "chunk_id": "POL-001-C01", "document_id": "POL-001",
            "title": "Old", "text": "Original.", "source": "synthetic_demo_policy",
        }}
        class ExistingTable:
            dtypes = [(name, "string") for name in ("chunk_id", "document_id", "title", "text", "source")]
            def select(self, *columns):
                return Source(state.values())
        class Source:
            def __init__(self, rows):
                self.rows = rows
            def select(self, *columns):
                return self
            def exceptAll(self, other):
                return Source([row for row in self.rows if row not in other.rows])
            def limit(self, size):
                return Source(list(self.rows)[:size])
            def isEmpty(self):
                return not self.rows
            def alias(self, name):
                self.alias_name = name
                return self
        before_merge = lambda: None
        class Builder:
            def __init__(self):
                self.condition = None
                self.when_changed = False
                self.when_inserted = False
            def merge(self, incoming, key):
                self.incoming = incoming
                self.condition = key
                return self
            def whenMatchedUpdateAll(self, condition=None):
                self.when_changed = condition
                return self
            def whenNotMatchedInsertAll(self):
                self.when_inserted = True
                return self
            def execute(self):
                assert self.condition == "target.chunk_id = incoming.chunk_id"
                assert "target.document_id <=> incoming.document_id" in self.when_changed
                assert "target.source <=> incoming.source" in self.when_changed
                assert self.when_inserted
                before_merge()
                for row in self.incoming.rows:
                    existing = state.get(row["chunk_id"])
                    if existing is None or all(existing[key] == row[key] for key in ("document_id", "source")):
                        state[row["chunk_id"]] = dict(row)
        class DeltaTable:
            @classmethod
            def forName(cls, spark, name):
                return cls()
            def alias(self, name):
                assert name == "target"
                return Builder()
        delta_tables = types.ModuleType("delta.tables")
        delta_tables.DeltaTable = DeltaTable
        delta = types.ModuleType("delta")
        delta.tables = delta_tables
        statements = []
        storage_format = "delta"
        def sql(statement):
            statements.append(statement)
            result = {"format": storage_format} if statement.startswith("DESCRIBE DETAIL") else {"value": "true"}
            return types.SimpleNamespace(first=lambda: result)
        fake_spark = types.SimpleNamespace(
            catalog=types.SimpleNamespace(tableExists=lambda _: True),
            table=lambda _: ExistingTable(),
            sql=sql,
        )
        merge = function_from_notebook(
            POLICY, "upsert_policy_chunks", {"verify_policy_chunk_identity": lambda *args: None},
        )
        incoming = Source([
            {"chunk_id":"POL-001-C01","document_id":"POL-001",
             "title":"New","text":"Revised.","source":"synthetic_demo_policy"},
            {"chunk_id":"POL-002-C01","document_id":"POL-002",
             "title":"Second","text":"New.","source":"synthetic_demo_policy"},
        ])
        with patch.dict(sys.modules, {"delta":delta,"delta.tables":delta_tables}):
            self.assertEqual(merge(fake_spark, "workspace.careflow360_gold.policy_chunks", incoming), "merged")
            self.assertEqual(len(state), 2)
            self.assertEqual(state["POL-001-C01"]["text"], "Revised.")
            snapshot = {k: dict(v) for k,v in state.items()}
            self.assertEqual(merge(fake_spark, "workspace.careflow360_gold.policy_chunks", incoming), "unchanged")
            self.assertEqual(state, snapshot)

            ExistingTable.dtypes = [(name, "long" if name == "chunk_id" else kind)
                                    for name, kind in ExistingTable.dtypes]
            with self.assertRaisesRegex(RuntimeError, "schema differs"):
                merge(fake_spark, "workspace.careflow360_gold.policy_chunks", incoming)
            ExistingTable.dtypes = [(name, "string") for name, _ in ExistingTable.dtypes]
            storage_format = "parquet"
            with self.assertRaisesRegex(RuntimeError, "require an existing Delta"):
                merge(fake_spark, "workspace.careflow360_gold.policy_chunks", incoming)
            storage_format = "delta"

            state.clear()
            fake_spark.catalog.tableExists = lambda _: False
            self.assertEqual(merge(fake_spark, "workspace.careflow360_gold.policy_chunks", incoming), "initialized")
            self.assertTrue(any("CREATE TABLE IF NOT EXISTS" in statement and "enableChangeDataFeed" in statement
                                for statement in statements))
            self.assertEqual(state, snapshot)

            fake_spark.catalog.tableExists = lambda _: True
            state.clear()
            def replace_source():
                state["POL-001-C01"] = {**snapshot["POL-001-C01"], "source": "foreign-source"}
            before_merge = replace_source
            with self.assertRaisesRegex(RuntimeError, "did not reconcile"):
                merge(fake_spark, "workspace.careflow360_gold.policy_chunks", incoming)
            self.assertEqual(state["POL-001-C01"]["source"], "foreign-source")


class DeployGuardTests(unittest.TestCase):
    """An unbound DAB deploy must never be the way the live job is changed.

    The bundle job is named careflow360-end-to-end, but the live scheduled
    job is CareFlow360 Daily Incremental Pipeline (484367296292508) with the
    existing pipeline dde7c33b-8715-4666-8f6b-ad2af0848966. An unbound deploy
    creates duplicate resources and can exceed Free Edition quotas. The
    CI uses the production-mode ci target after adopting the live resources.
    Before adoption, notebook 08 remains the guarded live upgrade path.
    """

    def test_bundle_declares_development_and_ci_targets(self):
        import yaml

        bundle = yaml.safe_load((ROOT / "databricks.yml").read_text(encoding="utf-8"))
        targets = bundle["targets"]
        self.assertEqual(set(targets), {"dev", "free", "ci"})
        self.assertTrue(targets["dev"]["default"])
        for name, target in targets.items():
            self.assertEqual(target["mode"], "production" if name == "ci" else "development")
            self.assertIn(".bundle/${bundle.name}/${bundle.target}",
                          target["workspace"]["root_path"])
            if name != "ci":
                schedule = target["resources"]["jobs"]["careflow360_job"]["schedule"]
                self.assertEqual(schedule["pause_status"], "PAUSED")

    def test_pipeline_development_is_inherited_from_target_mode(self):
        import yaml

        bundle = yaml.safe_load((ROOT / "databricks.yml").read_text(encoding="utf-8"))
        pipeline = yaml.safe_load((ROOT / "resources/02_pipeline.yml").read_text(encoding="utf-8"))
        self.assertNotIn("development", pipeline["resources"]["pipelines"]["hospital_pipeline"])
        for target in bundle["targets"].values():
            overrides = target.get("resources", {}).get("pipelines", {}).get("hospital_pipeline", {})
            self.assertNotIn("development", overrides)

    def test_bundle_carries_the_deploy_guard(self):
        text = (ROOT / "databricks.yml").read_text(encoding="utf-8")
        self.assertIn("DEPLOY GUARD", text)
        self.assertIn("DO NOT run an unbound", text)
        self.assertIn("484367296292508", text)
        self.assertIn("dde7c33b-8715-4666-8f6b-ad2af0848966", text)
        self.assertIn("08_upgrade_existing_daily_job.py", text)
        self.assertIn("databricks bundle deployment bind", text)
        self.assertIn("DATABRICKS_WORKSPACE_SYNC.md", text)

    def test_bundle_job_and_pipeline_names_match_the_guarded_live_ids(self):
        import yaml

        job = yaml.safe_load((ROOT / "resources/03_jobs.yml").read_text(encoding="utf-8"))
        self.assertEqual(job["resources"]["jobs"]["careflow360_job"]["name"],
                         "careflow360-end-to-end")
        pipeline = yaml.safe_load(
            (ROOT / "resources/02_pipeline.yml").read_text(encoding="utf-8"))
        self.assertEqual(
            pipeline["resources"]["pipelines"]["hospital_pipeline"]["name"],
            "careflow360-hospital-pipeline")
        # The guard names the live job explicitly; a rename of either side
        # must update the guard and the sync runbook together.
        sync = (ROOT / "docs/DATABRICKS_WORKSPACE_SYNC.md").read_text(encoding="utf-8")
        self.assertIn("484367296292508", sync)
        self.assertIn("CareFlow360 Daily Incremental Pipeline", sync)

    def test_careflow_schedule_is_enabled_and_documented(self):
        import yaml

        job = yaml.safe_load((ROOT / "resources/03_jobs.yml").read_text(encoding="utf-8"))
        schedule = job["resources"]["jobs"]["careflow360_job"]["schedule"]
        self.assertEqual(schedule["quartz_cron_expression"], "0 0 2 * * ?")
        self.assertEqual(schedule["timezone_id"], "UTC")
        self.assertEqual(schedule["pause_status"], "UNPAUSED")
        sync = (ROOT / "docs/DATABRICKS_WORKSPACE_SYNC.md").read_text(encoding="utf-8")
        self.assertIn("CareFlow360 runs daily at 02:00 UTC", sync)
        self.assertIn("Retail AI runs at 10 p.m.", sync)
        self.assertIn("runs at midnight America/Chicago", sync)

    def test_quickstart_sql_is_marked_quickstart_only(self):
        for path in ("sql/00_setup.sql", "sql/validation.sql"):
            text = (ROOT / path).read_text(encoding="utf-8")
            self.assertIn("QUICKSTART ONLY", text)
            self.assertIn("not used by the DAB job", text)
            self.assertIn("careflow360_dev", text)
        setup = (ROOT / "sql/00_setup.sql").read_text(encoding="utf-8")
        self.assertIn("split layout", setup)
        validation = (ROOT / "sql/validation.sql").read_text(encoding="utf-8")
        self.assertIn("06_validate", validation)


if __name__ == "__main__":
    unittest.main()

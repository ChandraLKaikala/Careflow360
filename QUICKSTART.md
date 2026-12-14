# CareFlow360 quickstart

For the existing deployment, use the [bound bundle runbook](docs/DATABRICKS_WORKSPACE_SYNC.md). This walkthrough is for an **isolated manual demo in a separate learning workspace**, or an already approved isolated resource with sufficient quota. A different schema alone does not create additional Free Edition pipeline capacity. Do not create another pipeline or deploy an unbound bundle in the existing shared workspace.

Choose the manual path below or the bundle alternative before creating resources. The data is generated and has no clinical validity.

## 1. Select an exact source revision

Open a Databricks Git folder linked to this repository and check out a reviewed revision. Record its commit SHA. Pulling Git files does not update existing deployed job notebooks.

Before a model fit, compute the SHA-256 of the **exact Git notebook blob**, without changing line endings:

```bash
git rev-parse HEAD
git show HEAD:src/notebooks/04_train_triage_model.py | sha256sum
```

Copy the 64-character digest as `<MODEL_SOURCE_SHA256>`. Run the notebook from that same revision; an unrelated release's digest is not reproducibility evidence.

## 2. Inspect the available catalog

Run `src/notebooks/00_preflight.py` on serverless compute. It is a read-only capability check; it does not provision schemas or volumes. Alternatively:

```sql
SELECT current_catalog();
```

Use the permitted catalog as `<CATALOG>` below. A current catalog does not itself grant create/write permissions.

## 3. Create the isolated schema and landing volume

Review `sql/00_setup.sql` and replace its catalog placeholder. The minimum setup is:

```sql
USE CATALOG `<CATALOG>`;
CREATE SCHEMA IF NOT EXISTS careflow360_dev;
CREATE VOLUME IF NOT EXISTS careflow360_dev.landing;
```

Keep the manual unified schema separate from the existing `careflow360` pipeline and split presentation schemas.

## 4. Generate a durable synthetic seed

Run `src/notebooks/01_generate_sample_data.py` with:

| Widget | Value |
| --- | --- |
| `catalog` | `<CATALOG>` |
| `schema` | `careflow360_dev` |
| `volume` | `landing` |
| `run_id` | `demo-seed-01` or another unique identifier of 1–40 letters, digits, `_` or `-` |
| `reset_events` | `false` |
| `num_patients` | `2000` |
| `num_batches` | `20` |
| `seconds_between_batches` | `0` |

The initial model needs at least 20 held-out samples in **each** synthetic class. A seed size does not guarantee that distribution. If the model stops for insufficient support, inspect measured class counts and add a new committed cohort under a **new run ID**; keep the evaluation gate intact. Scheduled runs instead resolve a random 50–150 patients and record the actual count.

The generator stages immutable files, publishes four stream directories and commits a manifest:

```text
/Volumes/<CATALOG>/careflow360_dev/landing/events/adt/
/Volumes/<CATALOG>/careflow360_dev/landing/events/triage/
/Volumes/<CATALOG>/careflow360_dev/landing/events/vitals/
/Volumes/<CATALOG>/careflow360_dev/landing/events/chief_complaints/
```

Wait for a successful commit before refreshing the pipeline. Repair an interrupted run using its original run ID and settings; inspect the manifest rather than generating a replacement population. See [replay recovery](docs/REPLAY_RECOVERY.md).

## 5. Refresh the isolated Lakeflow pipeline

Only in the isolated learning workspace, create or use the approved serverless pipeline:

1. Select **Triggered** mode.
2. Attach `src/pipelines/` from the reviewed revision.
3. Set catalog `<CATALOG>` and schema `careflow360_dev`.
4. Add these configuration values:

```text
careflow.catalog        = <CATALOG>
careflow.schema         = careflow360_dev
careflow.landing_volume = landing
```

Run a normal incremental update. Do not select full refresh or reset checkpoints. The source defines 16 datasets: four Bronze streams, seven Silver datasets and five Gold materialized views. The unified layout does not need notebook 03's split-schema presentation views.

## 6. Train or reuse the triage model

Run `src/notebooks/04_train_triage_model.py` with:

```text
catalog             = <CATALOG>
schema              = careflow360_dev
pipeline_schema     = careflow360_dev
model_code_revision = <MODEL_SOURCE_SHA256>
experiment_path     = /Workspace/Users/<YOUR_USER>/careflow360_dev/triage_experiment
replay_run_id       = demo-seed-01
training_mode       = auto
```

Leave `scoring_job_run_id`, `job_started_at` and `job_started_at_ms` empty for this interactive path. Managed jobs pass their real run identity and timestamp. The notebook pins the approved numeric model version for scoring, writes `gold_triage_predictions` and records source/model lineage. It fails if training support or promotion gates are not met; a failed fit must not be presented as model acceptance.

The serverless notebook declares environment version 6 and exact MLflow, SDK and scikit-learn dependencies. Resolve those in the supported notebook environment. A local mock does not substitute for native model registration and artifact-access checks.

## 7. Prepare the required synthetic policy table

Run `src/notebooks/05_create_policy_docs.py` with:

```text
catalog           = <CATALOG>
schema            = careflow360_dev
policy_table_name = gold_policy_chunks
```

This writes six fabricated documents as chunks while preserving table identity. It prepares document data; no vector index or answer-generation service is deployed.

## 8. Validate this committed run

Run `src/notebooks/06_validate.py` with:

```text
catalog               = <CATALOG>
schema                = careflow360_dev
layout                = unified
landing_volume        = landing
expected_run_id       = demo-seed-01
expected_new_patients = 2000
```

Use the **actual committed manifest count** if a different seed was used. Both expected values are required for run-level reconciliation; do not disable them to hide missing manifests or predictions. `event_rejections` and quarantine must exist but may be empty. The validator checks event identities, stream counts, patient/encounter consistency, freshness and predictions. Investigate deferred historical backlog before accepting its explicit backlog mode.

## 9. Explore the results

`sql/dashboard_queries.sql` contains unified-layout examples. Replace `<CATALOG>` and confirm the schema before executing. Arrival counts, current-patient counts and historical encounter predictions have different grains; the [data dictionary](docs/DATA_DICTIONARY.md) explains them.

The existing standalone dashboard is independent of this demo. Do not republish it or change embedded credentials/sharing during setup. Optional Genie and the [Streamlit app](extensions/app/README.md) require separate feature, permission and resource-binding checks.

## Bundle alternative for a new learning workspace

Use this path **instead of** manually creating a pipeline. Validate and inspect the development plan first:

```bash
databricks bundle validate -t dev --var="catalog=<CATALOG>"
databricks bundle plan -t dev --var="catalog=<CATALOG>"
```

After the operator approves the plan and confirms there is no existing managed resource to adopt:

```bash
databricks bundle deploy -t dev --var="catalog=<CATALOG>"
databricks bundle run -t dev careflow360_job --var="catalog=<CATALOG>"
```

The bundle binds all seven tasks and the source digest. Its development schedule remains paused. Use the [CI/CD runbook](docs/DATABRICKS_CI_CD.md) for the already-bound `ci` target.

## Optional data sources

The core needs only generated events. [Kaggle notes](docs/KAGGLE_DATA.md) describe an unimplemented extension, not a working adapter. Any public source needs explicit approval, current license review, schema mapping, identity/replay tests and isolated validation. Do not upload real patient records or provider-restricted data.

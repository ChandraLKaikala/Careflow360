# CareFlow360 — Hospital Operations Analytics Platform

> **Existing workspace:** The scheduled job and Lakeflow pipeline are managed by the bound `ci` bundle target. The seven-task job completed the run scheduled for December 10, 2026 at 02:00 UTC (run `944276009678458`). Use synthetic or approved public data for this demo. See the [workspace runbook](docs/DATABRICKS_WORKSPACE_SYNC.md).

**End-to-end output acceptance checklist:** [Live workspace verification and CI scope](docs/END_TO_END_VERIFICATION.md).

**Update the scheduled deployment:** Merge reviewed changes to GitHub `main` and follow the [CI/CD guide](docs/DATABRICKS_CI_CD.md). Preview the bound `ci` plan with the workflow’s `plan` operation. Use the documented manual deployment when GitHub deployment is disabled.


## Overview
CareFlow360 is a **synthetic hospital operations analytics platform** built on Databricks, demonstrating a medallion lakehouse architecture with ML predictions, optional AI/Genie analytics, and a **daily refreshed** command center dashboard. The core job is triggered, not a continuously running real-time hospital telemetry system.

> **⚠️ Disclaimer:** All data is synthetic. This is a portfolio/demo project, NOT a clinical system.

## Architecture — Medallion Lakehouse

```
┌─────────────────────────────────────────────────────────────────┐
│                    Databricks Unity Catalog                      │
├──────────────────┬──────────────────┬───────────────────────────┤
│  Bronze Schema   │  Silver Schema   │  Gold Schema              │
│  (Raw)           │  (Cleansed)      │  (Analytics)              │
│                  │                  │                           │
│  4 views         │  6 views         │  7 views + 3 tables       │
│  - triage        │  - triage        │  - patient_360            │
│  - vitals        │  - triage_quar.  │  - hospital_command_ctr    │
│  - adt           │  - vitals        │  - department_hourly       │
│  - chief_compl.  │  - adt           │  - live_alerts             │
│                  │  - chief_compl.  │  - triage_training        │
│                  │  - patient_loc.  │  - triage_model_quality  │
│                  │                  │  - triage_pred._current  │
│                  │                  │  - triage_predictions (T) │
│                  │                  │  - policy_chunks (T)      │
│                  │                  │  - complaint_categs. (T)  │
├──────────────────┴──────────────────┴───────────────────────────┤
│  Schema: 15 SDP datasets + 3 notebook-managed physical tables   │
└─────────────────────────────────────────────────────────────────┘
```

See the [data dictionary](docs/DATA_DICTIONARY.md) for dataset keys, lineage, and refresh behavior.

## Optional SQL Command Center App

The [Databricks Streamlit App](extensions/app/README.md)
provides an aggregate-only operations overview with validated Unity Catalog
resource bindings, a 2-minute result cache, and 7-day/100-group bounded
alert and ADT flow queries. This extension is **not deployed by GitHub CI**,
and it must use only synthetic/public data, never patient PHI.

## Components

### 1. SDP Pipeline (Spark Declarative Pipelines)
- **Bronze layer** (`01_bronze.py`): Auto-ingests schema-enforced JSON from the landing volume
- **Silver layer** (`02_silver.py`): Cleanses, deduplicates, computes derived columns (shock_index, pulse_pressure), quarantines bad records
- **Gold layer** (`03_gold.py`): Aggregates patient 360, command center KPIs, hourly department flow, live alerts, training features. The separate views notebook (`03_create_views.py`) exposes 19 presentation views, including `triage_model_quality` (historical agreement) and `triage_predictions_current` (current-encounter predictions)

### 2. ML Model — Triage Acuity Predictor
- **Algorithm**: scikit-learn RandomForestClassifier (96 trees, depth 12, at most 2 CPU workers)
- **Training**: deterministic, feature-projected sampling capped at 4,000 synthetic encounters; one replay capped at 2,000 patients and 50 batches to respect Free Edition quotas
- **Evaluation**: held-out **patient groups**, not random encounters; logs accuracy, balanced accuracy, macro-F1, and majority-class baselines to MLflow. A retrain must beat the dummy macro-F1 and not underperform its balanced accuracy before registration/promotion; A candidate must also improve at least one of the incumbent’s two decision metrics without regressing the other on the same holdout. Ties retain the incumbent.
- **Features**: Vital signs, demographics, arrival info, GCS, pain score, shock index
- **Target**: Synthetic acuity classes 1–5. No accuracy percentage is assumed: inspect the current MLflow run's measured held-out metrics.
- **Registration**: Unity Catalog model under the configured Gold schema, typically `workspace.careflow360_gold.triage_acuity_model` with `Champion` alias
- **Batch scoring**: the daily task loads the exact approved Unity Catalog version. New predictions record model version, MLflow source run, Databricks scoring job run, source intake event ID and input ingestion time. Revised-vital features retain the vital event ID and distinguish measurement time from when all source inputs were ingested. The [categorical input report](sql/monitor_triage_categorical_drift.sql) compares the recent population with the preceding three weeks within each model lineage. A bounded separate history captures identifiable vital events, including eligible late Bronze events. The [revision sensitivity query](sql/evaluate_vital_revision_sensitivity.sql) compares each event’s class and confidence with the same-model intake prediction. Retraining runs Sundays UTC or on bootstrap and uses a retry-safe release manifest. A retry recovers a single durable training attempt even behind later failed attempts. A retried promotion verifies that the current Champion still matches the model used for its holdout comparison. See the [model and analytics runbook](docs/MODEL_OPERATIONS.md).
- **Optional model comparison**: [`09_compare_free_edition_models.py`](src/notebooks/09_compare_free_edition_models.py) benchmarks majority-class, Logistic Regression, Random Forest, Extra Trees, and histogram gradient boosting on distinct train/validation/test **patient groups**. It is a manual CPU-only experiment (2,000 rows by default), **does not register or promote models**, and is **not run by the daily job**. Compare validation macro-F1, held-out test macro-F1, and fit time before considering a model replacement. A larger model is not inherently better on synthetic tabular data.
- **Training reproducibility**. The managed job binds the UTC processing cutoff and the exact checked notebook source digest. Historical training selects the earliest encounter intake visible at that cutoff. The scoring backlog continues to use all eligible intake history.
- **Vital revision integrity**. Identical Bronze replays are eligible once. Conflicting event payloads stop the revision writer for investigation. The job records staged, committed and deferred revisions separately.

### 3. Analytics and optional AI (`07_ai_functions.py`)
- **Default, Free Edition-safe:** standard Spark SQL KPI queries, a clearly labeled moving-average baseline and aggregate complaint-keyword groups; no foundation-model endpoint required.
- **Optional:** AI_CLASSIFY, AI_EXTRACT, AI_FORECAST and AI_QUERY may be explored in a separate notebook only when workspace features and model access permit. Their results are **not** required by the daily core job.
- These are synthetic portfolio demonstrations, not clinical classifiers or validated patient forecasts.

### 4. RAG Policy Documents
- 6 synthetic hospital policy documents chunked for semantic search
- Topics: ICU escalation, ED surge, bed assignment, discharge, data quality, synthetic data use

### 5. Genie Space — Natural Language Q&A
- **7 gold tables** accessible via natural language
- **8 text instructions** (triage scale, departments, alert thresholds, event types, ML, shock index, time zone, policies)
- **5 SQL example queries** for common question patterns
- **10 knowledge snippets** (3 joins, 4 filters, 3 measures)
- **15 column descriptions** with clinical context
- **Entity matching** on 14 categorical columns
- **10 starter questions** + **8 benchmark questions** (8/8 passing)

### 6. Dashboards — Hospital Command Center
- The published **CareFlow360 Hospital Operations Dashboard** summarizes synthetic arrivals, prediction distribution, model agreement and complaint categories. See the [dashboard guide](docs/DASHBOARD_GENIE.md).
- Dashboard revisions are managed inside Databricks, not by this DAB source.
- The [tracked dashboard definition](dashboards/careflow_hospital_operations.json) is a reference export for the standalone workspace dashboard. Bundle deployment excludes it.
- Published with embedded credentials

## Engineering review and Free Edition limitations

See [the notebook-by-notebook Free Edition audit](docs/FREE_EDITION_NOTEBOOK_AUDIT.md) for the source/cell inventory, CPU-model rationale, current offline validation coverage, operational caveats, and safe deployment runbook. GitHub CI does **not** validate live Databricks runtime, MLflow registry, streaming checkpoint migrations, or existing job state.

## DAB Configuration
- `databricks.yml`: Main bundle config (schema=careflow360)
- `resources/01_uc.yml`: Unity Catalog schemas (4 schemas)
- `resources/02_pipeline.yml`: SDP pipeline definition
- `resources/03_jobs.yml`: Job orchestration (view creation, ML training, policy docs, validation, Delta maintenance — 7 tasks)

## UC Governance
- Tags: `domain=healthcare`, `layer=bronze/silver/gold`, `classification=raw/cleansed/analytics`

## File Structure
```
Careflow360/
├── databricks.yml              # Main DAB config
├── QUICKSTART.md               # Unified-quickstart walkthrough (careflow360_dev)
├── resources/                  # DAB resources (UC schemas, pipeline, 7-task job)
├── src/
│   ├── pipelines/              # 01_bronze / 02_silver / 03_gold pipeline sources
│   └── notebooks/              # 00_preflight … 09_compare_free_edition_models
├── sql/                        # Unified-quickstart SQL (setup, dashboard queries, Genie benchmarks, validation)
├── tests/                      # Offline contract tests + static_validate.py (CI)
├── extensions/app/             # Optional Streamlit command center app
├── docs/                       # Architecture, audits, verification, interview prep
└── presentations/              # Portfolio presentation notebooks
```

## Technologies
- Databricks (Free Edition)
- Unity Catalog
- Spark Declarative Pipelines (SDP)
- MLflow
- AI/BI Dashboard (Lakeview)
- AI/BI Genie Space
- Declarative Automation Bundles (DAB)
- SQL AI Functions (ai_classify, ai_extract, ai_forecast)

## License
Portfolio/demo project. All data is synthetic.

## 🔄 Daily Incremental Pipeline (Added 2026-10-03)

### Automated Data Growth (after deploying updated GitHub code)

- **Schedule defined in GitHub:** Daily at 2:00 AM UTC
- **Existing Databricks job ID:** `484367296292508` runs the seven tasks declared in `resources/03_jobs.yml`.
- **Maintenance:** the seventh task checks 13 owned Delta tables weekly, compacts tables with 32 or more files, and gates `VACUUM RETAIN 168 HOURS` on verified Lakeflow flows, landing backlog and consumer recovery. The nine checkpoint-owned streams disallow full refresh. The [replay and maintenance runbook](docs/REPLAY_RECOVERY.md) also describes how to verify an isolated bounded-state candidate across Silver and Gold.
- **New patient count per scheduled run:** a random 50–150 patients (`num_patients: "random"`; the generator notebook resolves it within its unchanged 50–2000 guard and publishes the actual count through the run manifest and job task values)
- **Unique keys:** `P<job_run_id>-<patient_number>` for every new batch, preventing reuse of legacy patient IDs
- **Ingestion:** append-only JSON landing files; Bronze and Silver retain events; Patient 360 materialized view gains a row for every unseen patient ID
- **ML predictions:** insert-only Delta MERGE on `(patient_id, encounter_id)` preserves earlier predictions and inserts predictions for previously unscored current encounters.
- **Validation:** the seven-task job reads the immutable per-run manifest, verifies every event stream's row counts through Bronze and Silver, and requires exactly the run's actual new-patient count in Gold Patient 360 and predictions

**Historical sample:** On November 3, 2026, Gold Patient 360 and current predictions both reached 1,000 patients across the observed 600 → 700 → 800 → 900 → 1,000 increments.

The bound job runs bundle-uploaded notebook source under `.bundle/careflow360/ci`. See [workspace synchronization](docs/DATABRICKS_WORKSPACE_SYNC.md) and [end-to-end acceptance checks](docs/END_TO_END_VERIFICATION.md).

---

For detailed changes, see [CHANGELOG.md](CHANGELOG.md)

## GitHub Actions deployment

See the [Databricks deployment runbook](docs/DATABRICKS_CI_CD.md) for bundle adoption and automated deployment from `main`.

The synthetic scoring backlog includes historical encounters that have left Patient 360. Weekly release decisions and prospective occupancy forecast errors are retained for repeatable evaluation. See [model operations and independent cohort results](docs/MODEL_OPERATIONS.md).

# CareFlow360 — Every Notebook Explained (What & Why)

A complete, detailed walkthrough of the CareFlow360 hospital operations analytics platform.

**Core scheduled order:** Generate new synthetic patients → incremental Lakeflow refresh (Bronze/Silver/Gold) → presentation views → (ML training and policy creation in parallel) → validation → Delta maintenance. Preflight, AI function examples, and the comparison notebook are manual learning workflows.

---

## 01_bronze.py — Bronze Layer: Raw Event Ingestion

### What it does
Ingests raw hospital events from JSON files in the landing volume using Auto Loader (cloudFiles). Creates 4 Bronze streaming tables with explicit schema enforcement and data quality gates.

### Tables created (4)
- `bronze_triage` — ED triage assessments with vitals, demographics, acuity
- `bronze_vitals` — Continuous vital sign monitoring events
- `bronze_adt` — Admission/Discharge/Transfer (ADT) location events
- `bronze_chief_complaints` — Patient chief complaint text

### Key design decisions
- **Explicit StructType schemas** — No schema drift; invalid records dropped at ingest
- **Auto Loader (cloudFiles)** — Incremental file discovery, idempotent, handles late arrivals
- **DQ gates** — `expect_or_drop` on event_id, patient_id, event_ts (non-null)
- **Audit columns** — `_ingest_ts` and `_source_file` on every record for traceability

---

## 02_silver.py — Silver Layer: Cleansed & Enriched Events

### What it does
Transforms raw Bronze events into cleansed, deduplicated, enriched streaming tables with derived columns, quarantine, and SCD2 tracking.

### Tables created (7)
- `silver_triage` — Validated triage events with shock_index, pulse_pressure
- `silver_triage_quarantine` — Rejected records with rejection_reason
- `silver_event_rejections` — All applicable Silver quality reasons and source identity across four retained Bronze streams
- `silver_vitals` — Cleansed vitals with operational_alert_flag
- `silver_adt` — Validated ADT events
- `silver_chief_complaints` — Cleaned complaint text
- `silver_patient_location_history` — SCD2 via AUTO CDC

### Key design decisions
- **Event-ID deduplication** — The live legacy operator preserves its existing checkpoint; the isolated v2 profile uses one-day watermark-bounded deduplication. The watermark does not bound the legacy event-ID state.
- **DQ quarantine** — Triage retains its first-reason payload quarantine; the all-stream view records every applicable Silver quality reason and source identity from retained Bronze.
- **Derived columns** — shock_index = HR/systolic_bp, pulse_pressure = systolic-diastolic
- **Operational demo flag** — TRUE for HR<45 or >130, SpO2<90, systolic BP<85, temperature>39.5, or fall=TRUE. These are synthetic demo thresholds.
- **AUTO CDC SCD2** — Patient-location history tracked using `__START_AT` and `__END_AT`; previous versions are preserved

---

## 03_gold.py — Gold Layer: Analytics-Ready Aggregates

### What it does
Creates business-ready materialized views for dashboards and ML training, with optional Genie use.

### Tables created (5 MVs + 3 notebook tables)
- `gold_patient_360` — Latest snapshot per patient: triage + vitals + complaint + location
- `gold_hospital_command_center` — KPI summary: active, ED, ICU, alerts, avg acuity
- `gold_department_hourly` — Hourly ADT events by department
- `gold_live_alerts` — Patients with active vital-sign alerts
- `gold_triage_training` — ML feature table
- `triage_predictions` (physical table in the split Gold presentation schema) — Batch ML predictions
- `policy_chunks` (physical table in the split Gold presentation schema) — RAG policy documents
- `chief_complaint_categories` (physical table in the split Gold presentation schema) — Complaint categories

### Key design decisions
- **Materialized views** — Auto-refreshed by SDP pipeline
- **Window functions** — latest triage per `patient_id`; latest vitals, complaints and location per `(patient_id, encounter_id)` to prevent mixing data from separate visits. Current live alerts are restricted to the admitted patient's current encounter.
- **Patient 360 assembly** — Joins latest triage + vitals + complaint + location

---

## 00 · Preflight Setup
Creates UC schema `workspace.careflow360`, volume `landing`, and landing directories for each event type. Idempotent with `IF NOT EXISTS`.

## 01 · Generate Sample Data
Generates run-scoped synthetic patient identifiers and append-only ADT, triage, vitals and complaint JSON events for Auto Loader. The scheduled source job config requests a random 50–150 new patients per execution (`num_patients=random`), not a repeated static cohort; the actual count is published through the run manifest and job task values. Each run has an independent immutable manifest. Repairs resume verified staged batches or restore task values after a commit. See the [recovery runbook](REPLAY_RECOVERY.md).

## 02 · Kaggle Normalize (removed)
Kaggle integration was removed from the project; the pipeline runs fully on synthetic data from `01_generate_sample_data`. This section is kept only to preserve historical numbering.

## 03 · Create Views
Creates 20 presentation views (4 bronze, 7 silver, 9 gold — including `triage_model_quality` for historical agreement and `triage_predictions_current` for current-encounter predictions) pointing to pipeline tables, and initializes unseen synthetic complaints as unclassified; notebook 11 provides optional AI category enrichment. Strips layer prefix for clean names. Runs as job task after pipeline refresh.

## 04 · Train Triage ML Model
RandomForest (96 trees, depth 12, up to 2 CPU workers). A deterministic historical-encounter sample is capped at 4,000 rows by default for Free Edition. Evaluation holds out complete patient IDs using GroupShuffleSplit and logs majority-class baselines, accuracy, balanced accuracy and macro-F1. The weekly or bootstrap fit compares on the same holdout, verifies the registered artifact, then promotes. The normal daily path runs inference from the exact Champion version. See [model operations](MODEL_OPERATIONS.md). Insert-only Delta MERGE adds predictions for previously unscored current `(patient_id, encounter_id)` pairs. No fixed accuracy is promised; inspect actual MLflow metrics.

## 05 · Create Policy Documents
6 synthetic policies (ICU escalation, ED surge, bed assignment, discharge, data quality, synthetic data). Chunked for RAG. Delta CDF enabled.

## 06 · Validate
Aggregate checks for required assets, one-row-per-patient grain, acuity ranges and snapshot freshness; in the scheduled job it also requires the current run's new patient IDs to appear in Bronze, Silver, Gold Patient 360 and predictions.

## 07 · AI Functions
The executable notebook uses Free Edition-friendly SQL for KPI aggregates, complaint-keyword grouping and a moving-average baseline; SQL AI functions are optional and are not prerequisites of the scheduled core job.

---

## 09 · Optional model comparison (manual Free Edition notebook)
`09_compare_free_edition_models.py` benchmarks majority-class, Logistic Regression, Random Forest, Extra Trees, and CPU histogram gradient boosting using a deterministic capped sample (2,000 rows by default). Patients are held out **as groups** in train/validation/test, with model selection on validation macro-F1 and a separate final test. A separate inner split of the training patients fits a sigmoid calibrator and compares it with the exact same raw forest; insufficient class support explicitly skips that pair. The notebook logs aggregate Brier, log-loss and calibration-bin evidence, and bounded validation permutation effects for original features. These effects describe model reliance, not causation or individual clinical explanations. It does **not** change the production `Champion` alias, deploy endpoints or add work to the scheduled job. Do not claim one model is superior until its actual workspace metrics and training times have been compared. See [model operations](MODEL_OPERATIONS.md#optional-calibration-and-feature-explanations).

## 10 · Delta maintenance

Runs after validation. Weekly table inspection determines which tables to compact. Lakeflow progress determines whether VACUUM can proceed. See the [recovery runbook](REPLAY_RECOVERY.md).

## Verification scope

- Source pipeline declares **16 materialized/streaming datasets**. The split-schema layout provides layer views, model-monitoring views, and physical Gold tables for intake predictions, vital-revision history, policy chunks and complaint categories.
- As checked on November 3, 2026, the live workspace contained **1,000 unique current patient IDs** and **1,000 current predictions**. (Earlier observation, November 1: 600 patients, 2,800 triage encounters, 5,609 ADT events.) These are historical observations, not perpetual row-count constants.
- The standalone published dashboard is the **CareFlow360 Hospital Operations Dashboard**. See the [dashboard guide](DASHBOARD_GENIE.md) for its export and verification scope.
- Patient growth and the MLflow model's holdout accuracy must be verified **after** the corrected code has actually been deployed to Databricks. GitHub CI passing is not that deployment.

Notebook 11 optionally classifies up to 50 previously unclassified synthetic complaints. The dashboard and core job do not need an AI endpoint.

# CareFlow360 end-to-end verification and output acceptance criteria

> **Current audit boundary (December 14, 2026):** [VALIDATION_REPORT.md](../VALIDATION_REPORT.md) records the independently executed local checks. Dated native results below are historical records, not new workspace verification. Running the live procedures requires explicit runtime/deployment approval and authorized access.

This page distinguishes **offline source checks** from **actual Databricks workspace execution**. A passing GitHub workflow must never be described as an executed Lakeflow pipeline.

## System-under-test

- Seven-task source bundle graph. Generate events → refresh Lakeflow → create presentation views → (create policy docs + train triage model) → validate → maintain Delta tables.
- One serverless Lakeflow ETL pipeline; Bronze, Silver, and Gold.
- Physical outputs in the Gold presentation schema include `triage_predictions`, `policy_chunks`, and `chief_complaint_categories`. The twelve Gold presentation/monitoring views include `triage_model_quality` for historical agreement and `triage_predictions_current` for current encounters.
- Scheduled source DAB job: **02:00 UTC**, `max_concurrent_runs: 1`, triggered refresh (not continuous streaming).
- **Insert-new-patients contract:** `01_generate_sample_data.py` uses a distinct `{{job.run_id}}` per job execution. Patient 360 is a **Lakeflow materialized view**, not a manually merged Delta table: it gains one row per new `patient_id` when the pipeline refreshes, while still showing the latest state for existing patients.
- **Predictions contract.** The scorer inserts previously unscored `(patient_id, encounter_id)` pairs with a Delta MERGE and preserves historical matches. Verify both pair uniqueness and current-encounter coverage.
- Synthetic-only operational dashboard; no clinical use.

## GitHub CI / offline acceptance tests

Run:

```bash
python tests/static_validate.py
python -m unittest discover -s tests -p 'test_*.py' -v
```

Required test categories:

1. Syntax: all Python scripts and individual Databricks Python cells parse; notebook JSON and YAML are valid.
2. Source integrity: the single `src/` tree is the canonical source; the former root/package mirror check was retired when the duplicate Free Edition copy was removed (2026-11-03).
3. Generator outputs: 2 append runs of 50 synthetic patients give 100 distinct triage/patient identifiers, matching chief-complaint counts, admissible acuities, expected ADT types, valid vitals, historical timestamps, and separate manifests.
4. Generator safety. Reset fails, prepared replays publish missing files after checksum verification, and committed retries recover task values. A 1,200-patient, 20-batch replay produces no future-dated ADT events. See the [recovery runbook](REPLAY_RECOVERY.md).
5. Presentation views: 20 views from notebook 03, plus three model-monitoring views, target the correct pipeline source names, with invalid Unity Catalog identifiers rejected.
6. Gold pipeline graph: all table dependencies exist; exactly 16 declared datasets including CDC SCD Type 2.
7. Policy documents: only fabricated synthetic policy chunks with unique IDs; initialization creates a CDF-enabled Delta table when absent and all refreshes MERGE only new or changed chunks with a verified identity, preserving the Delta table's identity and Change Data Feed history.
8. Model algorithm: feature schema and hyperparameters match the notebook; a local scikit-learn model fits and emits valid 1–5 predictions; **GroupShuffleSplit holds out whole patient IDs** with no train/test overlap; a stable-hash, capped sample prevents unbounded pandas collection; logging includes a dummy-classifier baseline and balanced accuracy; eligible historical intake/revision work is collected in bounded batches with priority for the current replay. This does not test the Databricks MLflow registry.
9. Job and outputs. Check seven task keys, unique run IDs, manifest counts across all four streams in Bronze and Silver and for new Gold patients and predictions, correct dependencies, daily 02:00 UTC schedule, single-run concurrency, and incremental refresh.

**Not proven by CI:** actual Databricks SQL parsing and output values for every query; Auto Loader checkpoint behavior; live CDC/SCD2 history; MLflow registration and Champion alias; permissions; production job scheduling; dashboard visual rendering; account compute quota.

**Current-encounter Gold safety:** After the new pipeline code is deployed and refreshed, Patient 360 must never attach a vital timestamp belonging to a different encounter. Run this read-only check; the expected count is zero. Historical patient IDs may legitimately have multiple encounters.

```sql
SELECT COUNT(*) AS inconsistent_current_vitals
FROM workspace.careflow360_gold.patient_360 p
WHERE p.latest_vital_ts IS NOT NULL
  AND NOT EXISTS (
    SELECT 1 FROM workspace.careflow360_silver.vitals v
    WHERE v.patient_id = p.patient_id
      AND v.encounter_id = p.encounter_id
      AND v.event_ts = p.latest_vital_ts
  );
```

**Optional CPU benchmark.** The manual `09_compare_free_edition_models.py` notebook compares Logistic Regression, Random Forest, Extra Trees, histogram gradient boosting, and a dummy baseline on patient-disjoint splits. It reports validation-selected and held-out metrics with CPU time. Champion promotion remains part of the daily Random Forest training notebook.

**Free Edition ML release checks:** The default historical training sample is capped at 4,000 rows and the Random Forest uses 96 trees with at most two parallel workers. Group-held-out metrics are not comparable with historical random-encounter-split accuracy claims. Inspect the real MLflow run for `train_unique_patients`, `test_unique_patients`, `training_sample_capped`, `balanced_accuracy`, `f1_macro`, and `dummy_f1_macro`. There must be no patient overlap between train and test; `f1_macro` should be compared with its dummy baseline. Existing prediction rows retain their original lineage. The scheduled cohort must receive every expected intake prediction. Older pending encounters can drain over bounded batches. Vital revisions have their own event IDs and preserve the separate legacy timestamp rows.

## Required live Databricks output test — existing resources only

The source-bound `ci` job `484367296292508` declares seven tasks. Historical documentation records that scheduled run `944276009678458` started on December 10, 2026 at 02:00 UTC and completed successfully.

### Job history check (2026-11-03)
The November 3 check of `system.lakeflow.job_run_timeline` observed successful recent scheduled and manual runs in the six-task deployment. For historical missing dates and rollout recovery, see the [workspace runbook](DATABRICKS_WORKSPACE_SYNC.md).

Use the existing bound job and pipeline. Back up the original settings and
review the bundle plan against the existing resource IDs before deploying.
Follow [DATABRICKS_WORKSPACE_SYNC.md](DATABRICKS_WORKSPACE_SYNC.md).

### Baseline counts and timestamps

Run **before** a controlled append (queries return aggregates only):

```sql
SELECT COUNT(*) AS patient_rows, COUNT(DISTINCT patient_id) AS unique_patients
FROM workspace.careflow360_gold.patient_360;

SELECT COUNT(*) AS prediction_rows,
       COUNT(DISTINCT STRUCT(patient_id, encounter_id)) AS distinct_pairs
FROM workspace.careflow360_gold.triage_predictions;

SELECT active_patients, ed_patients, icu_patients,
       operational_alert_patients, snapshot_ts
FROM workspace.careflow360_gold.hospital_command_center
ORDER BY snapshot_ts DESC LIMIT 1;
```

Record these results and the exact UTC query time.

### Controlled replay and pipeline run

1. In a test Git folder, run the source `01_generate_sample_data.py` with `num_patients=50`, `num_batches=2`, `reset_events=false`, and a **new unique** `run_id`.
2. Verify its per-run JSON manifest and the expected Bronze JSON event file counts.
3. Run **the existing** serverless pipeline with an incremental refresh, **not full refresh**.
4. Run `03_create_views.py` with explicit catalog/pipeline/presentation schemas, and `05_create_policy_docs.py` with the Gold schema and `policy_table_name=policy_chunks`. Run `04_train_triage_model.py` with `schema=careflow360_gold`, `pipeline_schema=careflow360`, `replay_run_id=<exact run_id>` and the SHA-256 of its exact reviewed Git notebook blob as `model_code_revision`; keep its declared pinned environment. Then run `06_validate.py` with `schema=careflow360`, `landing_volume=landing`, `layout=split`, `max_snapshot_age_hours=36`, `expected_run_id=<exact generated run_id>`, and `expected_new_patients=50`. Validation reads the immutable manifest and checks its event counts for **all four streams in Bronze and Silver**, plus **50 distinct run-scoped patients in Gold Patient 360 and predictions**.
5. Rerun the baseline queries and verify new distinct Patient 360 records increased by 50 if all 50 new patients pass pipeline quality checks; if not, inspect quarantines and data-quality metrics.
6. Check that the Gold snapshot advances. The predictions history grows by one row for each newly scored eligible historical or current encounter. Check current coverage independently of the total history count.

### Post-run query acceptance checks

```sql
SELECT COUNT(*) AS scored_rows,
       COUNT(DISTINCT STRUCT(patient_id, encounter_id)) AS distinct_scored_pairs
FROM workspace.careflow360_gold.triage_predictions;

SELECT COUNT(*) AS missing_current_predictions
FROM workspace.careflow360_gold.patient_360 p
LEFT ANTI JOIN workspace.careflow360_gold.triage_predictions t
  ON p.patient_id = t.patient_id AND p.encounter_id = t.encounter_id;

SELECT COUNT(*) AS training_event_rows,
       COUNT(DISTINCT STRUCT(patient_id, encounter_id)) AS training_encounters,
       COUNT(DISTINCT patient_id) AS historical_patients
FROM workspace.careflow360_gold.triage_training;

SELECT COUNT(*) AS invalid_labels
FROM workspace.careflow360_gold.triage_predictions
WHERE predicted_triage_acuity IS NULL
   OR predicted_triage_acuity NOT BETWEEN 1 AND 5;

SELECT COUNT(*) AS patient_rows,
       COUNT(DISTINCT patient_id) AS unique_patients
FROM workspace.careflow360_gold.patient_360;

SELECT COUNT(*) AS admitted_without_department
FROM workspace.careflow360_gold.patient_360
WHERE is_currently_admitted AND current_department IS NULL;
```

Expected values are zero invalid labels, equality between scored rows and distinct scored pairs, one Patient 360 row per distinct patient, and zero admitted patients without a department. The current replay must have zero missing predictions; older workload can remain during bounded catch-up. Prediction history and training can include multiple encounters per patient.

### Scheduled refresh and dashboard

- Confirm the existing job remains unpaused, is scheduled daily at `0 0 2 * * ?` UTC, and its next two scheduled occurrences actually complete. Historical gaps on October 23–26 and October 31, 2026 were observed previously; their cause was not established.
- Confirm all job tasks and the pipeline refresh report success for each scheduled run, **and** the newest source data timestamp advances.
- Inspect the AI/BI dashboard's **separate** dataset refresh schedule and freshness. Propose any required timing change for approval; verification does not authorize changing it.
- Open the published Hospital Operations dashboard and check visible panels against current SQL results. The Lakeview API check confirms publication, while rendering and KPI accuracy require a workspace review.
- Check snapshot freshness and daily coverage through the Gold outputs and Jobs run history.
- Report timestamps in UTC and identify daily batch analytics as **daily refreshed**, not real-time telemetry.

## Release gate and rollback

Only mark **end-to-end PASS** when the controlled append, pipeline, MLflow outputs, SQL checks, next scheduled runs, and published dashboard visuals all pass in the workspace. Keep prior notebook and job revisions for rollback; never reset Auto Loader files or checkpoints to make tests pass.

Databricks Free Edition is quota-limited, serverless-only and has no service-level agreement. Perfect unattended reliability cannot be guaranteed on that tier.

References:
- https://docs.databricks.com/aws/en/getting-started/free-edition-limitations
- https://docs.databricks.com/aws/en/dev-tools/cli/bundle-commands
- https://docs.databricks.com/aws/en/dev-tools/bundles/migrate-resources

## December 10, 2026 workspace verification

The bound GitHub deployment validated and applied the serverless bootstrap fix. The local repository validation passed all 101 unit tests and the notebook, YAML and replay checks. [GitHub Actions run](https://github.com/ChandraLKaikala/Careflow360/actions/runs/48483362370)

The original run ingested its synthetic batch and persisted 51 new intake predictions. Its first attempt to initialize the vital-revision history failed because the serverless writer rejected `errorifexists`. The repair used SQL Delta CTAS and reran scoring and downstream tasks on the original run. The repaired run terminated successfully with all seven latest task attempts successful. All 20 event-file checksums matched the manifest. Intake row count, keys and recorded provenance survived the retry. [Databricks run and repair history](https://dbc-11dcf304-ed66.cloud.databricks.com/jobs/484367296292508/runs/874622354541110)

| Live check | Observed result |
|---|---|
| Intake provenance | 51 new predictions with Champion v19, one source MLflow run and 51 scoring timestamps. The 2,451 pre-migration predictions still had unknown lineage. |
| Vital revisions | 2,402 rows, 2,402 distinct patient/encounter/vital-time keys and 2,402 scoring timestamps. All referenced v19 and its source run. |
| Feature monitoring | Each of the four monitored features had 51 scored samples in the recent window and zero in the earlier reference window. A standardized shift requires populated windows and a nonzero reference standard deviation. |
| Synthetic operational views | Six departments, 340 configured beds, 144 admitted encounters, 130 occupied beds, and 130 beds in the next-day persistence forecast. The journey view returned 4,602 encounters with 2,200 completed stays and zero negative completed durations. |
| Existing Hospital Operations dashboard | Nine dataset aggregate queries succeeded. The existing dashboard was republished at 05:58:14 UTC using the same SQL warehouse and credential-sharing setting. |

This run exercised daily inference with the existing Champion. The controlled offline alias tests exercised exact-artifact prediction verification and rejection. A new promotion and forecast accuracy were outside this runtime check.

## Historical scoring migration baseline

On December 10, 2026, before the historical intake fix, a read-only comparison found 4,685 distinct eligible Silver encounters and 2,585 stored encounter predictions. The previously current-only drain omitted 2,100 eligible historical encounters. The regression fixture exercises two encounters for a returning patient under a one-row budget. The first remains eligible after the current view switches to the second. See [model operations](MODEL_OPERATIONS.md) for the measured independent cohort results.

### Deployed historical intake and revision drain

The live bundle deployment retained job `484367296292508` and pipeline `dde7c33b-8715-4666-8f6b-ad2af0848966`. The managed refresh preserved its existing checkpoint. During the full job, the Bronze plausible-event checks passed for 50 triage events, 225 vital events, 109 ADT events and 50 complaints. ADT's tracked source-file count increased from 155 to 160 for this batch. The project retained its existing production checkpoint while separately testing the proposed bounded-state design. [GitHub deployment](https://github.com/ChandraLKaikala/Careflow360/actions/runs/48496736908) · [Full Databricks run](https://dbc-11dcf304-ed66.cloud.databricks.com/jobs/484367296292508/runs/414985665825775)

The scoring task added the 2,100 previously superseded historical encounters and 50 new intakes using Champion v19. All 4,735 eligible historical encounters had predictions, including all current-view encounters. For all 2,150 newly timestamped rows, the feature time matched the canonical Silver intake event exactly. The 2,451 legacy predictions still had unknown model lineage. The 134 rows produced by the previous writer retained their existing v19 lineage and unknown feature observation time.

The first bounded vital pass processed 8,000 identifiable events and reported exactly 6,497 deferred across the 22,497 eligible Bronze revisions. Twelve numeric feature monitors executed and all twelve lacked a sufficient seven-day/three-week comparison. Class-share monitoring produced all five synthetic classes. The occupancy ledger recorded the first six department observations and six as-issued next-day persistence forecasts. No matched future actuals were available.

The existing Hospital Operations dashboard was republished with the same warehouse and credential-sharing setting. All ten dataset aggregation queries succeeded. The additional chart identifies Champion v19's independent synthetic cohort separately from operational agreement. [Published dashboard](https://dbc-11dcf304-ed66.cloud.databricks.com/dashboardsv3/01f1d736e970117691b85864cd342c10/published)

All seven full-job tasks succeeded in 430 seconds. Independent warehouse checks matched the manifest across all ten Bronze, Silver and Gold outputs. The lifecycle check found zero violations across the 50 generated encounters. The separate maintenance inspection reviewed flow completion and unsettled file-commit telemetry. It performed no VACUUM. Local validation passed the static contracts and 113 tests on the combined release.

A scoring-only continuation reused the deployed notebook with `training_mode=inference`. It drained all 6,497 remaining eligible revisions and generated no events. The warehouse then contained exactly 22,497 event-keyed predictions with 22,497 distinct revision keys and zero eligible revisions missing. Both the historical and current intake backlogs remained zero. Champion v19 stayed in place. [Controlled inference run](https://dbc-11dcf304-ed66.cloud.databricks.com/jobs/runs/782239317982543)

### Maintenance replay safety hardening (source change)

Maintenance refuses ambiguous latest pipeline update evidence; counts only unique latest completed flow statuses at or before the current time; treats unknown ingestion state as unsettled; rejects invalid Delta file metadata and impossible landing counters; and requires complete four-stream inventory. The retention gate is refreshed immediately before each VACUUM, including after compaction. This reduces stale-evidence risk but is not an account-wide writer lock. Existing explicit consumer-retention approval and 168-hour retention remain mandatory. The offline regression tests exercise malformed metadata and changed evidence; live isolated acceptance remains required.

The scheduled bed-collision validator returns one aggregate row from SQL. A bed conflict involving a new-era synthetic patient fails validation. Legacy-only conflicts produce a warning, with counts of affected beds and patients.

# CareFlow360 Changelog

## Unreleased

- Pin Databricks CLI 1.32.0 for bundle deployments and require plan version 3. Block ID changes at both resource and field level. No retention settings change.

- Verify the protected CDC history fetch time and source count before publication, including first install.

- Reject negative metrics and unfinished weeks before CDC history publication. Keep invalid coverage percentages out of the history dashboard.

- Keep the latest public CDC reporting week when a later fetch omits it. Distinguish snapshot origin from polling time on the capacity dashboard.

- Exclude contradictory issue keys and impossible forecast values from the prospective occupancy evaluation.
- Withhold truncated census results and reject whitespace-padded identifiers in the optional aggregate App.

- Block VACUUM when concurrent Lakeflow progress contradicts the latest completion.
- Reconcile single-chunk warehouse byte counts and accept empty external-link metadata.

- Align the usage dashboard with native Git folder formatting. Reject partial timestamps, sub-microsecond event times and invalid acuity predictions before synthetic revision comparisons. Verify both Champion and version readiness before and after the benchmark.

- Check public response lengths and polling deadlines, reject staged symlinks and upload only verified hospital history bytes.
- Reject conflicting deployment bindings, incomplete API results, notification and execution policy changes, and impossible scheduled run durations.
- Check live alert patient identities and flags before grouping. Isolate malformed dashboard records, retry invalid cached sections and avoid stale snapshot age overflow.
- Check current CDC occupancy before rounding. Verify staged fields, numeric types, UTC receipts and historical metadata identities before accepting refresh evidence.

- Bound schedule history to eight UTC days, reject invalid run evidence and suppress ambiguous latest-run identities.
- Require a READY alias readback, a numeric registered version and valid probability evidence for triage promotion. Refresh the notebook source digest.
- Check benchmark source identity, isolated replay inventory and experiment paths. Use signed arithmetic for ordinal changes.
- Reconcile repeated intake evidence and model lineage across paired revisions. Reject impossible partial event histories, malformed offsets and invalid confidence inputs.

- Check scheduled CDC snapshot and history files against the original GitHub fetch outputs before publishing.

- Defer App OAuth discovery, separate worker probes from data reads and evict invalid aggregate schemas from the cache.

- Serve the optional aggregate command center with Flask and Gunicorn. This removes the Streamlit dependency on affected Pillow builds. Recheck dashboard rendering and permissions before deploying the separate App.
- Reconcile staged CDC coverage and source attribution before publication.

- Validate inline SQL projection order and chunk metadata before accepting CDC refresh evidence.

- Reject incomplete CDC reporting windows, malformed numeric fields and unexpected history key loss. Reject invalid App timezone offsets before pandas can normalize them.

- Load the comparable CDC NHSN hospital history from November 2024 into a separate public history table, with both revised and initially published figures.

- Add independent CDC NHSN weekly hospital reporting, guarded public refresh and a capacity dashboard draft.

- Withhold the App snapshot and census when alert patients or combined ED and ICU patients exceed active admissions. Other aggregate charts remain available.

- Require a committed receipt for every visible landing file before VACUUM, including files without a lowercase `.json` suffix.

- Match AWS Auto Loader receipt keys to the registered managed volume for ingestion and weekly maintenance. Keep unverified, duplicate and incomplete receipts ineligible for cleanup.

- Pin both Lakeflow update IDs for cleanup. A missing, padded or ambiguous prior completion blocks VACUUM instead of exposing an older success.

- Match the retrospective census to Gold by excluding blank triage and ADT identifiers before ranking events.

- Block VACUUM when newer invalid Lakeflow progress obscures a completion, a prior success lacks an update ID, or an Auto Loader receipt has a future commit time.

- Update the optional App to use Streamlit’s supported stretch width and add offline checks for cache refresh and partial dashboard failures.

- Separate scored intake encounters from confirmed insertions. Reject contradictory Delta receipts and changed intake history before publishing completion counts.

- Recheck Lakeflow progress after the landing scans and stop remaining VACUUM operations if the approved update or retention evidence changes.
- Keep completed Lakeflow statuses visible when executor timing records arrive later. Unrecognized records and ambiguous latest statuses still prevent cleanup.
- Skip VACUUM when the prior completed update is at least 168 hours old, even if the interval between updates is shorter. Recheck both ages after compaction.

- Record the verified triage model version before the promotion decision. Recover interrupted promotion tags only against the same READY Champion and saved verification cohort. Treat identical or empty patient cohort digests as unknown split evidence.

- Require format 4 bounded-state verification receipts with distinct eligible ADT counts and full CDC sequence intervals. Regenerate both verification receipts before preparing a migration. Existing pipeline and checkpoint settings are unchanged.
- Assign patients consistently across new triage fits and record the incumbent partition evidence. Existing promotion gates and previously saved replay artifacts remain in use.
- Reconcile event-keyed vital history after scoring. Investigate conflicting writes before retrying and preserve prior commits.

## 2026-12-14 — Source audit and safe offline corrections

- Required cross-stream rejection evidence in acceptance while permitting a valid empty rejection dataset.
- Corrected empty-census Gold counts, dashboard encounter counts, Genie active-alert aggregation and join metadata.
- Repaired legacy upgrade provenance parameters and exact model notebook source verification without changing the bound deployment.
- Corrected the isolated quickstart, asset counts, notebook/presentation descriptions and unsupported clinical, RAG and live-verification claims.
- Added generated regression checks and the audit/validation/safety/rollback reports. Native Databricks verification remained blocked; no deployment, schedule, checkpoint, alias, data or permission change was performed.

Entries below are dated history. Earlier resource states, counts and outcomes are not current verification; see [FINAL_ACCEPTANCE_REPORT.md](FINAL_ACCEPTANCE_REPORT.md).

## December 10, 2026 — Genie prediction comparisons

Versioned the live hospital operations Genie configuration, aligned its joins with the encounter keys used for model scoring, and updated the benchmark SQL to use the deployed Gold schema.

## [Unreleased]

- Check full holdout evidence and five-class artifact predictions before Champion promotion. Bind newly saved verification payloads to the training run and source digest while preserving valid legacy replay.

- Validate Champion identity and all intake and vital prediction rows before batch publication. Reject malformed class or probability outputs without altering previous predictions.

- Withhold disputed department census charts and distinguish pre-existing vital history, scored revisions and confirmed inserts.

- Reject Bronze/Silver payload and provenance substitutions even when generated event IDs and counts still agree.

- Guard optional synthetic complaint updates against duplicate keys appearing during inference and report confirmed updates separately from outstanding work.

- Reconcile matching MLflow training attempts before refitting or resuming registration.

- Retain source intake event IDs and distinguish event time from input ingestion time for new intake and revised-vital predictions.

- Stop model bootstrap on ambiguous registry validation errors mentioning Champion.

- Require distinct valid department-day observations for occupancy forecast baselines and guard forecast capture across UTC midnight.
- Evaluate the two prospective occupancy alternatives only on a predeclared, completed UTC window with matching persistence observations.

- Record the evaluated Champion in the MLflow training run and recheck its identity before a retried promotion can change the alias.

- Add a same-model sensitivity report for event-keyed vital revisions and record the first production run with complete intake and revision job-run provenance.

- Compare the full isolated bounded-state Silver and Gold graph with production outputs and test a rejected checkpoint migration without changing the original checkpoint.

- Use the model notebook content digest for training manifests so unrelated Git commits preserve model identity.

- Record the Databricks scoring job run on new intake and revised-vital predictions. Document the workspace restriction on reading pending model artifacts.

- Match maintenance receipts to full configured landing paths so foreign receipts cannot clear a backlog and distinct nested filenames remain independently verifiable.

- Add an explicit recovery-only path for a single committed replay’s abandoned staging directory.

- Recheck consumer metadata and direct grants before writing a reversible cutover preparation artifact.

- Enforce generated ADT time and department transitions in scheduled cohort validation.

- Protect all nine checkpoint-owned streams against a Lakeflow full refresh. Document the separate scheduled file budget and the isolated migration procedure.

- Lock App dependencies and run generated Delta install, migration, and rollback checks in CI.

- Bound the daily CareFlow360 job and task durations and verify the active deadlines after deployment.

- Add serverless notebook compatibility tests and credential and dependency scans to release validation.

- Preview the bound CI plan with an authenticated, read-only GitHub Actions run and test release safeguards for installation, migration, repair, and rollback.

- Recover prepared or committed replay runs with the original job run ID, skip unchanged policy writes, and gate weekly Delta maintenance on file count and Lakeflow update history.

- Document the bound seven-task deployment, published Hospital Operations dashboard, aggregate verification queries, and manual deployment fallback. Add same-change documentation guidance.

## [2026-12-10] - Bound Deployment and Replay Reliability

- Use the existing `ci` job and Lakeflow pipeline. The December 10 scheduled run completed successfully.
- Bound the occupied-bed query's event scan to its active window and check storage operation results before marking replay complete.
- Track the standalone Hospital Operations dashboard definition in `dashboards/`.

## November 2026 maintenance and deployment notes

- **Deploy guard in code, not just docs:** `databricks.yml` now carries a DEPLOY GUARD comment naming the live job (`CareFlow360 Daily Incremental Pipeline`, 484367296292508) and pipeline (`dde7c33b-8715-4666-8f6b-ad2af0848966`) and forbidding an unbound `databricks bundle deploy`. At the time, live job changes used notebook 08 in dry-run mode first. A new `tests/test_deployment_readiness_contract.py` guard class asserts the guard text, the job/pipeline names, and the runbook cross-reference.
- **Free target:** `databricks.yml` gains a `free` target mirroring `dev` (mode: development), for parity with the Retail bundle.
- **Schedule stagger documented:** `docs/DATABRICKS_WORKSPACE_SYNC.md` now states the 02:00 UTC run is the only live schedule across the three projects (JohnSnow/Retail paused) and the 4-of-5 concurrent-task worst case.
- **Stale SQL labelled, not rewritten:** `sql/00_setup.sql` and `sql/validation.sql` are quickstart-only files for the single-schema `careflow360_dev` layout, not the DAB split layout; headers now say so and point at notebook 06_validate for the DAB layout.
- **New maintenance task:** `sql/maintenance.sql` + `src/notebooks/10_maintenance.py` run OPTIMIZE + `VACUUM RETAIN 168 HOURS` (never a DAYS interval — Databricks VACUUM only accepts a HOURS interval) on 12 owned Delta-backed tables: 9 SDP streaming tables in the pipeline working schema and 3 physical gold tables (`triage_predictions`, `policy_chunks`, `chief_complaint_categories`). Materialized views are excluded — they are recomputed by the pipeline refresh and are pipeline-managed. Added as the 7th sequential task in `resources/03_jobs.yml`, after `validate_project`.
- **Guarded live upgrade:** `src/notebooks/08_upgrade_existing_daily_job.py` now plans a 7-task job (accepts live 4/6/7-task jobs, idempotent) and checks `10_maintenance.py` markers in dry-run mode. This was the guarded update path before bundle adoption.
- **Tests:** new `tests/test_maintenance_contract.py` (SQL/notebook/job/upgrader contracts, 12+12 statements, RETAIN 168 HOURS); `test_end_to_end_contracts` and `test_live_job_upgrade_plan` updated for 7 tasks.
- **Dashboard:** the Command Center export was pending at the time of this maintenance review.

## [2026-11-03] - External P0-P1 Audit Fixes: Champion Guard, Coverage Check, Current View

- **Champion-comparison release policy (P0/P1):** `04_train_triage_model` no longer unconditionally promotes a newly registered model to `Champion`. It fetches the prior Champion's macro-F1, promotes the candidate only if it meets or beats the incumbent, and otherwise leaves the alias unchanged with a warning.
- **Prediction coverage check (P0):** `06_validate` now verifies every current Patient 360 patient has at least one prediction row (append-only semantics - a stored prediction may reflect a previous encounter), using bounded existence probes instead of full-table scans.
- **New `triage_predictions_current` view (P0):** `03_create_views` now creates a current-encounter predictions view in the Gold presentation schema; `triage_model_quality`'s comment clarifies its historical/in-sample nature. Presentation-view count is now **17** (4 bronze, 6 silver, 7 gold).
- **Ripple doc updates:** all assets referencing "16 presentation views" were updated to 17 across README, docs (DASHBOARD_GENIE, EVERY_NOTEBOOK_EXPLAINED, END_TO_END_VERIFICATION, FREE_EDITION_NOTEBOOK_AUDIT, SUMMARY_EACH_STEP, QUICKSTART) and the four presentation notebooks.
- **Dashboard factual corrections:** canonical **Command Center** = 3 pages, 29 widgets, 18 datasets; companion **Operations Dashboard** = 1 page, 14 widgets, 6 datasets. README architecture diagram updated to 7 gold views + 3 physical tables; deployment notice updated to the verified in-place Nov 3 upgrade (zero failed/timed-out/canceled/skipped runs in `system.lakeflow.job_run_timeline`).
- **Docs:** END_TO_END_VERIFICATION gained a job-history check section; presentation notebooks' component-status tables, growth trajectory, gold-layer inventory and ML/dashboard claims were refreshed to Nov 3 facts (1,000 current patients, guarded Champion promotion, insert-only scoring).

## [2026-11-03] - Repository Cleanup: Single Canonical Source Tree

- **Removed the duplicated `CareFlow360_Databricks_Free_Edition/` folder** (60 tracked files): its `core/` tree mirrored the root `src/`, `resources/` and `docs/` copies, and it carried template boilerplate (`UPLOAD_FIRST.txt`, `BUILD_INFO.txt`, `SETUP_COMMANDS.md`, `KAGGLE_DATA.md.bak`) plus four unused extension stubs (`genie`, `ai_search`, `model_serving`, `lakebase`) for features that are not available on Databricks Free Edition and were never deployed. All history remains recoverable via Git.
- **Salvaged the genuinely useful unique content to the root:** `LICENSE`, `QUICKSTART.md`, `.gitignore`, `tests/static_validate.py` (CI runs it), `core/sql/` → `sql/`, the Streamlit command center → `extensions/app/`, and five project-relevant docs (`ARCHITECTURE`, `TROUBLESHOOTING`, `INTERVIEW_TALK_TRACK`, `FREE_EDITION_SCOPE`, `DASHBOARD_GENIE`) → `docs/`.
- **CI + tests updated for the new layout:** the mirror-equality checks in `static_validate.py` and five test files were retired; extension/SQL/app paths now point at `extensions/app` and `sql/`. CI runs `python tests/static_validate.py` directly.
- **Fixed a latent CI-breaking bug:** `static_validate.py` still required `num_patients: "100"` in the DAB job (it would have failed since the random-volume change); it now requires `num_patients: "random"`.
- **Fixed a second latent CI bug:** `src/notebooks/03_create_views.py` (both repo and live workspace copies) had lost its `# Databricks notebook source` header during the analytics-views update; header restored.
- **Docs sweep:** README daily-pipeline section rewritten for the random 50-150 volume and current live status (six tasks, 1,000 patients, insert-only); README File Structure reflects the final layout; QUICKSTART paths updated (`src/notebooks`, `sql/`, no `cd core`, no ZIP-import reference) and its Genie/model-serving/lakebase/ai-search extension list replaced with the Streamlit app; `DASHBOARD_GENIE`, `DATABRICKS_WORKSPACE_SYNC`, `END_TO_END_VERIFICATION` (16 views), `FREE_EDITION_NOTEBOOK_AUDIT` and the app README no longer reference removed paths.
- **Validation:** full offline suite green (56 passed) and `static_validate.py` passes on the cleaned tree. Live job 484367296292508, pipeline dde7c33b and the workspace folders were not modified by this cleanup (only the duplicated mirror copy inside the Git folder was removed).

## [2026-11-03] - Random Daily Patient Volume and Full-Stack Consistency Sweep

- **Requirement change:** the scheduled generator now runs with `num_patients: "random"` — notebook 01 resolves it to a random 50-150 patients per run (inside the unchanged 50-2000 guard) and publishes the actual count through the run manifest and job task values. Notebook 06 and notebook 08's post-upgrade verification now validate the run's actual inserted count instead of assuming a fixed +100.
- Live job 484367296292508 ("CareFlow360 Daily Incremental Pipeline") upgraded in place to six tasks; every task description now matches its real purpose (no more copy-pasted "presentation views" descriptions).
- Notebook 03 now also maintains two dashboard-backed gold analytics assets: `careflow360_gold.triage_model_quality` (predicted-vs-actual acuity view, pure SQL so no per-run AI cost) and `careflow360_gold.chief_complaint_categories` (ai_classify table, built once on demand to protect Free Edition AI-function quota). Both source copies (canonical and DAB mirror) are back in sync with the live notebook, including identifier validation.
- Pipeline layer docstrings no longer reference the retired `careflow360_dab` working schema (live schema is `careflow360`).
- DAB `03_jobs.yml`, contract tests (`test_end_to_end_contracts`, `test_incremental_insert_contract`) and QUICKSTART now assert/document the random daily volume; the stale "+100/day" table comment on `careflow360_gold.triage_predictions` was corrected.
- **No new Databricks resources were created by these changes:** the insert-only contract, 02:00 UTC schedule, pipeline wiring and schema layout are unchanged.

## [2026-11-01] - Free Edition Notebook and ML Audit

- Reviewed all nine canonical Databricks notebooks, packaged notebook cell, mirrored sources, pipeline layers and job wiring; recorded findings in [Free Edition Notebook Audit](docs/FREE_EDITION_NOTEBOOK_AUDIT.md).
- Capped one synthetic replay at 2,000 patients/50 batches and rejected non-finite pacing parameters without changing scheduled 100-patient defaults.
- Reduced validation full-table scans to bounded presence checks while preserving exact ten-layer per-run row count validation and adding stricter KPI freshness checks.
- Bounded driver ML samples to 4,000 projected feature rows and required held-out macro-F1 above the dummy baseline before a retrained model is registered/promoted.
- Reused the fitted model for incremental predictions; extended the manual CPU comparison with Extra Trees and held-out dummy metrics.
- Corrected stale Free Edition/Kaggle documentation and removed redundant aggregate sorting.
- **No Databricks workspace deployment, Spark streaming checkpoint migration, or live MLflow run was performed by these GitHub changes.**


## [2026-11-01] - Optional Command Center Quality and Performance

- Added offline-tested app resource validation (three-part UC identifiers, SQL warehouse ID, HTTPS host).
- Reworked the Streamlit dashboard with cached, time-bounded aggregate SQL, manual refresh, clearer freshness warnings and trend charts.
- Isolated section-level query errors, retained diagnostic details in protected logs and added regression tests.
- Documented cache duration, result limits, installation prerequisites and synthetic-only restrictions.
- **Source changes only:** no Databricks App deployment or live end-to-end validation is implied.


## [2026-10-03] - Daily Incremental Pipeline & Project Optimization

### 🎯 Major Changes

#### 1. Daily Incremental Data Generation Job
- **Created**: Automated daily job for continuous data growth
- **Job ID**: 484367296292508
- **Schedule**: Daily at 2:00 AM UTC
- **Purpose**: Generates 100 new patients daily across all layers

**Job Workflow:**
1. Generate 100 new patients → landing zone
2. Refresh pipeline → bronze/silver/gold
3. Update presentation views
4. Retrain ML model with updated dataset

**Growth Projection:**
- Day 0: 600 patients (baseline)
- Week 1: 1,300 patients
- Month 1: 3,600 patients  
- Month 3: 9,600 patients

#### 2. Removed Optional Kaggle Integration
- **Removed**: `src/notebooks/02_kaggle_normalize.py`
- **Reason**: Optional feature not required for core functionality
- **Impact**: Project runs 100% standalone with synthetic data
- **Updated**: `docs/KAGGLE_DATA.md` to document removal

### 📊 Data Growth Across Layers

**16 out of 17 tables grow daily:**

**Bronze Layer (4 tables)** - All grow ✅
- triage: +100/day
- vitals: +~340/day
- adt: +~230/day
- chief_complaints: +100/day

**Silver Layer (6 tables)** - 5 grow, 1 conditional ✅
- triage, vitals, adt, chief_complaints, patient_location_history grow
- triage_quarantine: Only grows if data quality issues

**Gold Layer (7 tables)** - 6 grow, 1 static ✅
- patient_360, department_hourly, live_alerts, triage_training grow
- triage_predictions: Retrains daily with new data
- hospital_command_center: Recalculates (always 1 row)
- policy_chunks: Static reference documents (6 rows)

### 🔧 Technical Details

**Data Generation Parameters:**
```python
num_patients: 100      # New patients per day
num_batches: 2         # Distribution batches
reset_events: false    # Append mode (critical!)
```

**Pipeline Behavior:**
- Incremental refresh (not full refresh)
- Auto Loader detects new landing zone files
- Delta tables merge/append automatically

### 📝 Current State

**Total Tables**: 17 (4 bronze + 6 silver + 7 gold)
**Current Patient Count**: 600 → Growing to 700 after first run
**Pipeline Status**: IDLE (ready for daily runs)
**Job Status**: ACTIVE (scheduled)

### 🎓 Portfolio Impact

This update demonstrates:
- ✅ Automated data pipeline orchestration
- ✅ Incremental ETL patterns
- ✅ ML model retraining with growing datasets
- ✅ Production-ready scheduling
- ✅ Self-contained synthetic data generation

### 🔗 References

- **Job Dashboard**: #job-484367296292508
- **Pipeline**: CareFlow360_DAB_Pipeline (dde7c33b-8715-4666-8f6b-ad2af0848966)
- **Documentation**: See `docs/` folder for architecture details

---

## Previous Updates

See git history for earlier changes.

### Historical encounter coverage and model checks (December 10, 2026)

Use durable Silver intake keys for bounded scoring, preserve feature timestamps, pin the Champion-compatible scikit-learn release, and verify probability outputs and alias readback. Add repeatable synthetic scenario evaluation, version-specific prediction distributions and observed daily occupancy with as-issued forecasts.

### Isolated acceptance verification

Bounded SQL readbacks reject conflicting shape, timing, pagination and numeric evidence. CLI responses and receipt files share strict JSON decoding. Live pipeline settings are unchanged.

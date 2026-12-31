# CareFlow360 — Hospital capacity and operations analytics

The [project usage dashboard](docs/PROJECT_RUN_CONSUMPTION.md) reports attributed DBUs for all three jobs. Synthetic vital comparisons require complete timestamps and five-class intake predictions.

**Public hospital reporting** analyzes observed CDC NHSN weekly bed capacity, occupancy and respiratory admissions by jurisdiction. The historical series begins November 9, 2024 and preserves both revised figures and figures as initially released. The current window requires complete weekly geography coverage through the latest available Saturday. Its publisher validates the staged metric types and leaves out-of-range occupancy and coverage unavailable before computing weekly changes. Historical refreshes stop if previously ingested keys disappear. [Public-data guide and inline SQL checks](public_data/README.md) · [Historical data guide](public_data/HISTORY.md)

- Revised CDC NHSN series with subsequent corrections and backfill. [Dataset ua7e-t2fy](https://data.cdc.gov/d/ua7e-t2fy) · [JSON API](https://data.cdc.gov/resource/ua7e-t2fy.json)
- Historical CDC NHSN series as first published for each week. [Dataset rhwp-grxi](https://data.cdc.gov/d/rhwp-grxi) · [JSON API](https://data.cdc.gov/resource/rhwp-grxi.json)

CareFlow360 demonstrates how to turn generated hospital events into a governed lakehouse, operational dashboards and a reproducible triage classification experiment on Databricks. Its scheduled workload performs a **daily triggered refresh**, followed by bounded batch scoring. The data and labels are synthetic; this is not a clinically validated monitoring or decision-support system.

**Existing deployment:** the bound `ci` target declares job `484367296292508`, pipeline `dde7c33b-8715-4666-8f6b-ad2af0848966` and a daily **02:00 UTC** schedule. Preserve these bindings. `dev` and `free` are separate, paused targets. The [workspace runbook](docs/DATABRICKS_WORKSPACE_SYNC.md) explains how to update existing resources without creating duplicates.

The schedule report checks eight elapsed UTC days of history and leaves ambiguous latest runs unidentified. The [model runbook](docs/MODEL_OPERATIONS.md) describes the registry readback, benchmark and paired-evaluation checks.

**Verification:** the [December 14, 2026 audit](FULL_REPOSITORY_AUDIT.md) independently checks source and local generated-data behavior. Workspace access was unavailable during that audit. Earlier run IDs, row counts, dashboard publications and model versions in the documentation remain dated historical records, not current runtime acceptance. See the [validation report](VALIDATION_REPORT.md) and [final acceptance report](FINAL_ACCEPTANCE_REPORT.md).

**Current remaining-work status:** the [requirement reconciliation](docs/audit/2026-12-14/issue-requirements-reconciliation.json) accounts for all 61 Care entries in the cross-project tracker. The latest repository corrections strengthen release environment comparison, schedule-metadata handling and the inactive bounded-state lifecycle's active-run/repair checks. Source-level evidence is separate from native migration acceptance: the existing legacy profile remains active, and no deployment or consumer cutover was performed. See the [current acceptance classifications](FINAL_ACCEPTANCE_REPORT.md#current-acceptance-classification).

## What the project does

The generator publishes immutable, run-scoped JSON batches for triage, vital signs, admission/discharge/transfer events and complaints. Lakeflow Spark Declarative Pipelines incrementally ingest those files, validate and deduplicate events, retain rejection evidence and build operational aggregates. Presentation views expose stable names and explicit grains. A Random Forest model predicts the generator's synthetic acuity classes and records the model and source event used for each prediction. Dashboards, optional Genie configuration and a separate Flask app consume curated data.

This demonstrates incremental processing, event history, data-quality investigation, reproducible model releases and source-to-consumer reconciliation. Synthetic performance and alert thresholds do not establish medical validity or hospital business benefit.

## Architecture and lineage

```mermaid
flowchart TD
    A["Generator and immutable run manifest"] --> B["Volume: four JSON event streams"]
    B --> C["Bronze: explicit schemas and ingestion metadata"]
    C --> D["Silver: accepted events, rejections and CDC history"]
    C --> E["Gold: late-event ADT reconciliation"]
    D --> E
    E --> F["Presentation views and occupancy ledgers"]
    D --> G["Canonical encounter intake and MLflow"]
    C --> G
    G --> H["Intake and vital-revision predictions"]
    F --> I["Dashboard, optional Genie and app"]
    H --> I
```

The source declares **16 pipeline datasets: nine streaming tables and seven materialized views**. The split-schema bundle also declares **23 unique presentation/monitoring views** and **seven notebook-managed physical Gold tables**. These are source counts, not a claim about the currently deployed workspace. The [data dictionary](docs/DATA_DICTIONARY.md) distinguishes layers, identities and grains.

| Component | What and why | How it runs |
| --- | --- | --- |
| Generator | Repeatable synthetic populations and source evidence | Run ID, validated count, immutable staged files and manifest, append-only landing publication |
| Bronze | Four typed event streams and arrival provenance | Auto Loader; `_ingest_ts` and `_source_file`; invalid required keys/times are dropped with expectation evidence |
| Silver | Accepted events, quarantine, rejection evidence and location history | Four event streams, two rejection materialized views and one checkpoint-owned AUTO CDC table |
| Gold pipeline | Patient snapshot, command-center counts, hourly flow, synthetic alerts and event-grain features | Five materialized views refreshed by the triggered pipeline |
| Presentation | Stable consumer views and occupancy evidence | Notebook 03 creates 20 views; notebook 04 adds three monitoring views |
| ML | Predict synthetic acuity classes 1–5 and preserve scoring lineage | Weekly/bootstrap fit, approved model-version inference, bounded historical backlog drain |
| Policy documents | Six fabricated policies prepared as traceable chunks | Delta upsert with Change Data Feed; no implemented vector retrieval/generation service |
| Consumers | Explore aggregate operational data | Independently managed dashboard; optional Genie and separate app deployment |

## Daily workflow

The seven tasks remain:

1. Generate new synthetic events.
2. Refresh the existing pipeline incrementally, with `full_refresh: false`.
3. Create presentation views and update occupancy evidence.
4. Train or reuse the triage model and score eligible encounters.
5. Prepare policy chunks, in parallel with the model task.
6. Validate required assets, manifests, Bronze/Silver event identities and original payloads, patient growth and predictions.
7. Run guarded Delta maintenance.

The job allows one concurrent run. Scheduled generation chooses **50–150 patients**, records the resolved count, and reuses the original files and population on repair. Manual generation supports 50–2,000 patients and at most 50 batches. A committed replay is not regenerated under the same run ID. The [recovery guide](docs/REPLAY_RECOVERY.md) explains staging, lost acknowledgements and repair.

A direct managed-pipeline update can drain multiple Auto Loader microbatches. Its file-per-microbatch setting does not impose a hard total recovery bound. The [accumulated-backlog procedure](docs/REPLAY_RECOVERY.md#accumulated-managed-pipeline-backlog-c06) requires a separately approved, supervised incremental attempt with checkpoint preservation and explicit reconciliation.

Nine checkpoint-owned streaming tables prohibit full refresh. The legacy deduplication state can grow: a one-day event-time watermark with event-ID-only `dropDuplicates` does not prove bounded state. A separate bounded-state candidate requires an approved isolated migration; existing checkpoints must remain intact. The read-only verifier requires one location interval per distinct eligible ADT event and checks the complete start and end sequence keys, including ties.

The [state recovery runbook](docs/REPLAY_RECOVERY.md#opt-in-native-acceptance-and-persistent-lifecycle) includes receipt/consumer-route safeguards, generated eviction/replay/downstream fixtures, an opt-in existing-resource native acceptance runner, and a concrete persistent seven-task lifecycle with exact job/view inverses. The inactive proposal retains original Bronze ingestion, refreshes the isolated candidate through the existing presentation task, preserves consumer routes and original Bronze-vital model history, and disables the retained maintenance task so compaction cannot advance frozen legacy versions. Local checks pass; the active profile is unchanged. Native execution and cutover still require approved access, quota capacity, exact deployed-source evidence and consumer/rollback acceptance.

## Triage model and evaluation

The implemented algorithm is `RandomForestClassifier` with **96 trees**, depth **12**, minimum leaf size **2**, balanced class weights and at most **two CPU workers**. Preprocessing is fitted inside the scikit-learn pipeline. Training selects the earliest valid Silver intake per patient/encounter visible by the processing cutoff, then deterministically caps the sample at 4,000 rows.

New fits assign each patient to training or holdout with a stable SHA-256 partition, so adding or removing other patients cannot change that assignment. The notebook records accuracy, balanced accuracy, macro-F1, per-class support/recall and majority-class baseline metrics. A candidate needs at least 20 held-out observations per class, must pass baseline gates, and is compared with the incumbent on the same holdout. Promotion requires a decision-metric improvement without regression in the other decision metric and bounded per-class recall regression. Ties retain the incumbent. For a legacy incumbent, prior training overlap remains unknown. Matching partition evidence describes the synthetic release comparison and provides no clinical validation.

If promotion tracking stops after the alias update and leaves a partial promotion receipt, retry the original release. The notebook verifies the original held-out predictions against the same READY Champion before completing those tags. A changed alias requires [operator reconciliation](docs/MODEL_OPERATIONS.md).

MLflow records the notebook source SHA-256 and pinned environment. Registration verifies the saved artifact’s feature order, predicted classes and five-class probability outputs before changing `Champion`. Recovery checks the entire held-out sample and the incumbent identity. New verification receipts also bind the saved inputs and outputs to the source revision, training manifest and run ID with SHA-256. The job's single-writer setting matters because the alias API is not a general compare-and-swap lock for independent external writers.

Daily inference requires a READY Champion with a numeric version and source run ID. Each intake and vital batch must pass probability and predicted-class checks before any rows from that batch are written. Intake predictions are insert-only at `(patient_id, encounter_id)` grain and include eligible historical encounters no longer current in Patient 360. Vital-revision history is keyed by patient, encounter and vital event ID; conflicting event payloads stop that writer. The default task drains at most two batches of 4,000 rows for each scoring path, reports deferred work and prioritizes the current replay. Intake reports separate scored and inserted counts and reconciles the patient/encounter history after each write. Vital history counts distinguish existing keyed rows, staged and scored revisions, and confirmed insertions. A final read after scoring checks unique keys and reconciles the keyed count against confirmed insertions. Keep one production writer.

The [model runbook](docs/MODEL_OPERATIONS.md) explains lineage, release recovery, numeric/categorical drift, prediction distributions, revised-vital sensitivity and prospective occupancy errors. The retrospective occupancy backtest applies the same nonblank event, patient and encounter ID checks as Gold. Dashboard model agreement can include training observations; it differs from held-out MLflow evaluation. The prospective report rejects duplicate origin, department and method keys even when targets disagree. Persistence and same-weekday inputs must be whole bed counts. A three-day mean can also be a multiple of one third.

The existing paired revised-vital evaluator reports class support/recall, macro-F1, balanced accuracy, ordinal errors and raw-confidence changes only within their stated evidence scope. Optional training-population evidence checks patient/time separation against the exact recorded cohort digest. Independent later-vital labels and native provenance are still required; fixture metrics do not establish model suitability.

### Optional model comparison

[`09_compare_free_edition_models.py`](src/notebooks/09_compare_free_edition_models.py) compares majority-class, Logistic Regression, Random Forest, Extra Trees and histogram gradient boosting on distinct train/validation/test patient groups. It is a manual CPU-only experiment, defaults to 2,000 rows, and neither registers models nor changes `Champion`. It is excluded from the daily job.

## Dashboard, Genie and optional application

The [Hospital Operations dashboard export](dashboards/careflow_hospital_operations.json) contains **10 datasets and 18 layout widgets**. It is excluded from core bundle synchronization and represents an independently managed workspace asset. Arrival charts count distinct patient/encounter pairs; historical prediction charts count encounters. The static v19 chart is explicitly a dated recorded synthetic evaluation.

The [Genie configuration](extensions/genie/careflow_space.json) references seven Gold assets and contains one text-instruction object, six SQL examples, three joins, four filters, three measures, ten starter questions and eight benchmark definitions. Definitions and offline contract tests do not establish current answer accuracy. Active-alert measures count distinct admitted patients to resist join fan-out. See the [consumer guide](docs/DASHBOARD_GENIE.md).

Earlier documentation records a dashboard published with embedded credentials. Its current credentials, sharing scope and effective dataset permissions could not be inspected during this audit. Review those read-only before considering publication; no live access settings were changed.

The optional [Flask app](extensions/app/README.md) provides aggregate SQL queries with validated resource bindings, a two-minute cache and seven-day/100-group query bounds. Truncated census results are withheld. Whitespace-padded patient, encounter and department keys invalidate affected counts. Live alert totals require one current alert per patient in the requested window. Invalid chart data is retried independently on the next visit. The department chart requires unique admitted patients and agreement with the active, ED and ICU KPI counts. The App withholds the snapshot and census if alert patients or the combined ED and ICU count exceed active admissions. Its service-principal access and deployment are separate from the core bundle. Never supply real patient information.

## Optional AI and policy scope

Notebook 07 runs SQL examples, keyword grouping and a moving-average baseline over the six most recent closed UTC hours. Missing or conflicting admission observations suppress the baseline. Notebook 11 can classify up to 50 previously unclassified synthetic complaints when the workspace supports the required AI function and the operator enables it. It reports attempts, rows updated by this invocation, unresolved selected rows, remaining eligible backlog and rows withheld for unverified synthetic provenance. The classifier uses only complaint keys linked exclusively to the reviewed synthetic source labels. Run it separately from other category writers. Neither is a daily dependency. `AI_EXTRACT`, `AI_FORECAST`, model serving and a full retrieval-augmented generation service are not implemented core features.

Notebook 05 prepares six synthetic policy documents and preserves stable chunk/table identities. Policy lookup in Genie is SQL over those chunks. Chunk preparation and Change Data Feed alone do not provide embedding, retrieval, answer generation or retrieval-quality evaluation.

## Setup, governance and deployment

Start with the [isolated quickstart](QUICKSTART.md) in a new learning workspace. For the existing deployment, use the [bound bundle CI/CD guide](docs/DATABRICKS_CI_CD.md), inspect a fresh version 3 plan from Databricks CLI 1.32.0, and obtain deployment approval. A successful GitHub workflow is evidence of its checks, not proof that Databricks tasks ran successfully.

The bundle declares four schemas and intended layer tags. Effective grants and live bindings require workspace verification. The [landing recovery guide](docs/REPLAY_RECOVERY.md) covers logical paths and managed AWS checkpoint keys. Default maintenance checks 13 owned tables weekly, compacts when at least 32 files exist, and permits `VACUUM RETAIN 168 HOURS` only with explicit consumer-retention approval and refreshed pipeline/backlog evidence. Both completed updates must be within the current 168-hour window, with the latest less than 36 hours old. A changed Lakeflow update or any unsettled file in the final landing scan stops cleanup for the rest of that run, regardless of filename extension. Maintenance rechecks the IDs and timestamps of the latest update and most recent prior completion. Missing, padded or ambiguous IDs, a future flow status or a future file commit block cleanup. A nonterminal update or newer flow status blocks VACUUM. The continuity check ignores recognized executor timing records that arrive after a flow completes. The optional [bounded-state lifecycle proposal](docs/REPLAY_RECOVERY.md#concrete-persistent-job-and-consumer-plan) retains but disables this task until an approved maintenance policy or exact rollback restores it. The audit did not execute maintenance or alter retention.

Free Edition quotas constrain concurrent tasks, pipeline instances, warehouses and apps. The [deployment safety checklist](DEPLOYMENT_SAFETY_CHECKLIST.md) records source bindings and remaining checks. Do not create an additional active pipeline merely to test in a shared workspace.

## Repository guide

| Location | Purpose |
| --- | --- |
| `databricks.yml`, `resources/` | Isolated targets, schemas, pipeline and seven-task workflow |
| `src/pipelines/` | Bronze, Silver and Gold pipeline sources |
| `src/notebooks/` | Eleven notebooks: preflight, generator, views, ML, policies, validation, examples, legacy upgrade, comparison, maintenance, optional classifier |
| `sql/` | Seventeen SQL files for setup, consumption, reconciliation and monitoring; verify each script's schema |
| `tests/`, `.github/` | Offline contracts, generated Spark checks and release/deployment guards |
| `extensions/` | Optional Flask application and Genie configuration |
| `docs/`, `presentations/` | Architecture, notebook walkthroughs, operations and interview material |

Read the [architecture](docs/ARCHITECTURE.md), [notebook explanations](docs/EVERY_NOTEBOOK_EXPLAINED.md), [step-by-step guide](docs/SUMMARY_EACH_STEP.md), [change history](CHANGELOG.md), and [end-to-end acceptance runbook](docs/END_TO_END_VERIFICATION.md) for further detail.

## License and intended use

This is a synthetic portfolio/demo project. See [LICENSE](LICENSE). Public third-party data requires separate permission/license review and a reviewed adapter; it is not downloaded or redistributed by this repository.

See [isolated acceptance readback](docs/DATABRICKS_WORKSPACE_SYNC.md#isolated-acceptance-readback) for query limits and when to regenerate migration evidence.

Release checks reject ambiguous resource IDs and partial API responses. See [workspace verification](docs/DATABRICKS_WORKSPACE_SYNC.md).

Weekly CDC history uses verified upload snapshots. See the [history recovery guidance](public_data/HISTORY.md).

The Free Edition compatibility tests scan Python and SQL in the runtime sources, extensions, scripts, synthetic fixtures and public data adapters. Driver collection and cross joins are flagged for review of their input bounds.

# CareFlow360 — Every notebook explained

This source walkthrough covers three pipeline files and eleven operational/optional notebooks. It separates implementation from live verification. The [cell ledger](audit/2026-12-14/notebook-cells.csv) accounts for every Databricks source cell, including SQL and presentation notebooks, with its line range and purpose.

## Scheduled order

Generate → incremental pipeline refresh → presentation views → model and policy tasks in parallel → validation → guarded maintenance. This is seven tasks. Preflight, standard SQL examples, the legacy upgrader, comparison and optional classifier are outside the daily workload.

## Pipeline 01 — Bronze

**What/why:** ingest four generated event streams with explicit schemas and source-arrival evidence. **Inputs:** immutable JSON under the landing volume. **Outputs:** `bronze_triage`, `bronze_vitals`, `bronze_adt`, `bronze_chief_complaints`.

Auto Loader discovers incremental files; each row records `_ingest_ts` and `_source_file`. Required non-null key/time expectations drop invalid rows; plausible-event-time expectations report other issues. Explicit schemas do not prove that every malformed or additional field is preserved. Keep immutable landing and expectation metrics for investigation. Recovery uses the existing checkpoint and a normal incremental update; it does not reset offsets or full-refresh the four streaming tables.

## Pipeline 02 — Silver

**What/why:** produce accepted event streams, rejection evidence and location history. **Inputs:** four Bronze datasets. **Outputs:** four accepted streams, `silver_triage_quarantine`, `silver_event_rejections`, and checkpoint-owned `silver_patient_location_history` — **seven datasets**.

Triage adds `shock_index = heart_rate / systolic_bp` and `pulse_pressure = systolic_bp - diastolic_bp` under its validity rules. Vital flags use HR below 45 or above 130, SpO2 below 90, systolic BP below 85, temperature above 39.5, or `fall_detected`. These are synthetic engineering thresholds, not treatment rules. Rejection evidence avoids narrative/vital payload exposure.

The legacy path keeps the existing watermark and event-ID deduplication state contract. That state can grow despite the watermark. A bounded-state candidate is isolated and requires migration approval. AUTO CDC preserves its existing SCD2 state; the public historical view in notebook 03 supplies deterministic tie ordering without replacing that checkpoint.

## Pipeline 03 — Gold

**What/why:** expose operational grains. **Inputs:** accepted Silver events plus retained Bronze ADT for canonical late-event reconciliation. **Outputs:** five materialized views: Patient 360, command center, department hourly events, current synthetic alerts and event-grain triage features.

Patient 360 selects one latest encounter per patient and joins vitals/complaints/location on both patient and encounter, avoiding cross-visit fan-out. Current alerts require admission. Command-center counts remain zero on empty input while an average without observations is null. The training view may contain several events per encounter; notebook 04 selects canonical intake separately. Pipeline completion/freshness must be verified before consumer acceptance.

## Notebook 00 — Read-only preflight

Inspects the current catalog and Lakeflow import context. It does **not** create schemas, a volume or a job. Setup belongs to the bundle or the explicit manual quickstart. A missing `pyspark.pipelines` import outside the Lakeflow runtime does not establish that the pipeline itself is invalid.

## Notebook 01 — Durable synthetic generation

Validates identifiers, patient and batch bounds, then builds run-scoped ADT, triage, vitals and complaint records. The scheduled request resolves a random 50–150 patients; manual runs allow 50–2,000. Existing bed reservations and run-scoped identities prevent reuse within the declared generator contract.

Files are staged and hashed before landing publication. An immutable prepared/committed manifest records the actual population and event counts. Repair reuses the original run, verifies existing files and restores task values after a lost acknowledgement. Unknown staging, inconsistent hashes and competing manifests fail closed. Single-job concurrency remains important; the generator is not an account-wide writer lock. See [replay recovery](REPLAY_RECOVERY.md).

## Notebook 03 — Presentation views and occupancy evidence

Uses validated catalog/schema widgets to create **20 unique views**: four Bronze, seven Silver and nine Gold. Projection checks protect stable consumer contracts. Public location history derives deterministic intervals from accepted ADT. Patient/encounter journeys, occupancy scenarios, frozen daily observations, as-issued forecast history and matched error tables support separate retrospective and prospective questions.

The notebook initializes complaint categories as unclassified, allowing optional AI to remain outside the daily core. Prediction-dependent views are created when their physical source exists; notebook 04 also creates them after first scoring. It does not provide an atomic publication transaction across every output. Preserve historical occupancy/forecast rows and repair a failed task before calling its results accepted.

## Notebook 04 — Synthetic triage model lifecycle

The notebook pins serverless environment version 6, MLflow 3.18.1, Databricks SDK 0.174.0 and scikit-learn 1.7.2. `model_code_revision` must identify the exact Git notebook blob for fitting and managed job provenance. Job start time binds an event/arrival cutoff, preventing later-arriving facts from entering the historical training sample.

It selects the earliest eligible Silver intake per patient/encounter, projects 12 numeric and three categorical features, deterministically caps 4,000 rows and splits whole patient groups. Preprocessing fits only on training data. The 96-tree Random Forest uses depth 12, minimum leaf size 2, balanced classes and at most two CPU workers. Evaluation includes majority-class baseline, balanced accuracy, macro-F1 and per-class support/recall. At least 20 holdout samples per class are required. Same-holdout incumbent comparison and artifact checks precede registration/promotion; ties retain `Champion`.

Normal daily inference uses an exact registered model version. Insert-only intake predictions retain historical encounters. Bounded vital revisions record source event ID, measurement/arrival time and model lineage; identical replays do not create another known revision and conflicting payloads stop the writer. Deferred intake/revision counts are explicit. The notebook adds three monitoring views after scoring. Unknown legacy lineage is preserved, not inferred. See [model operations](MODEL_OPERATIONS.md) for release recovery and comparison limitations.

The task reports scored intake rows separately from confirmed Delta insertions. After each intake write it checks key validity, uniqueness and the expected total. For vital scoring it reports existing event-keyed history, staged, scored, inserted and deferred counts separately. The initial history count excludes legacy null event IDs and is independent of current source eligibility.

## Notebook 05 — Policy document preparation

Prepares six fabricated documents in stable two-sentence chunks. Identity checks reject duplicate IDs, source collisions and unreviewed retirement of existing demo chunks. A Delta upsert preserves table identity and Change Data Feed. This is document preparation plus SQL lookup support; there is no implemented embedding/index/retrieval/answer-generation chain. A failed identity check requires investigation rather than overwrite.

## Notebook 06 — Acceptance gates

Checks required tables/views, valid grains, freshness, current encounter predictions and source-to-target run reconciliation. Both expected run ID and actual manifest patient count are required for scheduled acceptance. Quarantine, `event_rejections` and alerts must exist but may be empty. Event-ID and ADT lifecycle checks detect duplicate identities and invalid ordering. Both layouts compare the original payload, source file and ingestion time in both directions between Bronze and Silver for each generated stream. Derived Silver columns are excluded. New-era occupied-bed collisions fail; retained legacy-only conflicts are reported separately.

The notebook aggregates failures and raises an error. It does not repair data or certify the entire workspace security posture. Explicit backlog mode is for a known bounded historical drain, not a substitute for current-run coverage.

## Notebook 07 — Standard SQL examples

Runs hourly flow aggregation, a moving-average baseline, keyword complaint grouping and KPI SQL. It requires no foundation-model endpoint. Its final Markdown discusses optional AI possibilities without executing them. A moving average is a baseline, not a validated forecast or continuous surveillance service.

## Notebook 08 — Legacy unbundled-job upgrade

A guarded maintenance tool for the older pre-bundle job shape. The current bound `ci` deployment uses the bundle runbook instead. Planning verifies exact job/pipeline identity, schedule, source paths, no conflicting active runs and compatible notebook source. It now requires the exact model Git-blob SHA-256 and compares exported model bytes before any apply, and supplies current provenance/replay parameters.

The default is preview. Applying or verifying a run changes live state and requires separate operator approval. It backs up settings and preserves the seven-task dependency shape. Do not use it to bypass bundle ownership, recreate resources or alter schedules.

## Notebook 09 — Optional model comparison

A manual CPU-only experiment on a deterministic capped sample, default 2,000 rows. Whole patients are separated into training, validation and final test groups. It compares majority-class, Logistic Regression, Random Forest, Extra Trees and histogram gradient boosting, selects on validation macro-F1, then reports final test/baseline metrics and fit time. It neither registers models nor promotes `Champion`, and is absent from the daily job.

## Notebook 10 — Guarded Delta maintenance

Inspect 13 allowlisted owned tables on the configured weekly day. Validate physical table identity and file metadata before optional compaction at 32 files. Before every potential `VACUUM RETAIN 168 HOURS`, recheck the ages of both completed updates against the same SQL clock, pipeline flow completion, landing backlog and explicit consumer-retention approval. Check progress after all four landing scans. A different update ID or changed success timestamps stop remaining cleanup. Unknown/ambiguous health skips cleanup. No audit approval authorizes changing retention, deleting historical data or running this live.

## Notebook 11 — Optional complaint classification

Manually enrich up to 50 unclassified synthetic complaints using the supported `ai_classify` function. Run once at a time outside notebook 03. The preflight rejects ambiguous complaint keys. A bounded result is collected once, and only approved labels enter a parameterized Delta merge. The merge source rechecks uniqueness after inference and the target condition preserves other writers' classifications. This is not an exclusive lock.

The summary counts submitted rows that returned from inference (including invalid or null labels), confirmed updates from the Delta receipt, selected rows still unclassified at readback, and all remaining eligible unclassified rows. Blank complaints are ineligible. A competing update can reduce unresolved rows without increasing this invocation's update count. Missing receipts or inconsistent target evidence stop the run. Inspect the target before retrying because an update could have committed. Only counts are printed. Existing categories remain usable when this optional action is unavailable. It is not a clinical classifier and is not in the seven-task job.

## Assets and verification limits

The source declares 16 pipeline datasets, 23 unique views and seven physical Gold tables. The [data dictionary](DATA_DICTIONARY.md) defines their grains. Historical workspace counts and run IDs remain dated records in [end-to-end verification](END_TO_END_VERIFICATION.md). Current native execution, grants, model aliases, dashboard publication and Genie responses were blocked during the December 14 audit; offline success does not establish those results.

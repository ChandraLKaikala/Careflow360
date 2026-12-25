# CareFlow360 — Step-by-step learning summary

The project demonstrates synthetic hospital operations engineering. It does not validate clinical decisions, hospital outcomes or a live telemetry service. Follow the [quickstart](../QUICKSTART.md) for an isolated learning workspace and the [bound runbook](DATABRICKS_WORKSPACE_SYNC.md) for existing resources.

## Step 0 — Separate inspection from provisioning

Preflight reads catalog/runtime context. The reviewed bundle or explicit SQL creates approved isolated resources. Bind an existing job/pipeline before deployment and preserve its schedule. A second schema does not remove account-level Free Edition quotas.

## Step 1 — Make generated inputs durable

Use a run ID to define one synthetic population. The scheduled count is randomly selected within 50–150 and recorded once; a retry consumes the same manifest and files. Stable identifiers, staged file hashes, admission ordering and bed reservations make a failure investigable. A new run ID means new data; it is not a repair shortcut.

## Step 2 — State the Bronze contract accurately

Four Auto Loader streaming tables apply explicit schemas, required key/time gates and ingestion metadata. Bronze can contain identical event replays, but some invalid inputs are dropped by expectations and additional fields are not automatically promoted into the schema. Landing files and expectation metrics preserve the investigation path. Do not claim unrestricted source fidelity or universal exactly-once processing.

## Step 3 — Give rejection evidence a consumer contract

Four Silver event streams apply validity and deduplication rules. Two materialized views expose triage quarantine and cross-stream rejection reasons. One streaming AUTO CDC table retains legacy location history. The validator requires rejection assets to exist even when their row count is zero.

`shock_index` and `pulse_pressure` are engineered inputs. Synthetic alert flags use source-defined thresholds; no numeric threshold in this demonstration is a treatment recommendation. A watermark does not by itself prove bounded state when deduplication uses only event ID. Preserve existing checkpoints while evaluating a separately isolated bounded-state candidate.

## Step 4 — Choose each metric's grain

Five Gold materialized views expose current Patient 360, one-row command-center counts, hourly ADT events, current admitted alerts and event-grain triage features. Patient 360 is one row per patient; encounters, events and current patients are different denominators. Count distinct patient/encounter pairs for arrivals and historical prediction counts. Active alert counts additionally require admission and must resist join fan-out.

Notebook 03 provides 20 views and occupancy/forecast evidence; notebook 04 adds three monitors. Together with seven physical Gold tables, these are declared source assets, not verified current workspace counts. Forecast errors are recorded only when the matching future observation becomes available.

## Step 5 — Evaluate the implemented synthetic target

The model predicts synthetic acuity classes 1–5 using 12 numeric and three categorical inputs. The canonical earliest Silver intake is selected with event/arrival cutoffs. A deterministic 4,000-row cap and whole-patient holdout prevent arbitrary driver growth and within-run patient leakage. Preprocessing fits on the training split.

The 96-tree Random Forest is evaluated against a majority-class baseline and the incumbent with balanced accuracy, macro-F1, class support/recall and artifact prediction checks. Preserve at least 20 holdout samples per class. Record exact notebook source digest and pinned environment. Similarity to the synthetic label-generation rules limits external validity even when group isolation is correct.

Weekly/bootstrap training and daily version-pinned inference are separate paths. Intake predictions are immutable per encounter; vital revisions carry event identity and lineage. Retry release manifests and the single-job writer reduce duplicate release risk. An external competing alias writer still requires coordination.

## Step 6 — Distinguish document preparation from RAG

Six fabricated policies become stable Delta chunks with source metadata and Change Data Feed. SQL/Genie can retrieve matching rows for citation. There is no implemented vector embedding/index, retrieval service, answer-generation chain or end-to-end retrieval evaluation. Chunk size is a design choice here, not a measured optimal retrieval setting.

## Step 7 — Keep optional work outside the daily job

Notebook 07 runs ordinary SQL, keyword groups and a moving-average baseline. Its UTC forecast origin uses the six most recent closed hours. Missing or invalid admission counts yield unknown demand. A transfer-only hour does not certify zero admissions. The executive aggregate requires a nonempty snapshot with one canonical patient per row and known admission status. Notebook 09 compares small CPU models without promotion. Notebook 11 optionally classifies at most 50 complaints when the workspace permits the function. The app and Genie are separately managed extensions. These do not justify claiming every Databricks AI feature has been deployed or tested.

## Step 8 — Reconcile before calling a run accepted

The seven-task job generates, refreshes, creates views, runs model/policy tasks, validates and performs guarded maintenance. Validate the immutable manifest through Bronze, Silver, Patient 360 and current-run predictions. Individual Delta commits do not make all outputs atomic: a downstream failure can leave partial visible updates. Repair using the original evidence and repeat affected consumer checks.

The validation task checks the committed generator manifest version, UTC timestamp, batch names and digests before trusting row counts. It requires exactly one generated ADT encounter per patient and rejects blank or padded prediction keys.

## Step 9 — Preserve recovery and governance

Nine checkpoint-owned streams disallow full refresh. Thirteen owned tables have guarded weekly maintenance; retention cleanup requires explicit consumer approval and fresh flow/backlog evidence. No source audit authorizes a checkpoint reset, data deletion, alias rollback, sharing change or deployment.

Layer schemas and tags describe intended organization. Actual access requires read-only checks of principals, grants, dashboard embedded credentials and app resource bindings. Repository secrets/dependency checks cannot prove live least privilege.

## Explain the evidence honestly

Source definitions, local unit tests, local generated Spark/Delta tests, GitHub CI and native Databricks execution are separate evidence classes. The [audit validation report](../VALIDATION_REPORT.md) states what ran. Historical model metrics or dashboard publications do not prove today's runtime. The portfolio is stronger when these boundaries and remaining risks are explicit.

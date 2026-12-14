# CareFlow360 architecture

CareFlow360 is a synthetic operations demonstration. Its source implements a daily triggered data refresh and batch inference. This page describes source behavior; current workspace deployment must be checked separately.

## Source to consumption

```mermaid
flowchart TD
    G["Run-scoped synthetic generator"] --> L["Immutable landing files and manifest"]
    L --> B["Four Bronze Auto Loader streams"]
    B --> S["Four accepted Silver streams"]
    B --> Q["Triage quarantine and rejection evidence"]
    S --> H["Checkpoint-owned AUTO CDC history"]
    B --> P["Five Gold materialized views"]
    S --> P
    S --> M["Canonical intake and MLflow model lifecycle"]
    B --> M
    P --> V["Presentation views and occupancy ledgers"]
    M --> R["Intake and vital-event prediction history"]
    V --> C["Dashboard, optional Genie and app"]
    R --> C
    D["Six fabricated policy documents"] --> K["Stable Delta policy chunks"]
    K --> C
```

Bronze receives explicit event schemas, not an unrestricted copy of every input field. Required identity/timestamp failures are dropped by expectations; immutable source files and pipeline expectation metrics remain necessary recovery evidence. Silver keeps accepted events plus two rejection datasets. Gold reconciles operational ADT state using retained Bronze and accepted Silver semantics so late operational events can be considered without changing legacy streaming checkpoints.

The trainer uses canonical historical Silver intake facts with event-time and ingestion-time cutoffs. It does not train directly from the latest Patient 360 snapshot. Vital-revision scoring also reads retained Bronze events and stops when the same event identity has conflicting payloads. Policy preparation is a separate input; no vector retrieval/generation service connects those chunks to an application in the repository.

## Storage and ownership

| Location in the bound `ci` target | Ownership and purpose |
| --- | --- |
| `workspace.careflow360.landing` | Volume containing generated files, staging and immutable run evidence |
| `workspace.careflow360` | Sixteen pipeline datasets: nine streaming tables and seven materialized views |
| `workspace.careflow360_bronze` | Four presentation views |
| `workspace.careflow360_silver` | Seven presentation views, including deterministic location intervals and rejection evidence |
| `workspace.careflow360_gold` | Twelve views and seven notebook-managed physical tables |
| Configured MLflow experiment and Gold model | Training/release runs, model artifacts, registered versions and `Champion` alias |

Notebook 03 declares 20 views (4 Bronze, 7 Silver, 9 Gold); notebook 04 adds three monitoring views. Model-dependent views require prediction tables to exist. The [data dictionary](DATA_DICTIONARY.md) lists identities and grains. These are definition counts, not a live catalog inventory.

`dev` and `free` use isolated schemas, workspace roots and experiment names and remain paused. The manual [quickstart](../QUICKSTART.md) uses one separate unified schema. Resource creation still needs quota and deployment approval; schema isolation alone does not provide additional Free Edition pipeline capacity.

## Workflow and publication

The existing bound job `484367296292508` declares seven tasks at 02:00 UTC: generate → incremental pipeline refresh → views → model and policy tasks in parallel → validate → maintenance. The pipeline ID is `dde7c33b-8715-4666-8f6b-ad2af0848966`. Source configuration limits the job to one concurrent run.

The generator publishes only verified staged files and commits its manifest last. Validation checks the expected run, event identities and aggregate counts. Individual Delta writes are transactional, but all pipeline/view/model outputs are **not one atomic cross-table publication**. Consumers must inspect job/update success and freshness; a failed downstream task can leave already-written upstream results visible. Repair the failed task with its original run evidence, then revalidate the whole affected consumer path.

## Streaming, CDC and recovery

The production-compatible path retains event-ID deduplication and existing checkpoints. Its one-day watermark does not bound event-ID-only state. A separately configured `isolated_v2` candidate uses a fresh state namespace and bounded deduplication; moving existing streams requires explicit migration approval, replay comparison and consumer checks. No checkpoint deletion, relocation or full refresh is part of routine repair.

`silver_patient_location_history` is the legacy AUTO CDC SCD2 streaming table. The public Silver location-history view independently orders valid ADT events by timestamp, event-type precedence and event ID; it exposes deterministic start/end timestamps while preserving the view identity. At a tied timestamp an earlier interval may have zero duration; the final ordered transition remains open. Gold's reconciled current location and this historical view serve different questions.

The [recovery runbook](REPLAY_RECOVERY.md) covers immutable manifests, unknown staging, lost acknowledgements, stream-state migration and maintenance gates. Historical prediction rows and unknown legacy lineage are retained rather than rewritten.

## Failure boundaries

| Failure | Required behavior and recovery |
| --- | --- |
| Partial generator publication | Reuse verified original staging and run ID; never create a different population under the same ID |
| Invalid retained Bronze event | Investigate quarantine/rejection evidence and landing source; correct through an approved replay |
| Pipeline failure | Inspect failed update and checkpoint state; repair normal incremental processing |
| Insufficient model class support | Preserve the gate; gather additional generated cohorts before bootstrap/retraining |
| Artifact or promotion mismatch | Stop release, retain the previous approved alias, investigate release evidence |
| Historical scoring backlog | Drain bounded batches from eligible intake/vital history and report deferred counts |
| Failed validation | Do not call the run accepted; repair affected outputs and rerun reconciliation |
| Unsafe maintenance evidence | Skip retention cleanup; preserve data and checkpoints |

## Security and deployment boundary

Only synthetic or explicitly approved public data is in scope. Repository configuration and schema tags express intended organization; they do not prove live least privilege. The dashboard is an independently managed workspace asset, Genie updates require its existing identity/ETag, and the optional app has a separate resource bundle and service principal. Do not change live credentials, grants, sharing or bindings during a source review.

No clinical validity, real-time monitoring guarantee, exactly-once end-to-end guarantee, availability SLA or production readiness is inferred from this architecture. See [deployment safety](../DEPLOYMENT_SAFETY_CHECKLIST.md) for outstanding runtime checks.

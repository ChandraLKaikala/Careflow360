# CareFlow360 — Databricks Free Edition scope

The initial Free Edition scope review was on November 1, 2026. Actual workspace quotas and feature access must be checked before relying on optional services.

## Core path used by this repository

The core project intentionally relies on capabilities that fit a Free Edition learning workspace:

- Serverless notebooks and Python/SQL
- Unity Catalog managed schema/volume/tables
- Delta Lake tables
- Lakeflow Spark Declarative Pipelines
- Auto Loader file ingestion
- Streaming tables and materialized views
- AUTO CDC with SCD Type 2 history
- Lakeflow Jobs / Workflows
- MLflow experiments and Unity Catalog model registration
- AI/BI SQL queries / dashboard-ready Gold tables
- Declarative Automation Bundles (DAB)

The optional preflight reports catalog context, capability availability, and
import error types. It does not query the current user or print raw import errors.

## Optional extensions

The [Streamlit app](../extensions/app/README.md) is packaged separately. Genie can be configured manually. AI Search, Model Serving, and Lakebase are outside the shipped core. Confirm availability and quotas in the target workspace before adding an optional service.

## Free Edition constraints that shaped the design

At the time this project was assembled, Databricks Free Edition documents important limits such as serverless-only compute, one small SQL warehouse, a five-concurrent-job-task account limit, limited active Lakeflow pipelines, one AI Search endpoint/search unit, limited Model Serving, up to three Apps, and one Lakebase project. Limits can change, so consult the current Free Edition limitations page before deployment.

This repository therefore:

1. Uses serverless compute only.
2. Uses seven dependent tasks, with at most two running in parallel; this fits the five-concurrent-task Free Edition limit.
3. Uses one core Lakeflow pipeline.
4. Fits a CPU Random Forest on bootstrap and Sundays using at most 4,000 projected synthetic encounters. The candidate must clear the baseline and same-holdout incumbent comparison before registration. Exact-version artifact load and prediction verification precede alias changes. Daily intake inference records version, run and scoring time.
5. Provides an optional, **manual** 2,000-row CPU comparison of Logistic Regression, Random Forest, Extra Trees and histogram gradient boosting against a majority-class baseline, using patient-disjoint train/validation/test groups; never automatically registers or promotes a candidate.
6. Joins current Patient 360 vitals, complaints and location by both patient ID and encounter ID, avoiding contamination across revisits.
7. Keeps the optional Streamlit App source separate from the scheduled bundle. The core job has no Lakebase, Genie or Model Serving dependency.
8. Checks the 13 owned Delta tables weekly. It compacts tables with enough files and gates VACUUM on verified flow progress, landing backlog and consumer recovery. See the [maintenance runbook](REPLAY_RECOVERY.md).

## Reviewed notebook and pipeline implementation

See [the source-by-source Free Edition audit](FREE_EDITION_NOTEBOOK_AUDIT.md). Offline checks do not verify whether the existing Databricks pipeline checkpoints can safely adopt a different stateful deduplication operator. Such a migration must be tested separately; do not reset state or full-refresh the production-like demo solely for optimization.

## Not a production compliance environment

Free Edition is for learning/non-commercial experimentation. CareFlow360 contains only synthetic/public data and intentionally has no real protected health information (PHI). A production healthcare deployment would require a separate security, compliance, identity, networking, audit, data-retention, validation, and governance design.

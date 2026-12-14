# Troubleshooting

For an interrupted generator run or a maintenance skip, see the [replay recovery runbook](REPLAY_RECOVERY.md).
For a workspace compute interruption, follow the [Free Edition quota recovery guide](FREE_EDITION_QUOTA_RECOVERY.md).

## `catalog does not exist` or permission error

Run:

```sql
SELECT current_catalog();
```

Use the exact returned value as the DAB `catalog` variable. Your workspace catalog is not guaranteed to be named `workspace`.

## Cannot create schema

Use a schema where you have `CREATE TABLE`, `CREATE VOLUME`, and model privileges, or ask the workspace owner/admin to create `careflow360_dev` for you. In a personal Free Edition workspace, the workspace owner normally has sufficient control over the workspace catalog.

## Pipeline sees no files

Confirm:

```text
/Volumes/<CATALOG>/careflow360_dev/landing/events/triage/
```

contains the expected JSON files for a committed manifest. Repair `01_generate_sample_data.py` with the original run ID and settings after inspecting staging/manifests. A new run ID creates a new population and is not a repair of the old one.

## `pyspark.pipelines` import fails in a normal notebook

That API is evaluated by Lakeflow pipeline runtime. The preflight notebook catches this condition. The pipeline source files should be attached to a Lakeflow pipeline, not executed as ordinary notebooks.

## DAB validation reports an unknown property

Use the project-pinned Databricks CLI version (1.30.0 at this revision) and run:

```bash
databricks -v
databricks bundle schema
```

Databricks adds bundle resource types frequently; older CLIs can reject current configuration.

## Model training fails on package import

Inspect the declared serverless environment version and notebook dependency pins. The model notebook declares MLflow-skinny[databricks] 3.18.1, Databricks SDK 0.174.0 and scikit-learn 1.7.2. Resolve those declared dependencies through the supported environment; blocked artifact/package access is an execution blocker, not a reason to silently change model versions.

## AI Search or Model Serving quota error

These resources are outside the scheduled bundle. Check the optional integration’s configured endpoint and the workspace quota before changing it.

## Genie setup

Genie is a manual optional configuration for this project. See the [dashboard and Genie guide](DASHBOARD_GENIE.md).

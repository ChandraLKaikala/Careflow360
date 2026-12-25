# CareFlow360 — safe GitHub → existing Databricks workspace sync

> **December 14, 2026 audit scope:** source bindings were checked against Git. The workspace connector was disabled by its administrator, so the dated native observations below were not independently repeated. Deployment, job edits, runs and dashboard schedule/sharing changes require separate approval. See [deployment safety](../DEPLOYMENT_SAFETY_CHECKLIST.md).

Use only synthetic or public non-PHI data in Databricks Free Edition.

The status check reads a bounded eight-day UTC interval ending at the observation instant. Oversized or out-of-window responses stop the check. If start times tie, the report omits the ambiguous latest identity. Unresolvable time zones and skipped or repeated local schedule times cannot establish an expected run. Inspect Jobs history before drawing conclusions about a missing run.

## Historical resource observations recorded December 10, 2026 (UTC)

- Job `484367296292508` is **CareFlow360 Daily Incremental Pipeline**, with seven tasks and one concurrent run.
- Pipeline `dde7c33b-8715-4666-8f6b-ad2af0848966` is **CareFlow360_DAB_Pipeline**, triggered by the job.
- Both IDs are bound to the `ci` bundle target. The daily schedule is enabled at 02:00 UTC.
- The recorded scheduled run, `944276009678458`, started on December 10 at 02:00 UTC and completed successfully.
- The standalone published AI/BI dashboard ID is `01f1d736e970117691b85864cd342c10`. Its definition is tracked under `dashboards/`.

**Schedule stagger across the three projects:** CareFlow360 runs daily at 02:00 UTC through the
`ci` bundle target. Its scheduled job triggers the hospital pipeline. Retail AI runs at 10 p.m.
America/Chicago through its `free` target and triggers its own Lakeflow pipeline. John Snow
runs at midnight America/Chicago through its `dev` target. Keep the schedules staggered and
check for an active run before launching another project manually on Free Edition.

## Step 1 — Merge only after the pull request checks pass

Review the diff and CI. The repository keeps a single canonical source tree (`src/`, `resources/`); the former
`CareFlow360_Databricks_Free_Edition/core/` mirror was removed from the repository on 2026-11-03.

## Step 2 — Deploy the existing bundle from GitHub main

The **Deploy Databricks jobs and pipelines** GitHub Actions job uses the
`ci` target. Run the workflow manually from `main`, or opt in to deploy on
pushes with the repository variable `DATABRICKS_DEPLOY_ENABLED=true`. Set
`DATABRICKS_DEPLOY_LOCKED=true` to block both Actions deployment triggers.
Configure both `DATABRICKS_HOST` and `DATABRICKS_TOKEN` as secrets in the
`databricks-free` GitHub environment. Use the Databricks identity that owns the existing
bundle state, since the bundle root path includes the authenticated user.

For a manual release, validate and review a plan from a checkout on `main`:

```bash
databricks bundle validate -t ci
databricks bundle plan -t ci -o json > /tmp/careflow360-plan.json
```

Confirm that the plan targets the existing job and pipeline IDs. Stop if it
proposes creating, destroying, or replacing either resource. Apply the reviewed
plan with `databricks bundle deploy -t ci --plan /tmp/careflow360-plan.json`.
Verify task paths, schedule, and run status under **Jobs & Pipelines**.

Pull the Workspace Git folder separately if it is used for browsing or editing
the source. The job reads notebooks from the bundle deployment path.

## Legacy procedure for an unmanaged job

The following notebook procedure predates adoption of the live resources by
the `ci` target. It applies only to a comparable workspace with an unmanaged
job. Use Step 2 for the currently managed job.

After pulling the latest GitHub `main` into your Databricks Git folder, open
[`src/notebooks/08_upgrade_existing_daily_job.py`](../src/notebooks/08_upgrade_existing_daily_job.py)
**inside that Git folder**. Supply `model_code_revision` as the SHA-256 of `git show HEAD:src/notebooks/04_train_triage_model.py`; the helper compares the exported notebook bytes with that exact reviewed Git blob before planning. Then run all cells in preview mode. See the [cohort validation and manual upgrade safeguards](COHORT_VALIDATION_UPGRADE_SAFETY.md).

1. First leave the widgets at **`apply_changes=false`** and
   **`verify_with_new_run=false`**. This is a read-only dry run: it checks
   job ID `484367296292508`, the exact existing daily UTC schedule, pipeline
   ID `dde7c33b-8715-4666-8f6b-ad2af0848966`, existing four task keys,
   no other active job run, and the contents of all six latest source notebooks
   (including `10_maintenance.py`).
   It also inspects the **existing Lakeflow pipeline source libraries** and
   refuses an upgrade unless they point to the **three pipeline files inside
   the freshly pulled Git folder** (`01_bronze.py`, `02_silver.py`,
   `03_gold.py`) or a matching `src/pipelines/**` glob. It checks the catalog,
   schema and triggered (noncontinuous) pipeline mode. If notebook paths cannot
   be resolved automatically, supply the absolute workspace folder containing
   the notebooks via `notebook_root`.
   
   **If source-library preflight fails:** inspect the existing pipeline's
   Settings → Source code, and update the library paths to the corresponding
   `src/pipelines/` files in your pulled Git folder, **in the same existing
   pipeline ID**. Save the pipeline settings without creating a new pipeline,
   clearing its checkpoints, or requesting full refresh. Re-run the dry run to
   confirm the library paths before applying any job changes.
2. Review the seven planned tasks. Switch **`apply_changes=true`** and
   **`verify_with_new_run=true`**, then run all cells again. This writes a
   job-settings backup to the authenticated user's private Databricks workspace
   folder, updates only the **existing** job (using `jobs.update`), preserves the
   original schedule/pipeline ID, and triggers one supervised synthetic
   patient run (random 50–150).
3. The final job task reads the **immutable run manifest**, checks its expected event counts and requires the run's **actual new-patient count (published via task values) across all four event streams in both Bronze and Silver**, plus Gold Patient 360 and predictions (10 checks). The helper also
   compares the before/after Patient 360 counts and fails if the increase does
   not match the run's expected count. (The November 3, 2026 in-place upgrade
   run verified a random 50–150 insert against the live baseline of 1,000
   patients.)
4. If any preflight check fails, the helper must not update the job. If a
   post-update or live data check fails, inspect the logged job/task outputs,
   the saved backup, and pipeline errors. Never reset or full-refresh the
   pipeline to force success.

This notebook was used on November 3, 2026. At that time the existing job ran the same *functional*
six-task graph as GitHub, while retaining the live task keys
(`generate_daily_patients`, `refresh_pipeline`,
`create_presentation_views`, `train_ml_model`) and having added
`create_policy_docs` and `validate_project`. A later run of this notebook adds the seventh
task, `maintenance` (`10_maintenance.py`, after `validate_project`), could be applied the same way before bundle adoption. The current bound deployment already runs this task.
Existing run histories, permissions, and the cron remain attached to the same job ID. The helper
requires an authenticated user with permission to edit and run that job;
no personal access token should be pasted into source code or chat.
Its dry-run and offline tests are **not** an executed Databricks deployment.

## Step 3 — Test a controlled append and prove the row counts change

Use `01_generate_sample_data.py` on serverless with `num_patients=50`, `num_batches=2`,
`reset_events=false`, and a new `run_id`. Check the per-run manifest in
`/Volumes/<catalog>/<pipeline_schema>/landing/manifests/`.
Then trigger the **existing** Lakeflow pipeline and update the presentation views.
Read patient counts before and after in `<catalog>.careflow360_gold.patient_360`:
the count should grow by 50 **only if all 50 new run-scoped IDs are ingested and the refresh succeeds**.
Do not claim success without confirming the actual result. Previous observed 600 patients would
therefore become **650** after one successful controlled 50-patient append, not 600.

The updated DAB daily generator receives `run_id: "{{job.run_id}}"` and publishes both
`run_id` and `num_patients` as Databricks Job task values. The final validation task
receives those exact values using dynamic references, then verifies the current run contributes
the manifest-declared event counts for **triage, vitals, ADT and complaints** across Bronze and Silver, plus the configured test count (50–150 for scheduled runs) of new Patient 360 records and predictions. **Missing event streams or zero new patients cause a job failure**,
not a green success. Run this check after deploying the bundle from Step 2.

Then run the ML notebook with the explicit catalog, `schema=careflow360_gold`, `pipeline_schema=careflow360`, `replay_run_id=<run_id>` and the exact reviewed `model_code_revision` SHA-256. A fit requires that digest; a managed job also supplies its real run/start parameters. Ensure the required policy task has succeeded. Follow with `06_validate.py` using
`layout=split`, `gold_schema=careflow360_gold`, `silver_schema=careflow360_silver`,
`bronze_schema=careflow360_bronze`, `max_snapshot_age_hours=36`,
`schema=careflow360`, `landing_volume=landing`, `expected_run_id=<run_id from generated manifest>`, `expected_new_patients=50`. The validator then reads the immutable manifest to check every event stream.
The prediction table must be `triage_predictions`, not `gold_triage_predictions`.

The ML scorer uses an **insert-only Delta MERGE** by `(patient_id, encounter_id)` so old predictions remain and previously unscored eligible historical/current encounters insert new rows. The existing predictions
table is configured with the `appendOnly` Delta feature, so matched updates are *not*
performed without a deliberate separate change to its table properties. This is
deliberately different from Patient 360 (a materialized latest-state view) and
location-history SCD2 (a change-tracking table).

## Step 4 — Verify scheduling and visibility

Check the existing job's next run time, last runs, and any disabled/quota/permission problems.
Databricks Free Edition has **no SLA** and can stop compute when fair-usage quotas are reached.
The recorded gap on October 23–26 and October 31 requires investigating run history and workspace notices.

The AI/BI dashboard has a separate dataset refresh schedule from the Lakeflow pipeline.
Inspect the current dashboard schedule and freshness in the UI. If its timing is unsuitable, propose a concrete change for approval; do not change the existing schedule during verification. For streaming demonstrations, use approved finite triggered updates with generated micro-batches. Do not describe scheduled updates as continuously running telemetry.

## Rollback

Keep the old job/pipeline settings and notebook revisions. If a test fails, restore the
previous notebook revisions or deployment and rerun the current non-destructive pipeline.
Do not attempt to 'fix' a failure by resetting Auto Loader input files or full-refreshing
the pipeline without understanding checkpoint/table effects.

## Verification boundaries

- GitHub CI now verifies Python source/cells, YAML, synthetic JSON event counts/unique IDs/timestamps, modeled ML feature/prediction shape, notebook output contracts and job dependencies, **not** actual Spark/Lakeflow or MLflow registry execution.
- Connector capabilities and authorization must be checked in the current session. During the December 14 audit, Databricks access returned `DISABLED_BY_ADMIN`; live reads and native execution were blocked.
- Full validation requires a successful controlled workspace run and comparison of resulting tables.

Official references:
- https://docs.databricks.com/aws/en/dev-tools/bundles/migrate-resources
- https://docs.databricks.com/aws/en/dev-tools/cli/bundle-commands
- https://docs.databricks.com/aws/en/repos/git-operations-with-repos/
- https://docs.databricks.com/aws/en/getting-started/free-edition-limitations

### Isolated acceptance readback

The CLI readers reject duplicate JSON fields and nonfinite numeric evidence. SQL verification requests at most 100 rows and 1 MB per statement and checks inline shape, column order and the polling deadline. An incomplete or inconsistent response is a failed verification. Recollect evidence with the same reviewed version of all scripts before planning a cutover. These checks do not approve a migration, pause the live job or reset a checkpoint.

The release checks compare execution identity, notification destinations and activation settings. A partial API response or conflicting binding blocks verification. Review the saved plan and full readback before retrying.

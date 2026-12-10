# Deploy to Databricks Free Edition from GitHub

## Current release entry point — December 10, 2026

Repository pushes and pull requests validate source. Manual repository workflows
only inspect schedules (`operation=status`) or preview a plan (`operation=plan`).
Deploy definitions through **Coordinated portfolio release** in the Retail
repository, supplying the target repository's current full main SHA after its
validation passes. Core deployment and optional Retail App results are separate.
See [coordinated releases, rollout, budgets, and acceptance evidence](PORTFOLIO_RELEASES.md)
for the current procedure. No live execution of this new release path is claimed.


`databricks.yml` defines the bundle targets and versioned resources. The original
repository-local deployment route has been superseded by the shared coordinator.

## Deployment status

The existing job and pipeline remain bound to `ci`. Use the shared coordinator
with `project=careflow`; local `status` and `plan` are read-only. The older manual
workspace-sync guide remains a recovery reference, outside the coordinator mutex.

## One-time setup

1. Use Databricks CLI 1.30.0. Authenticate to the Free Edition workspace as the
   user who owns the current deployment. The bundle state and workspace paths
   are scoped to that identity. Use the same identity in GitHub Actions.
2. Check the existing resource ownership and run the adoption checks below.
   Review the full plan before enabling CI, especially notebook paths, catalog
   and schema, pipeline settings, and job schedules. Bind only resources that
   are not already managed under the intended target and workspace root.
3. In GitHub, create the `databricks-free` environment and restrict deployments
   to `main`. Set the GitHub environment secrets `DATABRICKS_HOST` to the
   workspace URL and `DATABRICKS_TOKEN` to a Databricks personal access token
   for the deployment identity.
4. Configure the Retail coordinator's `databricks-free` environment with the
   same deployment identity, then follow the coordinated rollout guide. The Retail repository-level
   variable `PORTFOLIO_DEPLOY_ENABLED=true` enables coordinator mutations. Existing
   `DATABRICKS_DEPLOY_ENABLED` variables no longer enable push deployment.

## Free Edition and release checks

The workflow checks reviewed action families, full commit pins, checkout options,
and secret isolation. Deployment checks out the exact triggering commit. Static
validation scans the triggering checkout and its reachable Git history.

The saved plan rejects classic cluster and warehouse mutations. Resolved job
configuration must preserve one concurrent run, positive task deadlines, unique
serverless environments and unambiguous package pins. After deployment, read-only
checks confirm resource IDs, the job task graph, retries, deadlines, queue, and
schedule. Saved plan and configuration evidence rejects duplicate keys, nonfinite
values, and oversized files. Schedule status reports unavailable evidence for
duplicate run IDs or impossible timestamps.

The workflow checks reachable Git history and the checkout for credentials
with a checksum-pinned scanner. The deployment also verifies the
Databricks CLI release checksum before it receives workspace credentials. Credential values, findings, and reports
stay out of GitHub Actions logs and artifacts. A detected match stops the
workflow for local redacted review. The dependency audit checks the resolved
test packages and the app dependency manifest against public advisories.

The notebook contract tests reject classic Spark access, unsupported
streaming and caching calls, DBFS root dependencies, retention safety
bypasses, and additional SQL warehouse creation. Reported driver collections
and cross joins need a code review of their actual input bounds. An
authenticated preview checks environment dependencies, protected resource
bindings, and live bundle plan actions using the deployed target. The workflow
summary records the exact commit, bundle target, operation, and completion
time.

## Job runtime limits

The job deadline now covers the configured critical retry path plus at least ten
minutes of orchestration allowance. Explicit retry policies and disabled notebook
auto-optimization prevent unbudgeted serverless retries. See the exact per-project
budgets and limits in [the shared release contract](PORTFOLIO_RELEASES.md#timeout-and-retry-budgets).
Task timeout and retry settings are checked against live readback; finite deadlines
can still be reached under queue or compute delays.

## App dependency updates

Edit the [app dependency inputs](../extensions/app/src/requirements.in) and rebuild the
[app lock](../extensions/app/src/requirements.txt) for Databricks Apps on Linux and Python 3.11.
Run the hash-verified install, dependency audit, and local app checks before
deploying the app.

```sh
uv pip compile --python-version 3.11 --python-platform x86_64-manylinux_2_28 \
  --only-binary=:all: --generate-hashes --no-header --no-annotate \
  extensions/app/src/requirements.in --output-file extensions/app/src/requirements.txt
```

## Delta migration acceptance

CI uses temporary generated Delta tables to verify a clean install, repeat
setup, an additive column, a legacy reader projection, an incompatible
writer rejection, version restore, and recovery from a partial publication.
Capture the Delta version and verify the existing readers and writers before
an incompatible production change. Approve the migration with a tested
recovery path for the affected tables. Pause or coordinate affected writers
before a state-changing restore. Reverting the Git commit only rolls back
source files and resource settings.

Use a dedicated GitHub environment with an explicit `main` branch rule.
Give its deployment identity access to the bound bundle state and resources
it manages. The Jobs API authentication check proves access to the workspace.
Review effective workspace roles and grants separately.

## Read the scheduled run status

On `main`, run the workflow with `operation=status` to inspect scheduled
job history with read-only Jobs API requests and skips the release test suite. The read-only status path remains available while deployments are locked. It
checks the latest supported daily slot in the schedule’s configured time zone,
allows two hours for delay, and reports a bounded window of up to 25 runs over
eight days. The report keeps manual successes distinct from periodic runs and
retains the last observed periodic failure after later successes. A paused
schedule reports its configured state.

This check reports scheduling activity. The project’s data quality checks
verify whether the published data is current.

## Plan and recovery

Run the workflow on `main` with **operation** set to `plan` for an
authenticated preview. The workflow checks the workspace URL, makes a
read-only Jobs API request, and prints the allowed resource actions. HTTP
errors are reported by status code. The response body and temporary plan
files stay off the workflow log. Use the shared coordinator to deploy a fresh
reviewed plan for the exact validated source commit and verify the live bindings.

| Change | How to verify |
| --- | --- |
| Install | Validate the target and identify the existing workspace resources. A preview can show creation of new keys after all protected keys are bound. |
| Migrate schema | Test the data migration on generated data. Check that the deployment preview proposes an in-place update for each affected bound resource. |
| Repair ownership | Check the live workspace resource `id` and follow this guide’s adoption procedure before retrying. |
| Roll back source | Revert the source commit on `main`, review the preview, then deploy and verify the original bindings. Use the project’s data recovery procedures for persisted Delta state. |


CI checks Free Edition compute settings before applying the saved plan. It stops if an existing workspace ID changes or the
plan contains an unexpected action. New resource keys can be created. After
deployment, read-only smoke checks confirm the existing bundle bindings and
the live job schedules and pipeline settings. The Databricks job keeps
its existing schedule and triggers the pipeline.

Set the Retail repository Actions variable `DATABRICKS_DEPLOY_LOCKED=true` to
block new coordinated mutations. Source validation and read-only status remain
available. A lock cannot stop an in-flight process; wait for or investigate an
interrupted release before resuming. Repository-local locks only gate local
previews. Push-triggered deployment has been removed.

To inspect a blocked deployment, run `databricks bundle plan` with the same
target and identity. To roll back a source or configuration change, revert
the Git commit on `main` and inspect the resulting plan.

The bundle deploys source files to its own workspace root. Databricks Git
folders are independent checkouts. A jobs/pipelines deployment does not pull
changes into those folders.


## Recover or adopt bundle ownership

The existing resources are already bound. Use these commands only for a confirmed ownership recovery or an adoption. Use target `ci`. The scheduled job and Lakeflow pipeline keep their workspace
identities. Verify the live pipeline's catalog, schema, and reset/refresh
settings before the first deployment. Use the same deployment identity for
all commands.

```bash
databricks bundle validate -t ci
databricks bundle deployment bind careflow360_job 484367296292508 -t ci
databricks bundle deployment bind hospital_pipeline dde7c33b-8715-4666-8f6b-ad2af0848966 -t ci
databricks bundle deployment bind bronze_schema workspace.careflow360_bronze -t ci
databricks bundle deployment bind silver_schema workspace.careflow360_silver -t ci
databricks bundle deployment bind gold_schema workspace.careflow360_gold -t ci
databricks bundle deployment bind pipeline_schema workspace.careflow360 -t ci
databricks bundle deployment bind landing_volume workspace.careflow360.landing -t ci
databricks bundle deployment bind triage_experiment <existing-experiment-id> -t ci
databricks bundle plan -t ci
```

Find the experiment ID for `/Workspace/Users/<deployment-user>/careflow360/triage_experiment`
in the MLflow experiment UI. If a resource is already tracked by a different
bundle deployment, reconcile its state ownership before binding it here. The
first deployment switches job notebook paths to the uploaded bundle source
and retains the daily 02:00 UTC schedule. Review the first run before
archiving any standalone notebooks.

### App aggregate result integrity

The App validates environment binding types and directly constructed settings,
rejects raw whitespace/control characters in workspace URLs, rejects duplicate
case-insensitive result names, and verifies each section's exact aggregate
schema before display. Boolean counts and blank/non-string chart labels are
withheld. Offline tests cover the seven guards. This does not certify live App
permissions or change the deployed App.

For read-only DBU attribution across the three project jobs, see the
[Project Run Consumption dashboard](PROJECT_RUN_CONSUMPTION.md).

Schedule reporting accepts only history for the requested job. A run counts as
successful after Databricks reports both termination and success.

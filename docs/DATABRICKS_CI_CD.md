# Deploy to Databricks Free Edition from GitHub

`databricks.yml` defines bundle targets and includes the resource YAML in
`resources/`. Job tasks and Lakeflow source paths are versioned with their
notebooks. GitHub Actions runs the repository tests on pull requests and on
`main`. With deployment enabled, a successful `main` run validates the bundle,
plans the changes, and applies that exact plan. The deployment uses serverless
compute and does not start a job or pipeline run.

## Credential scan

CI retries the pinned Gitleaks download up to twice for transient HTTP failures,
timeouts or refused connections. A failed download or checksum mismatch blocks
validation. Both Git history and the current checkout must pass the scan.

## Deployment status

The existing job and pipeline are bound to `ci`. Pipeline deployment mode comes from the bundle target. Development targets retain development behavior and keep their schedules paused and can be run manually. The bound `ci` target keeps its existing enabled daily schedule. Run **CareFlow360 repository checks** manually on `main` to deploy on demand. Automatic deployment on pushes to `main` requires the repository opt-in below. If the workflow is blocked, follow the [reviewed manual deployment from main](DATABRICKS_WORKSPACE_SYNC.md#step-2--deploy-the-existing-bundle-from-github-main).

The protected triggered pipeline uses the Databricks CURRENT runtime channel. The release check rejects Preview in the resolved bundle, saved plan, and live pipeline readback. A missing channel uses the Databricks CURRENT default.

## One-time setup

1. Use Databricks CLI 1.32.0. Authenticate to the Free Edition workspace as the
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
4. Run the repository checks workflow manually on `main` to verify deployment.
   To opt in to deployments on future pushes, set the repository Actions
   variable `DATABRICKS_DEPLOY_ENABLED` to `true`.

## Public source refresh

The publisher uses one two-minute polling budget per statement after submission and caps each poll request timeout to the remaining time. If polling stops before SQL reaches a terminal state, it requests cancellation and the workflow fails. Cancellation can race a commit. Before replaying a failed publication, inspect the logged statement ID and the latest snapshot or history receipt.

The snapshot and history stages are attempted independently. A failed source or write stays visible as a failed workflow after both paths are attempted. Publication still requires the exact current main commit and its successful validation. The refresh allows up to fifteen minutes of polling delays for the exact main push run or its required job to appear and pass. A completed run without the required job, failed or ambiguous evidence, or an advanced main branch blocks publication. The workflow has a 35-minute overall limit.

**Refresh public source data** runs Fridays at 21:37 UTC. To run it on demand, select the
workflow in GitHub Actions and dispatch it from `main`. It uses the existing
`databricks-free` environment and honors the repository variable
`DATABRICKS_DEPLOY_LOCKED`. Set that variable to `true` to pause new writes.

The runner installs a hash-pinned DuckDB wheel from PyPI in a temporary Python
environment. It fetches and validates the bounded snapshot and stages the history
Parquet in temporary runner storage without Databricks credentials. The job has
a 20-minute deadline. Before publication, it requires a successful
`static-validation` job on the latest push validation attempt for the exact
current `main` commit. If validation is pending or `main` advances, dispatch
the workflow from the current `main` after validation passes. The final step
uses the environment credentials to publish the snapshot first and the history
second to the dedicated Databricks volume. A history publication failure fails
the run and can leave the snapshot updated. Check the publish step before
re-running from the validated `main` commit.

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

After the release step starts, its Actions summary records the exact run and
attempt, saved-plan validation, core apply completion, and the read-back result.
The summary identifies which stage failed. An apply that completed before a
read-back failure still needs live verification.

The saved-plan guard and live read-back compare each protected job task's
notebook and source, environment, or bound pipeline and refresh setting with
the resolved target. Matching job IDs and task names cannot certify the
correct executable targets on their own.

The installer retries transient download errors at most twice using the official
Databricks CLI release and a bounded time budget. The same pinned checksum
must pass before extraction. A checksum mismatch stops installation.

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

The static driver-read check treats a literal DataFrame limit as a row bound
when it follows the last operation that could add rows. A join, union,
generator expression, or unknown transform after a limit needs review before
collecting its results. Plain column-name projections and filters preserve the
limit for this check.

## Job runtime limits

The static compatibility suite lists SQL CROSS JOIN review candidates with
file and line locations. Review the cardinality and input bounds for each
candidate. Intentional, bounded joins remain supported.

The bundle caps each run at 50 minutes with one concurrent run and queueing enabled.
Per-attempt limits are 30 minutes for Lakeflow, 25 minutes for model training and
scoring, 15 minutes for maintenance, and 10 minutes for each other task. The
configured maxima along generation, Lakeflow, presentation, model, validation
and maintenance add up to 100 minutes. Policy generation runs in parallel with
the model task. The 50-minute job deadline still applies, so a downstream task
may receive less than its own limit. The job and task limits remain unchanged.

Validation checks the actual dependency graph, rejects invalid or unbounded retry
settings, and recomputes the longest path using configured attempts. A task's
contribution is its first attempt's timeout plus `max_retries` times the larger
of its timeout and the configured start-to-start retry interval rounded up to
seconds. The guard flags growth beyond the reviewed attempt envelope and compares
retry intervals and serverless auto-optimization before apply and during live
readback. Databricks can add serverless automatic retries. The calculated
100 minutes covers configured attempts and does not predict runtime or guarantee
that all attempts fit into one run. Inspect the failed task and its recovery
state before repairing a timed-out run.

On December 12, 2026, the existing 02:00 UTC scheduled run completed successfully
in 531 seconds. All seven tasks succeeded on the first attempt. The run records
observed performance for that execution. [Periodic Databricks run](https://dbc-11dcf304-ed66.cloud.databricks.com/jobs/484367296292508/runs/893219987763963) · [Databricks task retry and timeout semantics](https://docs.databricks.com/aws/en/jobs/configure-task) · [Serverless automatic retries](https://docs.databricks.com/aws/en/jobs/run-serverless-jobs)

## App dependency updates

Edit the [app dependency inputs](../extensions/app/src/requirements.in) and rebuild the
[app lock](../extensions/app/src/requirements.txt) for Databricks Apps on Linux and Python 3.11.
Run the dependency audit and the [hash-verified install and Flask checks](../extensions/app/README.md#optional-flask-checks) before deploying the app.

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

The protected task check verifies notebook base parameters in the saved plan and
the live Jobs response. The protected schedule, execution dependencies,
queue, concurrency, retries and timeouts are compared before applying the
plan and after deployment. Differences stop validation without logging parameter
values. Databricks may omit an empty parameter map.

## Read the scheduled run status

The status report uses the two-hour observation window after the expected daily tick. A periodic run that starts later remains visible in history without certifying the expected slot.

On `main`, run the workflow with `operation=status` to inspect scheduled
job history with read-only Jobs API requests and skips the release test suite. The workflow
uses a separate
concurrency group and remains available while deployments are locked. It
checks the latest supported daily slot in the schedule’s configured time zone,
allows two hours for delay, and reports a bounded window of up to 25 runs over
eight days. The report keeps manual successes distinct from periodic runs and
retains the last observed periodic failure after later successes. A paused
schedule reports its configured state.
A full history window whose oldest run starts at or after the expected slot
reports `HISTORY_LIMIT_REACHED` when a periodic run was not observed. Other runs
at that same timestamp could be outside the window. Malformed cron or timezone
metadata reports `SCHEDULE_NOT_EVALUATED`.

The status workflow also reads the latest successful periodic run by ID and
reports successful task execution times when Databricks returns matching run
metadata and a complete task list. Task durations exclude queue time and can
overlap when tasks run in parallel. For DBUs, use the separate billing dashboard.
The project’s data quality checks verify whether the published data is current.

## Plan and recovery

Run the workflow on `main` with **operation** set to `plan` for an
authenticated preview. The workflow checks the workspace URL, makes a
read-only Jobs API request, and prints the allowed resource actions. HTTP
errors are reported by status code. The response body and temporary plan
files stay off the workflow log. Select `deploy` to generate a fresh plan,
check the same restrictions, apply it, and verify the live bindings.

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

Set the repository Actions variable `DATABRICKS_DEPLOY_LOCKED=true` to block
both manual dispatch deployments and automatic push deployments. Repository
validation still runs. Cancel any deployment workflow already queued or
running and check its Databricks state before resuming deployments. Clear the
lock to allow deployment again. Keep `DATABRICKS_DEPLOY_ENABLED=true` only
when pushes to `main` should deploy automatically.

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

The read-only status report shows the latest successful scheduled run separately
from successful runs across all triggers, so a manual run cannot establish fresh
scheduled output. If two periodic runs for the latest slot have the same start
time, the report retains observed success and failure IDs and marks the slot's
ordering as ambiguous. Dataset freshness is a separate check.

## Verify the serverless environment specification

The saved-plan guard and post-deployment readback compare job environment specifications as well as task `environment_key` references. A matching key alone does not prove that the runtime version or dependencies match the reviewed bundle. Changed or missing environment declarations, duplicate keys, altered dependencies, and conflicting runtime aliases stop verification. This guard performs no deployment or runtime mutation.

The comparison accepts reordered declarations and pinned pip dependencies, omitted versus empty dependency lists, and the documented legacy `client` alias when it agrees with `environment_version`. Java dependency order is retained. Jobs that use notebook environments without an explicit job environment keep that behavior. The guard compares all specification fields; it does not attest the installed packages or the contents of a referenced custom base-environment file. Those require separate native evidence. See the official [Jobs environment schema](https://docs.databricks.com/api/jobs/v2/get-job) and [serverless environment configuration](https://docs.databricks.com/aws/en/compute/serverless/dependencies).

Generated regression tests exercise changed specifications through saved update, saved skip and readback paths. No live settings, dependency pins, resource bindings or schedules are changed by this correction.

The read-only schedule reporter treats an absent or malformed schedule object as `SCHEDULE_NOT_EVALUATED`, while retaining independently observed prior run failures. Invalid metadata never establishes a missed schedule or successful execution, and the reporter does not change schedules.

The required repository check exercises the public history Parquet contract with its hash-pinned DuckDB dependency on Python 3.12. A wheel installation or import failure fails this check.
The read-only schedule diagnostic uses a single UTC cutoff for its bounded Jobs history. It reports tied periodic timestamps as ambiguous, and a terminated run without a result as unavailable rather than as a failed execution.

The root bundle requires CLI 1.32.0 or newer for local validation. CI pins exactly 1.32.0; generate a fresh plan with that version. The release guard requires integer plan version 3 and object-shaped entries. It rejects ID-changing updates on every resource: `changes_id` must be absent or boolean `false` on both entries and individual field changes. Do not edit or reuse older plans. The guard checks both the current binding and any explicitly proposed identity before an in-place update.

The credential check validates one bounded Jobs API response. Error-shaped payloads, ambiguous JSON, and malformed job identities cannot certify authentication.
The public refresh checks the push run and attempt again just before credentialed publication. If GitHub starts a rerun during validation, publication waits for evidence from the new attempt within the existing time budget.

The schedule diagnostic checks recognized trigger and terminal-result evidence. Unknown trigger values cannot establish an absent run, and a successful job with a contradictory task state yields no task timings. When Databricks provides a complete retry sequence, the diagnostic reports the successful attempt duration and the number of preceding unsuccessful attempts.

The job guard checks inherited job parameter defaults, task and job compute overrides, and extra pipeline-task options before apply and during readback. A serverless notebook cannot be certified from its path alone if the execution settings differ.

Schedule diagnostics require valid lifecycle, duration and completion chronology. A periodic run that succeeds with task failures is reported separately from full success.

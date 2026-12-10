# Deploy to Databricks Free Edition from GitHub

`databricks.yml` defines bundle targets and includes the resource YAML in
`resources/`. Job tasks and Lakeflow source paths are versioned with their
notebooks. GitHub Actions runs the repository tests on pull requests and on
`main`. With deployment enabled, a successful `main` run validates the bundle,
plans the changes, and applies that exact plan. The deployment uses serverless
compute and does not start a job or pipeline run.

## Deployment status

The existing job and pipeline are bound to `ci`. In the December 2026 check, GitHub ran source validation and skipped the Databricks deployment step. The `databricks-free` GitHub environment was absent, and the connected account received HTTP 403 when configuring it. Use the [reviewed manual deployment from main](DATABRICKS_WORKSPACE_SYNC.md#step-2--deploy-the-existing-bundle-from-github-main) while repository administration resolves the environment setup.

## One-time setup

1. Use Databricks CLI 1.30.0. Authenticate to the Free Edition workspace as the
   user who owns the current deployment. The bundle state and workspace paths
   are scoped to that identity. Use the same identity in GitHub Actions.
2. Check the existing resource ownership and run the adoption checks below.
   Review the full plan before enabling CI, especially notebook paths, catalog
   and schema, pipeline settings, and job schedules. Bind only resources that
   are not already managed under the intended target and workspace root.
3. In GitHub, create the `databricks-free` environment and restrict deployments
   to `main`. Set environment variable `DATABRICKS_HOST` to the workspace URL
   and environment secret `DATABRICKS_TOKEN` to a Databricks personal access
   token for the deployment identity. Keep the token in GitHub Secrets.
4. Set repository Actions variable `DATABRICKS_DEPLOY_ENABLED` to `true`. Run
   the repository checks workflow manually on `main` to verify the first
   deployment. Future merges deploy automatically after the tests pass.

## Plan and recovery

New resource keys in `resources/*.yml` can be created automatically. CI stops
if a known existing resource would be created again, or if the plan would
delete or replace a resource. Keep resource keys stable. To inspect a stopped
deployment, use `databricks bundle plan` with the same target and identity. To
roll back a YAML or notebook change, revert its Git commit on `main` and
inspect the resulting plan. To keep CI changes from affecting the workspace
during maintenance, disable the repository deployment variable.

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

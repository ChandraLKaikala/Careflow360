# CareFlow360 deployment safety checklist

**Current issue-reconciliation follow-up:** reviewed canonical `main` `bd70a9b6a6be7c6326bf6613d512e185041adca3` (local artifact `23eab12405d24e8f4d59a1b4ff7a2694de9c6e64`, identical tree `c984c6554da457c0b14bd0161a2d3cf2693f0e9c`) on `audit/2026-12-14-careflow-issue-reconciliation`. Corrected canonical source `d36aaf00bc9f3c939ed010a69cbaeca4c32e1fb7` and local source `dea388549396a1d79c4f054e6b1f0eb5debdd6be` share tree `dcf416f7b1352be118860ada6329b86a4fbc5f4e`. **CF-014, CF-015 and CF-016 (all P2) are corrected and verified within generated local scope.** The [current validation receipt](docs/audit/2026-12-14/issue-reconciliation-validation.json) binds source digests, before/after behavior and exact commands. Totals: **16 confirmed findings / 15 repository corrections / CF-008 active migration blocked; P0 0 / P1 6 / P2 9 / P3 1**. Current native calls: **0**. The [61 Care tracker requirements](docs/audit/2026-12-14/issue-requirements-reconciliation.json) are mapped individually and are not 61 new defects. Their current dispositions are 51 implemented with native verification required, seven explicitly blocked and three verified local/document contracts.

The targeted runs pass **108 main case executions** (28 lifecycle, 37 release guard, 15 schedule report and 28 historical-requirement follow-up cases), with **124 recorded lifecycle subtests**; the independent seven-case rerun and 22 additional metadata probes are recorded separately. Exact resulting-head GitHub Actions remains a publication gate. The approved Databricks connector is disabled by the administrator; no alternate access was attempted. All schedules, active profile, core notebooks/model, pipelines, resource IDs, data and checkpoints remain unchanged. Earlier test/runtime numbers below retain their historical revision scope.


## Current issue-reconciliation prerequisites

- Regenerate native/cutover/lifecycle evidence under the new helper source digest; do not relabel an old receipt. Confirm actual Jobs status/attempt/repair metadata on an authorized isolated original run.
- Keep the optional lifecycle inactive until acceptance. Repairs or retries of its presentation task are not automatic recovery. If submission acknowledgement is uncertain, pause writers and inspect retained update evidence before any approved new original run.
- The run-state checks are bounded metadata fences, not an external writer lock. Do not force disabled maintenance or independently invoke a lifecycle task to circumvent them.
- Require the exact-head protected validation job and reviewed bound deployment plan. CF-014 verifies declared job environment metadata; installed/transitive packages and custom base-file contents need separate evidence.
- Preserve the existing `ci` job `484367296292508`, pipeline `dde7c33b-8715-4666-8f6b-ad2af0848966`, seven task keys, 02:00 UTC schedule, paused isolated targets and all existing checkpoints. No deployment approval is inferred from a local test.

## New guard prerequisites

- Obtain fresh current-source verifier and native-protocol receipts. The changed helper manifest intentionally invalidates earlier receipts; do not edit hashes to relabel old evidence.
- Before any approved native update, compare both pipeline destinations and effective `careflow.catalog`/`careflow.schema` settings, including actual defaults. Candidate schema must be explicit. Compare original Bronze `careflow.landing_volume` (default `landing`) to the bound generator's catalog/schema/volume and job overrides. A mismatch blocks; it does not authorize configuration changes.
- During lifecycle preparation, read all twelve consumer view identities/types, owners, direct ACLs, complete columns and exact definitions twice. Capture a fresh inverse if anything changed. Continue to revalidate immediately before separately approved application; two snapshots are not a lock and cannot cover later concurrent edits.
- Preserve job/pipeline IDs, all seven task keys, the active legacy profile and schedules, model blob, history and checkpoints. This change adds no live request in the default inactive flow and performs no migration.

## Format3 acceptance prerequisite

Regenerate both verification receipts and the prepared draft with current source. Do not relabel an old receipt or edit a hash to bypass missing output evidence. Missing UC table identity/type/pipeline/schema or streaming-table history access blocks preparation. Materialized views have no added time-travel requirement. The metadata/API shape, source equality and actual freeze must be confirmed natively; offline doubles cannot establish them. Conservative SQL-token comparison may reject an unfamiliar view definition for investigation, while retaining the original exact inverse. No guard authorizes DDL or removes the separate approval requirement.

## CF-008 concrete migration gates

- Confirm authorized read-only access and actual Free Edition pipeline capacity first. The documented one-pipeline-per-type limit can prevent a second same-type candidate; do not delete, replace or rebind the existing pipeline to make room. Candidate creation/execution needs separate approval even with synthetic inputs.
- Export the actual deployed Silver/Gold/presentation sources and compare them to the local manifest in fresh format3 receipts. Local module hashes alone do not prove deployed bytes or runtime compatibility. Record native runtime and Delta versions.
- Preserve job `484367296292508`, pipeline `dde7c33b-8715-4666-8f6b-ad2af0848966`, seven tasks and 02:00 UTC. An approved maintenance pause is a separate schedule action; this repository work did not pause it.
- Freeze all writers/direct updates, including direct streaming-table DML and maintenance; capture each retained Bronze UUID/version plus all compared output UUIDs/types/schemas/owning pipelines and the nine stream Delta versions. Require both pipelines explicitly triggered, idle and at completed incremental updates. Perform two candidate updates with the same sources, exact output schemas, zero unexplained bidirectional differences and no conflicting persistent event identity.
- Record real state-row/eviction/memory/duration metrics, native Delta event-order seeding and late/restart/replay behavior. A recovered late row changes expected output and requires an explicit reviewed reconciliation decision; the strict equality gate remains in place.
- Prepare the twelve-view private draft using actual bound presentation parameters and confirm `python scripts/prepare_bounded_state_cutover.py --verify-plan bounded-state-cutover.json` locally. Re-read live Bronze/output snapshots, pipelines, job, views and grants immediately before any separately approved DDL; checks are not a lock or an atomic release.
- Before routing consumers or resuming the existing schedule, execute only the separately approved existing-resource native protocol and prepare the now-implemented `prepare_bounded_state_lifecycle.py` artifact. It supplies complete inactive job apply/inverse requests, a collision-checked original-Bronze-vitals alias and twelve exact consumer changes. The optional presentation hook preserves those routes, checks both persisted and actual run-task settings, refreshes the candidate once and reconciles retained history. The default contract stays empty; preparation applies nothing.
- Rehearse apply/inverse on approved isolated consumers; verify identity, owner, grants, schema, full data, dashboard/Genie queries and unchanged model features. Keep original producers/checkpoints/history available throughout. Any failed gate leaves readers on the original route.

Both complete generated job settings and their exact inverse pass the CLI 1.30.0 JSON schema offline, including the documented `pipeline_task.refresh_selection` property. Source-level support does not prove native flow selection, current source exports, parameter readback, helper working directory, SDK authentication or time-budget acceptance. Keep presentation retries disabled, the seventh maintenance task disabled with retention false, and all writers serialized. Official `Task.disabled` is a GA boolean in that historical schema; actual run snapshots must retain the flag. Forced partial task selection, repair rerun_tasks and direct maintenance execution require separate review and can still violate the frozen-version precondition. A normal bundle deployment would restore legacy routing unless this approved lifecycle is explicitly retained in the reviewed plan.

The resulting draft is **IMPLEMENTED — NATIVE VERIFICATION REQUIRED**, with actual migration **BLOCKED**. No new core deployment is necessary merely to run offline tests or review the helper changes. Current `DATABRICKS_DEPLOY_ENABLED`, `DATABRICKS_DEPLOY_LOCKED` and effective environment policy remain unverified; source guards plus one skipped deployment job do not establish their values.


**Initial-audit source/test commit (historical):** `aa2077bd9a96d654e3258d09b91c0214af9c48ff` (tree `5d7a458ff1f49cd709fa6cf04b5d953a04e857e8`). Remote source-equivalent commit: `4b830945ed65c686113721f1980ffbb71576aaa8`, with the identical Git tree. That initial Git-tree mapping is historical; current migration-helper revisions are identified above.

This is a review checklist, not deployment authorization. Audit branch `audit/2026-12-14-careflow360` is based on `5f900465aec7085f9190d2de9eb5e2fb8b3dcc58`. No live mutation was performed.

## Protected source contract

| Item | Source/documented value | Current verification |
| --- | --- | --- |
| Active bundle target | `ci`, production mode, Git branch `main` | Source checked; live state BLOCKED |
| Existing job | `484367296292508`, CareFlow360 Daily Incremental Pipeline | Source guard/document agreement; current API readback BLOCKED |
| Existing pipeline | `dde7c33b-8715-4666-8f6b-ad2af0848966`, CareFlow360_DAB_Pipeline | Source guard/document agreement; current API readback BLOCKED |
| Schedule | `0 0 2 * * ?`, UTC, enabled in base/ci contract | Source unchanged; no schedule update |
| Task graph | Seven tasks; model and policy branch after views; validator then maintenance | Parsed job YAML semantically unchanged |
| Concurrency/queue | One concurrent job run; queue enabled | Source checked; no global external writer lock |
| Pipeline mode | Serverless, CURRENT channel, triggered; normal incremental refresh | Source unchanged; native settings BLOCKED |
| Checkpoint-owned tables | Nine streaming tables with `pipelines.reset.allowed=false` | Source unchanged; no checkpoint touched |
| Pipeline/landing | `workspace.careflow360`, landing volume `landing` | Source unchanged; live grants/assets BLOCKED |
| Presentation schemas | `careflow360_bronze`, `careflow360_silver`, `careflow360_gold` | Source unchanged |
| Dev/free | Separate pipeline/presentation schemas, experiment suffixes and bundle roots; PAUSED | Source checked; do not create additional live duplicates |
| Model notebook digest | `59051d324200d5c5cc83bc3a2b9014c3378d1af97612e67415eb3b92a0c0c7fe` | Exact Git blob/current bytes/bundle variable match |
| Model environment | Version 6; MLflow-skinny[databricks]3.18.1, SDK0.174.0, sklearn1.7.2 | Pins unchanged; actual managed transitives BLOCKED |
| Standalone dashboard | Historical ID `01f1d736e970117691b85864cd342c10` | Export excluded from bundle; current publication/credentials BLOCKED |
| Genie/app | Independently managed configuration and optional app bundle | No live updates; effective IDs/grants/resource bindings require readback |

Root evidence confirms byte-identical main bundle, UC/pipeline resources, model and Bronze/Silver sources, plus semantic equality of job YAML. [Receipt](docs/audit/2026-12-14/root-review-and-validation.json).

## Before any approved core deployment

- Restore authorized read-only Databricks access; do not work around an administrator-disabled connector.
- Read existing job/pipeline settings, effective schedule, active runs, bundle state and deployment owner/root. Compare actual deployed source with the reviewed commit and exact model digest.
- Confirm seven tasks, dynamic run/start/replay parameters, one concurrent run, triggered pipeline and checkpoint properties. Inspect last successful/failed updates and unresolved backlog.
- Use the project-pinned CLI 1.32.0. Authenticated `bundle validate -t ci` and a concrete saved `bundle plan -t ci` must succeed. Offline schema validation is insufficient.
- Confirm the plan retains the **same job/pipeline/resource IDs** and proposes no create/destroy/replacement of existing managed resources. Stop on an unbound or drifted plan.
- Confirm exact approved Git source and branch protections/required checks. This audit did not merge or authorize deployment from the review branch.
- Preserve current settings, published dashboard revision and source commit as rollback evidence. Keep existing checkpoints, historical tables and model artifacts intact.
- Obtain explicit deployment approval for that reviewed plan. Coordinate shared Free Edition workload timing and active manual writers.

## Consumer publication and migration prerequisites

Dashboard changes are not included in the core bundle. Read its current embedded-credential identity, sharing and dataset grants; compare ten dataset outputs and rendered field bindings using aggregates. Publish only the approved export to the same dashboard ID, preserving authorized sharing. Genie needs its current space ID/ETag and benchmark answers; applying serialized JSON requires separate approval. App deployment similarly requires approved bound warehouse/table resources and least-privilege service-principal grants.

CF-008 requires a separate migration decision. Do not switch legacy state operators, reset/relocate checkpoints, full-refresh streams or delete history. Use the existing fresh `_state_v2` design only with approved namespace/quota capacity, native closed-interval parity, restart/late-event checks and a consumer rollback path. The user has not approved that migration.

## Post-deployment acceptance, if approved later

Read back source/settings and exact model digest. Run only the approved generated cohort, repair using its original manifest, reconcile all four streams and patient/encounter prediction coverage, and verify required rejection assets. Confirm Gold count semantics, source/query dashboard parity and nonnegative/eligible occupancy evidence. Record source/runtime/Delta versions, job/pipeline run IDs, commands and failures. Observe scheduled completion separately; a passing deploy/CI run does not establish runtime acceptance.

[Free Edition limits](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations) apply at account level: five concurrent job tasks, one pipeline per type, one 2X-small warehouse, bounded app lifetime/count and no SLA. Existing schedules are staggered with Retail and DrugSafety, but source schedules alone do not prove no quota overlap. No paid resource is introduced by these corrections.

**Current readiness:** repository changes are reviewable; authenticated plan/native/consumer/security acceptance is BLOCKED. Outstanding approvals are core deployment, independent consumer publication, any live permission change, and any isolated state migration/runtime mutation. No approval is requested merely to complete the already-authorized source review.

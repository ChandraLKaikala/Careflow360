# CareFlow360 rollback plan

**Current issue-reconciliation follow-up:** reviewed canonical `main` `bd70a9b6a6be7c6326bf6613d512e185041adca3` (local artifact `23eab12405d24e8f4d59a1b4ff7a2694de9c6e64`, identical tree `c984c6554da457c0b14bd0161a2d3cf2693f0e9c`) on `audit/2026-12-14-careflow-issue-reconciliation`. Corrected canonical source `d36aaf00bc9f3c939ed010a69cbaeca4c32e1fb7` and local source `dea388549396a1d79c4f054e6b1f0eb5debdd6be` share tree `dcf416f7b1352be118860ada6329b86a4fbc5f4e`. **CF-014, CF-015 and CF-016 (all P2) are corrected and verified within generated local scope.** The [current validation receipt](docs/audit/2026-12-14/issue-reconciliation-validation.json) binds source digests, before/after behavior and exact commands. Totals: **16 confirmed findings / 15 repository corrections / CF-008 active migration blocked; P0 0 / P1 6 / P2 9 / P3 1**. Current native calls: **0**. The [61 Care tracker requirements](docs/audit/2026-12-14/issue-requirements-reconciliation.json) are mapped individually and are not 61 new defects. Their current dispositions are 51 implemented with native verification required, seven explicitly blocked and three verified local/document contracts.

The targeted runs pass **108 main case executions** (28 lifecycle, 37 release guard, 15 schedule report and 28 historical-requirement follow-up cases), with **124 recorded lifecycle subtests**; the independent seven-case rerun and 22 additional metadata probes are recorded separately. Exact resulting-head GitHub Actions remains a publication gate. The approved Databricks connector is disabled by the administrator; no alternate access was attempted. All schedules, active profile, core notebooks/model, pipelines, resource IDs, data and checkpoints remain unchanged. Earlier test/runtime numbers below retain their historical revision scope.


## Current guard reversal and uncertain-run recovery

CF-014, CF-015 and CF-016 change repository verification/reporting only; no live rollback is needed. A source reversal must keep the guard/helper, behavioral regressions and runbook coordinated and requires normal branch review. Reverting restores the confirmed gaps, so old tooling must not certify a migration. Preserve the before/after receipts.

If an approved future optional lifecycle encounters cancellation, repaired/retried metadata or an uncertain candidate POST, stop automatic recovery. Pause the same job and external writers; retain the run, its output, candidate update identity, source snapshots and all checkpoints. Inspect whether submission actually occurred and complete retained-history/native reconciliation before separately approving a fresh original run or the existing inverse. Do not force disabled maintenance or use a task repair to bypass the original-attempt gate. The unchanged historical/cutover rollback conditions below remain mandatory.

## Prior preflight guard reversal

A reviewed source reversal of CF-012/013 must keep the four helper modules and their tests coordinated. It would reopen stale inverse preparation and unchecked effective read paths, so retain all regression evidence and do not use the older tooling to approve a migration. No workspace rollback is needed for these repository-only changes; no live request was made. Previously generated native/cutover/lifecycle artifacts must be regenerated under the selected reviewed source, never repaired by editing a digest.

For a future approved apply/inverse, the freshly captured original view text, full column metadata, identity, owner and direct grants must still match immediately before execution. The new two-read fence complements that existing operator check; it does not replace it or serialize external writers. Preserve all data and checkpoints and stop if current state differs. The operational inverse below remains conditional on native parity and approval.

## Prior lifecycle source and operational inverse

The lifecycle source commit adds optional helpers/tests and an empty-by-default notebook branch. If it is rejected before deployment, revert that coordinated source change through a new review commit; retain test/failure evidence. The active pipeline/model/resource configuration has not changed. Removing helpers after a separately approved lifecycle was installed would break the bound contract, so first follow the reviewed operational inverse below.

`prepare_bounded_state_lifecycle.py` writes the exact original paused `job-inverse.json`, twelve reverse consumer definitions and explicit rollback prerequisites. After an approved cutover, pause the same job and all manual writers, then incrementally catch up the retained original pipeline without reset/full refresh. Require fresh complete legacy/candidate retained-history parity and current source/consumer identities before restoring only applied consumer changes in reverse order. Restore exact original job settings while still paused; verify every source, route, owner/grant/schema and model digest before separately approved resume of the unchanged 02:00 UTC schedule. Retain the unused candidate alias/output tables and every checkpoint; no DROP or history deletion is part of the inverse.

A genuine newly recovered late event can prevent legacy parity and therefore block rollback pending an explicit historical reconciliation decision. A failed native update can partially advance independent tables; source reversal does not undo committed data. The generated inverse is concrete, but neither native cutover nor rollback has been executed. See [the detailed lifecycle runbook](docs/REPLAY_RECOVERY.md#late-exceptions-and-rollback).

## Earlier guard source and migration rollback

The new receipt/preparation changes are repository-only. A reviewed reversal of earlier replayed source `52a800b1f671721ed9cafed8cb2a079aa7964eba` must keep helpers/tests coordinated and retain the new failure evidence; it would reopen CF-010/011. Do not accept old format1/2 receipts as current migration evidence or weaken the output/token guards to make a stale plan pass. Retain the new failure evidence and keep the current legacy pipeline/source/default/checkpoints intact. Reverting tooling does not restore or alter workspace data.

For a later approved migration, keep writers and direct pipeline updates stopped in the approved maintenance window; revalidate the fresh format3 artifact, all compared producer identities/owning pipelines/stream versions and all twelve captured view identities, definitions, owners and grants. Apply only explicitly approved view SQL, checking each result. If any view fails, restore **only already-applied** views using their exact captured inverse definitions in reverse application order. The plan's `rollback_order` is the full inverse order; do not execute changes for a consumer that was not switched. Recheck each object's ID/owner/grants/schema and complete legacy-result parity. Leave all sources/candidates/checkpoints/evidence intact.

Resume the original bound schedule only after the legacy producer and original presentation routing are confirmed healthy and no writer conflict remains. A candidate that recovered a previously dropped late event cannot be treated as identical by suppressing the extra row; preserve both snapshots and require an approved reconciliation decision. An invalid checkpoint-format switch is never repaired by deleting the checkpoint. Native cutover, rollback, source export equality and consumer availability are still untested for this commit.


**Initial-audit source/test commit (historical):** `aa2077bd9a96d654e3258d09b91c0214af9c48ff` (tree `5d7a458ff1f49cd709fa6cf04b5d953a04e857e8`). Remote source-equivalent commit: `4b830945ed65c686113721f1980ffbb71576aaa8`, with the identical Git tree. That initial Git-tree mapping is historical; current migration-helper revisions are identified above.

Baseline source: `5f900465aec7085f9190d2de9eb5e2fb8b3dcc58`. Audit branch: `audit/2026-12-14-careflow360`. The audit agents performed no live deployment, data mutation or permission change. Current workspace state and any independent owner actions remain unverified; no global assertion that workspace rollback is unnecessary is made.

## Repository rollback

Keep the audit branch and evidence. If a correction is rejected, create a new revert commit for the relevant change on a review branch; do not rewrite default-branch history. Re-run the affected tests and source invariants before proposing a merge. Do not remove new tests solely to make an older defect pass.

| Change | Safe source reversal | Consequence to acknowledge |
| --- | --- | --- |
| CF-001 Gold counts | Restore prior aggregate expressions in `03_gold.py` | Empty counts become null again; do not change tables/checkpoints |
| CF-002 rejection acceptance | Restore required-asset list only after reviewing the lost gate | Missing rejection evidence can again pass; preserve all rejection data |
| CF-003 dashboard grain | Restore previous exported JSON revision | Prior arrival/prediction denominator defects return; existing IDs/sharing stay intact |
| CF-004 Genie contracts | Restore previous serialized source configuration | Prior fan-out/admission/cardinality issue returns; do not create another space |
| CF-005 legacy helper | Revert helper and coordinated test-call signature changes together | Stale marker/missing provenance remain; the current bound job is unaffected |
| CF-006/007 guides | Revert specific documentation edits if required | Keep clear historical/native scope and avoid reintroducing unsafe setup guidance |

## If an approved core deployment is performed later

Before deployment, save existing job/pipeline settings, plan, deployment owner/root, source commit and notebook digests. If acceptance fails, stop the rollout and inspect completed/failed tasks and committed run evidence. Restore a previously reviewed compatible source/configuration through the **same bound target/resources** after approval, then run only the necessary approved non-destructive repair.

No correction changes model notebook bytes, state schema, table grain, landing identity or stored model lineage. Do not revert the model to an older writer that cannot understand existing nullable lineage/event-ID columns. Preserve numeric model versions and artifacts referenced by historical predictions. Alias changes require a separate verified model rollback approval; this audit changed no alias.

Partial writes are investigated using the original manifest and Delta/history evidence. Restoring source does not undo already committed data. Do not restore/downgrade tables, delete rows, remove model versions, change retention, or reset input/checkpoint state to hide a failed run. Reconcile affected consumers and keep the failure visible until repaired.

## If consumer source is published later

Save the current published dashboard revision, dataset SQL, warehouse binding and credential/sharing settings before the separately approved publication. Roll back by restoring the prior revision on the same ID after approval. Verify aggregates and renderings; preserve pinned historical evaluations and sharing scope.

For Genie, save the existing serialized configuration and ETag and use the same space for approved rollback. For the optional app, retain the previous app build/configuration and resource bindings. Do not rotate or replace live credentials as a side effect of source rollback.

## CF-008 state migration

No migration was performed. An eventual isolated candidate must retain the existing production checkpoint and tables. Keep consumers on the original source until native parity/restart/late-event/consumer recovery checks pass. If the candidate fails, leave its evidence for investigation and keep/rebind consumers to the original approved source; deletion of candidate resources or history still requires separate approval.

## Verify rollback

Recheck unchanged IDs, seven-task graph, 02:00 UTC cron, paused isolated targets, source/model digest, checkpoint properties and protected historical rows. Execute affected local tests, then separately approved native aggregate reconciliation. Record exact source/config versions, run IDs, outcomes and remaining backlog. A rollback is not accepted merely because a deployment command succeeds.

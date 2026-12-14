# CareFlow360 rollback plan

**Current lifecycle follow-up:** canonical GitHub source `c308ae94b9764659036917523b03b7621493661a` and locally tested `090ad5fa0b002577f76b27247ed6026d679d3892` have the identical tree `b777db579a5b8c74369a15e5572a0b895ca89d55`. The isolated branch `audit/2026-12-14-careflow-bounded-lifecycle` starts from owner main `b6859a1a72bc21c704b7458966bd647d63d620a6` after the owner merged [PR176](https://github.com/ChandraLKaikala/Careflow360/pull/176). This follow-up completes opt-in CF-008 lifecycle/orchestration tooling and real local model release-replay verification. The active legacy profile and all bundle/resource/model bytes remain unchanged; native migration is **BLOCKED**. [Current validation](docs/audit/2026-12-14/lifecycle-validation.json), [independent lifecycle review](docs/audit/2026-12-14/independent-lifecycle-review.json), [final maintenance addendum](docs/audit/2026-12-14/independent-maintenance-review.json) and [independent local replay review](docs/audit/2026-12-14/independent-local-replay-review.json) distinguish executed local evidence from unexecuted native actions. Earlier phases below remain historical. The agents did not merge, deploy or modify a workspace; owner push/deployment effects require separate readback.

## Current lifecycle source and operational inverse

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

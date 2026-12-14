# CareFlow360 rollback plan

**Remaining-work follow-up:** starting main `f073e067bdfd0fe45bd5bf4ea8627fcd9f2dc595`; source/test commit `990cc4444f32a87f45ce02a8e9c9c2c4dcd8dac8` on `audit/2026-12-14-careflow-bounded-state-safeguards`. The owner merged [PR174](https://github.com/ChandraLKaikala/Careflow360/pull/174) at 09:52:28 UTC on December 14. The audit agents did not merge or deploy. Observed main CI [49258832129](https://github.com/ChandraLKaikala/Careflow360/actions/runs/49258832129) succeeded with deployment skipped; it predates this follow-up. Existing audit results below are retained historical evidence. [Follow-up evidence](docs/audit/2026-12-14/bounded-state-followup.json) records exact new commands, source hashes and limits.

## Follow-up source and migration rollback

The new receipt/preparation changes are repository-only. Revert source commit `990cc4444f32a87f45ce02a8e9c9c2c4dcd8dac8` through a new review commit if needed; do not reuse old format1 receipts to authorize migration. Retain the new failure evidence and keep the current legacy pipeline/source/default/checkpoints intact. Reverting tooling does not restore or alter workspace data.

For a later approved migration, keep writers and direct pipeline updates stopped in the approved maintenance window; revalidate the fresh prepared artifact and all twelve captured view identities, definitions, owners and grants. Apply only explicitly approved view SQL, checking each result. If any view fails, restore **only already-applied** views using their exact captured inverse definitions in reverse application order. The plan's `rollback_order` is the full inverse order; do not execute changes for a consumer that was not switched. Recheck each object's ID/owner/grants/schema and complete legacy-result parity. Leave all sources/candidates/checkpoints/evidence intact.

Resume the original bound schedule only after the legacy producer and original presentation routing are confirmed healthy and no writer conflict remains. A candidate that recovered a previously dropped late event cannot be treated as identical by suppressing the extra row; preserve both snapshots and require an approved reconciliation decision. An invalid checkpoint-format switch is never repaired by deleting the checkpoint. Native cutover, rollback, source export equality and consumer availability are still untested for this commit.


**Corrected source/test commit:** `aa2077bd9a96d654e3258d09b91c0214af9c48ff` (tree `5d7a458ff1f49cd709fa6cf04b5d953a04e857e8`). Remote source-equivalent commit: `4b830945ed65c686113721f1980ffbb71576aaa8`, with the identical Git tree. Audit evidence/reports are a subsequent commit; runtime source hashes are unchanged.

Baseline source: `5f900465aec7085f9190d2de9eb5e2fb8b3dcc58`. Audit branch: `audit/2026-12-14-careflow360`. No live deployment, data mutation or permission change occurred during this audit, so no workspace rollback is currently necessary.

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

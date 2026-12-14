# CareFlow360 rollback plan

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

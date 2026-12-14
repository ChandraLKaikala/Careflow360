# CareFlow360 remediation report

**Remaining-work follow-up:** starting main `f073e067bdfd0fe45bd5bf4ea8627fcd9f2dc595`; source/test commit `990cc4444f32a87f45ce02a8e9c9c2c4dcd8dac8` on `audit/2026-12-14-careflow-bounded-state-safeguards`. The owner merged [PR174](https://github.com/ChandraLKaikala/Careflow360/pull/174) at 09:52:28 UTC on December 14. The audit agents did not merge or deploy. Observed main CI [49258832129](https://github.com/ChandraLKaikala/Careflow360/actions/runs/49258832129) succeeded with deployment skipped; it predates this follow-up. Existing audit results below are retained historical evidence. [Follow-up evidence](docs/audit/2026-12-14/bounded-state-followup.json) records exact new commands, source hashes and limits.

## Remaining-work implementation

| Item | Implemented behavior | Verification / remaining gate |
| --- | --- | --- |
| CF-008 candidate validation | Reuse existing operators/tooling; compare full history and exact downstream row/schema contracts after checkpoint restart | Two generated local Spark programs pass; active migration still requires native acceptance |
| CF-009 receipt correctness | Reject first empty comparison, duplicate JSON keys, stale/changed source UUID/version, legacy/candidate update/spec and local source drift | Actual baseline empty comparison exits0; current entry point rejects; source/conflict guards exercised |
| CF-009 consumer routing | Match the existing seven-task job, 02:00 UTC schedule, unchanged legacy pipeline and actual view notebook/base parameters/job overrides | Wrong/missing/ambiguous consumer routes fail before artifact output |
| CF-009 reviewable inverse | Prepare twelve exact view changes, capture identity/owner/grants/schema and inverse SQL, exclusive private file, checksum and offline `--verify-plan` | Tampered apply/inverse/routes/inventory/stale artifacts rejected; no DDL executed |

Six files changed in the source commit: the two existing scripts, two existing tests/fixtures and two new narrowly scoped tests. Active source, model, bundle, resource definitions and checkpoints remain byte-identical to starting main. The source fix does not change operator defaults or make multi-view DDL atomic. Format1 receipts must be regenerated under the new checks. A checksum detects unintended changes; it is not a signature or an authorization credential.


A separate reviewer read all six changed source/test files (1,713 current lines), reran 14 focused cases plus 57 subtests, and checked five additional negative cases. All passed; all reviewed hashes match the source commit. [Independent receipt](docs/audit/2026-12-14/independent-bounded-state-review.json). Native execution was outside that review.

**Corrected source/test commit:** `aa2077bd9a96d654e3258d09b91c0214af9c48ff` (tree `5d7a458ff1f49cd709fa6cf04b5d953a04e857e8`). Remote source-equivalent commit: `4b830945ed65c686113721f1980ffbb71576aaa8`, with the identical Git tree. Audit evidence/reports are a subsequent commit; runtime source hashes are unchanged.

Baseline: `5f900465aec7085f9190d2de9eb5e2fb8b3dcc58` on `main`. Review branch: `audit/2026-12-14-careflow360`. All changes are repository-local; current workspace state was not modified.

## Implemented corrections

| Finding | Before | After | Regression/evidence |
| --- | --- | --- | --- |
| CF-001 | Empty aggregate returns null patient counts | Conditional counts yield zero; no-observation average remains null | Three generated real Spark cases, including mixed/null and inactive rows |
| CF-002 | Missing rejection asset can pass required-asset checks | `event_rejections` required in split/unified layout, legitimately empty allowed | Six consumer tests include missing/empty cases across both layouts |
| CF-003 | Arrival event rows counted as encounters; returning predictions collapsed by patient | Distinct encounter measures and matching field references/labels | Actual JSON expressions executed on duplicate/return-visit SQLite fixtures |
| CF-004 | Alert SUM counts discharged or fanned-out rows; inaccurate join cardinalities | Distinct active alert patients and source-aligned training/live-alert relations | Actual measure expression tested with duplicates/discharged/empty fixtures; existing grounding contracts retained |
| CF-005 | Legacy source preflight rejects current model and lacks release identity | Exact Git-blob digest check plus current model/pipeline/replay/job/start/backlog parameters | Real baseline probe, three new behavioral tests and existing planner/maintenance suites |
| CF-006 | Manual setup omits required digest, policy asset and acceptance widgets | Complete isolated replay/model/policy/validation instructions | Source-derived widget/contract comparison; native installation explicitly blocked |
| CF-007 | Guides/presentations overstate counts, clinical/AI/RAG and current runtime evidence | Corrected WHAT/WHY/HOW, grains, seven-task sequence, source/live boundary and cell guide | Full affected-document review, notebook/static/link checks |

The [finding registry](docs/audit/2026-12-14/findings.json) supplies exact baseline paths/lines/cells, root causes, impacts, deployment and rollback implications without duplicating them across reports. Changes to current documentation include README, quickstart, architecture, data dictionary, notebook/step explanations, interview material, public-data notes, troubleshooting and relevant operations guides. Four presentation notebooks remain Markdown-only and use the corrected descriptions. Dated historical ledgers/results are retained under an explicit archive boundary.

## New tests and existing assertions

- `tests/test_audit_consumption_contracts.py`: six tests execute consumer aggregation or real required-asset logic; SQLite is not represented as Databricks SQL.
- `tests/integration/check_gold_count_semantics.py`: three tests run the actual Gold aggregate body in local Spark with generated data.
- `tests/test_legacy_upgrade_provenance.py`: three tests verify exact current source export/digest, reject changed bytes/invalid digest, and check planned identity/idempotence.
- Existing legacy planner and maintenance tests receive the required digest argument and dependency injection. Their previous schedule, pipeline, task-count, maintenance and mutation assertions remain intact.

The initial new-signature test failed on the baseline with TypeError. That is not used as proof of the legacy defect. The separate two-argument baseline probe confirms the missing parameters and obsolete marker directly. All failures and warnings remain in the evidence logs.

## Preserved contracts

The model notebook source, digest, pinned environment, main bundle, UC/pipeline resource definitions and Bronze/Silver sources are unchanged. `resources/03_jobs.yml` has only a corrected comment; parsed YAML is identical. Job `484367296292508`, pipeline `dde7c33b-8715-4666-8f6b-ad2af0848966`, seven tasks, 02:00 UTC schedule, one concurrent run and paused isolated targets are preserved in source.

No tables, model versions, histories, checkpoints, landing files, permissions, sharing settings or published assets were changed. Dashboard/Genie corrections are reviewable source only. The legacy helper remains preview-first and is not the current bound deployment route.

## Blocked correction

CF-008 is an existing legacy-state growth limitation, reproduced locally. Switching the checkpoint-owned operator in place would violate the safety contract. The repository already contains an isolated bounded-state candidate; use that infrastructure after explicit migration approval and native parity/restart/consumer acceptance. No replacement framework or checkpoint reset was introduced.

## Review and release

The entire implementation diff and affected downstream contracts were reviewed. Final local tests passed; native validation remains blocked. Obtain an independent change review, restore authorized workspace read access, compare the concrete bound plan and approve deployment before any live application. Dashboard/Genie publication and any state migration need their own scoped approval. Rollback is described in [ROLLBACK_PLAN.md](ROLLBACK_PLAN.md).

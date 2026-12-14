# CareFlow360 remediation report

**Current guard follow-up:** replayed source `52a800b1f671721ed9cafed8cb2a079aa7964eba` (identical tree to tested `91927b5a2fa50e816b1867cd09825c76f43a48e0`), from owner main `8ba507cf4bdb09b290d3fb9d0e816f44c3e81754` on `audit/2026-12-14-careflow-output-guards`. The narrow adversarial review corrected two additional, reproducible migration-tool defects, CF-010 and CF-011. [Evidence](docs/audit/2026-12-14/bounded-state-followup.json) records the failed probes, 29 passing targeted tests / 95 passing subtests, exact source hashes and preserved active configuration. [Independent review](docs/audit/2026-12-14/independent-guard-review.json) passed 19 cases / 82 subtests; those reruns are not added to the primary total. No new native, Spark, model or full-suite execution is claimed for this guard-only change. Current native migration remains **BLOCKED**. The owner merged [PR175](https://github.com/ChandraLKaikala/Careflow360/pull/175) at 12:31:10 UTC on December 14; the new branch preserves that merge and the earlier review branch. The audit agents did not merge or deploy. The owner push workflow and actual workspace state remain separate verification scopes.

## Current migration-guard corrections

| Finding | Before → corrected behavior | Scope |
| --- | --- | --- |
| CF-010 | Stable Bronze/pipeline identifiers could certify an output changed by direct DML or replacement → Format3 binds all 24 compared relations and checks nine stream Delta versions around comparison and preparation | Local receipt/CLI fixtures; no native data change |
| CF-011 | `patient_ id` and quoted `patient_ id` collapsed to `patient_id` → Conservative token comparison preserves identifier, alias, string and comment boundaries | Exact Python guard plus generated SQL semantics; no live view altered |

Candidate stream versions may advance during the required second equal-output update, but cannot regress or change identity/schema. Legacy versions remain fixed. Materialized views are bound to their UUID/type/owning pipeline and the existing update/specification fences; no materialized-view time-travel or history query is introduced. Old format1/2 receipts must be regenerated under current code. A checksum and local source digest remain integrity evidence, not a signature, writer lock or proof of deployed bytes.

## Remaining-work implementation

| Item | Implemented behavior | Verification / remaining gate |
| --- | --- | --- |
| CF-008 candidate validation | Reuse existing operators/tooling; compare full history and exact downstream row/schema contracts after checkpoint restart | Two generated local Spark programs pass; active migration still requires native acceptance |
| CF-009 receipt correctness | Reject first empty comparison, duplicate JSON keys, stale/changed source UUID/version, legacy/candidate update/spec and local source drift | Actual baseline empty comparison exits0; current entry point rejects; source/conflict guards exercised |
| CF-009 consumer routing | Match the existing seven-task job, 02:00 UTC schedule, unchanged legacy pipeline and actual view notebook/base parameters/job overrides | Wrong/missing/ambiguous consumer routes fail before artifact output |
| CF-009 reviewable inverse | Prepare twelve exact view changes, capture identity/owner/grants/schema and inverse SQL, exclusive private file, checksum and offline `--verify-plan` | Tampered apply/inverse/routes/inventory/stale artifacts rejected; no DDL executed |

At prior source `990cc444`, six files changed: the two existing scripts, two existing tests/fixtures and two new narrowly scoped tests. Active source, model, bundle, resource definitions and checkpoints remain byte-identical to starting main. The source fix does not change operator defaults or make multi-view DDL atomic. Current format3 requires regeneration of both format1 and format2 receipts. A checksum detects unintended changes; it is not a signature or an authorization credential.


At prior source `990cc444`, a separate reviewer read all six changed source/test files (1,713 current lines), reran 14 focused cases plus 57 subtests, and checked five additional negative cases. All passed; all reviewed hashes match the source commit. [Independent receipt](docs/audit/2026-12-14/independent-bounded-state-review.json). Native execution was outside that review.

**Initial-audit source/test commit (historical):** `aa2077bd9a96d654e3258d09b91c0214af9c48ff` (tree `5d7a458ff1f49cd709fa6cf04b5d953a04e857e8`). Remote source-equivalent commit: `4b830945ed65c686113721f1980ffbb71576aaa8`, with the identical Git tree. That initial Git-tree mapping is historical; current migration-helper revisions are identified above.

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

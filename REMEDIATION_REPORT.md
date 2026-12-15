# CareFlow360 remediation report

## Completion of defined offline requirements

Starting from merged main `5d0a5e8eba50b5b07dd99f0f52d9397d69993df2`, the single completion branch extends the existing C37 paired evaluator and export with requested classification/support/confidence evidence and conservative feature/patient/time provenance checks. It retains NULL performance for absent independent labels and never trains or promotes a model. The C06 runbook now states the documented lack of a hard complete-update input cap and gives a supervised, separately approved incremental recovery procedure. The C59 runbook names eight hosted acceptance cases without pretending that local SQL fixtures test Genie answers.

The current [acceptance report](FINAL_ACCEPTANCE_REPORT.md#focused-completion-from-merged-main-5d0a5e8e) and [validation report](VALIDATION_REPORT.md#completion-validation-from-merged-main-5d0a5e8e) record scope and evidence. No new confirmed finding IDs were assigned; totals remain 16 confirmed, 15 direct source corrections and CF-008 requiring native migration acceptance. Existing framework, model, active pipeline/profile, resource IDs, schedules, history and checkpoints remain unchanged. Actual C30/C37/C49/C52 observations, C59/C61 access, historical definitions and native migrations remain separately blocked.

## Prior issue-reconciliation corrections

**Current issue-reconciliation follow-up:** reviewed canonical `main` `bd70a9b6a6be7c6326bf6613d512e185041adca3` (local artifact `23eab12405d24e8f4d59a1b4ff7a2694de9c6e64`, identical tree `c984c6554da457c0b14bd0161a2d3cf2693f0e9c`) on `audit/2026-12-14-careflow-issue-reconciliation`. Corrected canonical source `d36aaf00bc9f3c939ed010a69cbaeca4c32e1fb7` and local source `dea388549396a1d79c4f054e6b1f0eb5debdd6be` share tree `dcf416f7b1352be118860ada6329b86a4fbc5f4e`. **CF-014, CF-015 and CF-016 (all P2) are corrected and verified within generated local scope.** The [current validation receipt](docs/audit/2026-12-14/issue-reconciliation-validation.json) binds source digests, before/after behavior and exact commands. Totals: **16 confirmed findings / 15 repository corrections / CF-008 active migration blocked; P0 0 / P1 6 / P2 9 / P3 1**. Current native calls: **0**. The [61 Care tracker requirements](docs/audit/2026-12-14/issue-requirements-reconciliation.json) are mapped individually and are not 61 new defects. Their current dispositions are 51 implemented with native verification required, seven explicitly blocked and three verified local/document contracts.

The targeted runs pass **108 main case executions** (28 lifecycle, 37 release guard, 15 schedule report and 28 historical-requirement follow-up cases), with **124 recorded lifecycle subtests**; the independent seven-case rerun and 22 additional metadata probes are recorded separately. Exact resulting-head GitHub Actions remains a publication gate. The approved Databricks connector is disabled by the administrator; no alternate access was attempted. All schedules, active profile, core notebooks/model, pipelines, resource IDs, data and checkpoints remain unchanged. Earlier test/runtime numbers below retain their historical revision scope.


## Current CF-014, CF-015 and CF-016 corrections

**CF-014 (P2):** the release guard previously compared `environment_key` without binding the declared spec. Generated changed dependencies/runtime, missing declarations and duplicate keys passed the old saved-plan/readback paths. Complete field comparison now rejects them while retaining valid declaration/dependency ordering, empty-list defaults and the documented legacy runtime alias. Three named regressions and independent metadata probes pass. No dependencies were changed.

**CF-015 (P2):** the optional bounded lifecycle accepted historical or repaired run snapshots and depended only on deprecated success metadata. It now requires a running original parent/presentation task, explicit zero attempts, no repair, and a successful original Bronze task. Current `status` and agreeing deprecated `state` are supported. The guard is repeated immediately before candidate submission and success evidence. Seven new regressions cover stale/missing/contradictory metadata, repair/retry, cancellation and current/legacy controls. The valid active path remains accepted. This adds three bounded Jobs metadata reads on a successful opt-in cycle; it makes no native request in the default inactive flow.

**CF-016 (P2):** a nondictionary schedule object previously raised `AttributeError` before a useful operational result could be emitted. Both tick calculation and reporting now treat that metadata as unavailable while retaining valid run failure evidence. One new named regression, the 15-case schedule suite and nine independent probes pass. No schedule was changed.

No pipeline, model notebook, monetary logic, checkpoint or resource definition changed. No notebook cells changed. Complete native parity and original-attempt API metadata remain prerequisites to applying the inactive lifecycle. Metadata fences do not serialize independent operators or make POST acknowledgement atomic.

## Retained CF-012 and CF-013 corrections

**CF-012 — consumer freshness (P2).** The prior lifecycle preparer refreshed producer/history evidence but reused eleven other captured consumer definitions without reading their current identity, owner, direct grants or columns. Generated calls to the actual entry point accepted five independent changes and emitted the old inverse. The preparer now validates the incoming plan before API reads, rebuilds all twelve `consumer_change` records before and after planning, and requires exact agreement with captured metadata and SQL text. Privilege ordering is normalized; an equivalent SQL-text edit still needs a fresh inverse. API failure, missing metadata and second-read drift all stop artifact emission. This is read-only tooling; the existing explicit approval and immediate before-apply checks always remained in place.

**CF-013 — effective pipeline routing (P1).** Top-level pipeline catalog/schema checks did not constrain the separate `careflow.catalog`/`careflow.schema` used by the code. Actual generated protocol calls reached submission while the executed source expressions selected another catalog or landing schema. The native runner, verifier and both preparers now share checks against effective Spark settings and their real defaults. Before a native probe can be submitted, the original Bronze landing volume must match the bound generator catalog/schema/volume and relevant job overrides. Correct defaults and a matched custom landing volume remain accepted. Later identity/parity checks are unchanged, and no code automatically rewrites a configuration to make the gate pass.

The affected suite passes **50 distinct main cases / 198 subtests**. Independent review passes **15 main cases / 84 subtests plus 30 direct probes**, counted separately. [Exact evidence](docs/audit/2026-12-14/preflight-validation.json) records before-fix failures and source identities. No core pipeline/notebook/model or active resource configuration changed. The native result of a wrong path was never executed; the confirmed defect is acceptance and submission reachability with mismatched configuration.

## Prior core lifecycle implementation (retained source evidence)

| Gap | Implemented correction | Evidence / remaining gate |
| --- | --- | --- |
| A view-only draft did not stop growth of old Silver state or persist candidate refresh | Optional existing-job patch selects exactly four original Bronze flows and runs the candidate within the existing presentation task; twelve routes remain stable | Native flow/identity receipts required before preparation; current YAML/default is unchanged |
| Ongoing model/validation/maintenance paths could diverge after a consumer switch | Candidate intake plus original-Bronze-vitals alias; original split validation/landing; maintenance disabled with retention false; full persisted job and actual run task contracts | Generated settings and inverse pass official schema; route/override/retry/conflict probes pass |
| No executable existing-resource native acceptance orchestration | Default-inactive runner verifies exact deployed source and records one Bronze-only probe, two candidate updates and existing strict format3 comparisons | Pure protocol/failure tests pass; zero native calls; capacity/access/approval remain blockers |
| Full retained history could diverge beyond bounded-state horizon | Reconcile immutable identity and exact business payloads/types/multiplicity against all retained original Bronze; late/revised/candidate-only discrepancies fail | Six generated real Spark SQL cases pass; native late recovery remains an explicit approved decision |
| Local MLflow replay context was omitted | Use the actual production manifest helper/model digest; retry the same version, reject changed manifest/run and preserve alias | Real temporary local MLflow run passes; no native model or clinical claim |

The plan retains all seven task keys and the original job/pipeline IDs, source checkpoints, landing history, model bytes, dependencies and 02:00 UTC schedule. Only the generated inactive request changes task routing and disables automatic retries for the candidate-submitting notebook. It retains but disables the seventh maintenance task during the proposed lifecycle: VACUUM=false alone would still allow OPTIMIZE to advance frozen legacy Delta versions. The exact inverse restores the original maintenance setting. The exact original request is retained as the inverse. The notebook's default empty lifecycle contract preserves current behavior. See [REPLAY_RECOVERY.md](docs/REPLAY_RECOVERY.md#opt-in-native-acceptance-and-persistent-lifecycle) and [lifecycle-validation.json](docs/audit/2026-12-14/lifecycle-validation.json).

Independent review caught two draft issues: excluded circular contract hashing needed a separate persisted-contract equality check, and actual run snapshots needed full routing validation beyond current job settings. Both now reject the reproduced counterexamples; the receipt preserves the before/after evidence. These are pre-commit development corrections within this implementation, not added historical defect counts.

## Earlier migration-guard corrections

| Finding | Before → corrected behavior | Scope |
| --- | --- | --- |
| CF-010 | Stable Bronze/pipeline identifiers could certify an output changed by direct DML or replacement → Format3 binds all 24 compared relations and checks nine stream Delta versions around comparison and preparation | Local receipt/CLI fixtures; no native data change |
| CF-011 | `patient_ id` and quoted `patient_ id` collapsed to `patient_id` → Conservative token comparison preserves identifier, alias, string and comment boundaries | Exact Python guard plus generated SQL semantics; no live view altered |

Candidate stream versions may advance during the required second equal-output update, but cannot regress or change identity/schema. Legacy versions remain fixed. Materialized views are bound to their UUID/type/owning pipeline and the existing update/specification fences; no materialized-view time-travel or history query is introduced. Old format1/2 receipts must be regenerated under current code. A checksum and local source digest remain integrity evidence, not a signature, writer lock or proof of deployed bytes.

## Prior candidate-validation implementation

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

CF-008 is an existing legacy-state growth limitation, reproduced locally. Switching the checkpoint-owned operator in place would violate the safety contract. The existing isolated bounded-state candidate now has the concrete opt-in native protocol, retained-history guard, persistent seven-task lifecycle request and exact inverse. Use that infrastructure only after explicit migration approval and native parity/restart/consumer acceptance. No replacement framework or checkpoint reset was introduced.

## Review and release

The entire implementation diff and affected downstream contracts were reviewed. Final local tests passed; native validation remains blocked. The current independent change reviews are recorded above. Restore authorized workspace read access, compare the concrete bound plan and approve deployment before any live application. Dashboard/Genie publication and any state migration need their own scoped approval. Rollback is described in [ROLLBACK_PLAN.md](ROLLBACK_PLAN.md).

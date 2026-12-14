# CareFlow360 full repository audit — December 14, 2026

**Remaining-work follow-up:** starting main `f073e067bdfd0fe45bd5bf4ea8627fcd9f2dc595`; source/test commit `990cc4444f32a87f45ce02a8e9c9c2c4dcd8dac8` on `audit/2026-12-14-careflow-bounded-state-safeguards`. The owner merged [PR174](https://github.com/ChandraLKaikala/Careflow360/pull/174) at 09:52:28 UTC on December 14. The audit agents did not merge or deploy. Observed main CI [49258832129](https://github.com/ChandraLKaikala/Careflow360/actions/runs/49258832129) succeeded with deployment skipped; it predates this follow-up. Existing audit results below are retained historical evidence. [Follow-up evidence](docs/audit/2026-12-14/bounded-state-followup.json) records exact new commands, source hashes and limits.

## Remaining-work outcome

**CF-008: IMPLEMENTED — NATIVE VERIFICATION REQUIRED.** The active legacy profile is unchanged and can still accumulate state. Its existing isolated candidate now has complete local migration/recovery fixtures and stronger evidence tooling. **CF-009 (P1): FIXED AND VERIFIED** for the read-only certification defects described in the finding registry. Totals now: **9 findings, 8 corrected in source, 1 active migration blocked; P0 0 / P1 3 / P2 5 / P3 1**.

The final follow-up suite passed **276 executions / 267 distinct test IDs**, with zero failures/skips, plus **two local generated Spark programs**. All four streams restarted per profile, replayed IDs stayed suppressed, revised vitals retained prior history, and all eleven Silver/Gold outputs plus normalized ADT history matched in schema and row multiplicity. A beyond-watermark ID reuse emitted twice in bounded state versus once in legacy; the retained Bronze payload-conflict query rejected it. A genuine late recovery added one candidate-only event and deliberately remained blocked instead of weakening parity. Local state measurements do not establish native memory/DBU savings.

No migration, candidate creation or native run occurred. Both native pipelines must be idle/triggered against the same frozen physical Bronze tables. Deployed-source exports, native Delta event-order seeding/AUTO CDC, two unchanged-source updates, repeat/late recovery, current grants, consumer rollback and Free Edition capacity remain required. See the updated recovery and deployment guides. Historical December 10 pilot counts are not acceptance for this commit.


A separate reviewer read all six changed source/test files (1,713 current lines), reran 14 focused cases plus 57 subtests, and checked five additional negative cases. All passed; all reviewed hashes match the source commit. [Independent receipt](docs/audit/2026-12-14/independent-bounded-state-review.json). Native execution was outside that review.

**Corrected source/test commit:** `aa2077bd9a96d654e3258d09b91c0214af9c48ff` (tree `5d7a458ff1f49cd709fa6cf04b5d953a04e857e8`). Remote source-equivalent commit: `4b830945ed65c686113721f1980ffbb71576aaa8`, with the identical Git tree. Audit evidence/reports are a subsequent commit; runtime source hashes are unchanged.

## Outcome and evidence boundary

Seven verified source/document defects were corrected on `audit/2026-12-14-careflow360`. One existing, locally demonstrated streaming-state limitation remains blocked on an approved native migration. The audit agents performed no merge, deployment, live resource update, model alias change, permission change, checkpoint operation or historical-data deletion; the later owner merge is recorded above.

The reviewed default branch was **main**, exact commit **`5f900465aec7085f9190d2de9eb5e2fb8b3dcc58`**. The checkout was clean before the isolated review branch was created. There were **161 tracked files, 24,194 physical text lines, 19 Databricks source notebooks and 91 cells**. All were UTF-8 text; no tracked binary required a separate extraction tool.

[AUDIT_COVERAGE.csv](AUDIT_COVERAGE.csv) accounts for every baseline file and every added audit/test artifact. Full source/document reading covers **157 files and 22,052 lines**; structured review covers **four files and 2,142 lines** (two hash locks and two archived TSV ledgers). Thus file accounting and line-scope coverage are 100%, while full semantic reading is 97.52% of files / 91.15% of lines. Structured checks are not word-by-word verification of archived external claims or downloaded verification of every platform wheel. All 91 baseline notebook cells were read; current cell ranges/purposes are in [notebook-cells.csv](docs/audit/2026-12-14/notebook-cells.csv). A claim of complete independent verification of every historical assertion would be unsupported.

The final test run has **341 passing test executions, zero failing and zero skipped**, plus four successful local Spark integration programs and one successful synthetic ML experiment. Some unit TestCase classes are imported by other suites, so 341 is an execution count rather than a unique-case count. Native Databricks execution is **BLOCKED**: connector discovery returned `DISABLED_BY_ADMIN`, and CLI 1.30.0 validation of `ci` failed because default credentials could not be configured. Historical CI/runtime records were not promoted into current acceptance.

## Purpose, components and lineage

CareFlow360 generates hospital-like event batches to demonstrate incremental data engineering and synthetic multiclass ML. It is not trained/validated for patient care. The generator writes four immutable JSON streams and a per-run manifest. Bronze Auto Loader uses explicit schemas and ingestion provenance. Silver accepts/deduplicates events, exposes quarantine/rejections and maintains a checkpoint-owned CDC table. Five Gold materialized views expose patient snapshot, command-center counts, hourly event flow, synthetic alerts and event-grain training features.

Notebook 03 creates 20 unique presentation views, a complaint-category table and three occupancy/forecast ledgers. Notebook 04 reads canonical earliest Silver intake with event/arrival cutoffs, trains/reuses a small Random Forest, writes immutable encounter predictions and identifiable vital-event revisions, and adds three monitoring views. Notebook 05 prepares six fabricated policy documents. The validator checks required assets and committed-run reconciliation. Maintenance is allowlisted and retention-gated. The source therefore declares **16 pipeline datasets (9 streaming/7 materialized), 23 unique presentation/monitoring views, and seven physical Gold tables**. See the [architecture](docs/ARCHITECTURE.md), [data dictionary](docs/DATA_DICTIONARY.md), [notebook walkthrough](docs/EVERY_NOTEBOOK_EXPLAINED.md) and cell ledger for inputs, outputs, dependencies, failures and recovery.

The seven-task workflow is generator → pipeline → views → model and policies in parallel → validator → maintenance. Its one-concurrent-run setting supports replay/release assumptions but is not an account-wide writer lock. Individual Delta transactions are atomic; this architecture does not provide one cross-table atomic publication pointer. A downstream failure can leave already-written upstream outputs visible. Consumers must inspect job/update success and freshness; implementing a different publication architecture requires an approved design.

## Confirmed findings

Line numbers below refer to the reviewed baseline. [findings.json](docs/audit/2026-12-14/findings.json) contains the complete location/cell, existing behavior, evidence, root cause, technical/business impact, correction, regression, deployment, rollback and final-status fields for every finding.

| ID | Severity | Location at baseline | Evidence and resolution |
| --- | --- | --- | --- |
| CF-001 | P2 | `src/pipelines/03_gold.py:174–182` | Empty census produced four null counts. Count-of-condition expressions preserve zero counts and null average; 3 local Spark cases pass |
| CF-002 | P1 | `src/notebooks/06_validate.py:113–153`, cell 2 | Missing `event_rejections` passed asset acceptance. Both layouts now require it while allowing an empty valid dataset |
| CF-003 | P2 | `dashboards/careflow_hospital_operations.json:13–16,38–41,120–133` | Duplicate triage and returning-patient fixtures prove grain mismatch. Distinct encounter counts and consistent widget labels corrected |
| CF-004 | P2 | `extensions/genie/careflow_space.json:237,347–451` | Active-alert aggregation counted discharged/fanned-out rows and join cardinalities were reversed. Corrected source contracts; live answers untested |
| CF-005 | P1 | `src/notebooks/08_upgrade_existing_daily_job.py:32–120,140–191,306–309`, cells 2–3 | Real baseline helper rejected current model source and omitted five provenance parameters. Current-source/digest/plan tests pass; no live apply |
| CF-006 | P2 | `QUICKSTART.md:44–112` | Missing required digest, run/count/layout inputs and policy setup contradicted executable contracts. Instructions corrected; clean native install blocked |
| CF-007 | P3 | README, guides and four presentation notebooks; exact locations in finding registry | Counts, grains, preflight provisioning, RAG/AI/clinical and historical-evidence claims corrected. Dated history retained explicitly as history |
| CF-008 | P2 | `src/pipelines/02_silver.py:34–76` | Legacy event-ID-only state retained 3 keys/evicted 0 versus isolated candidate 1/2. Existing compatibility preserved; approved native migration remains blocked |

Initial-audit counts before CF-009: **P0 0, P1 2, P2 5, P3 1; 8 confirmed findings/limitations, 7 corrected, 1 blocked**. No P0 defect was confirmed; this does not certify live permissions or prove absence of undiscovered vulnerabilities. Suspicions, optional work and access blockers below are not counted as confirmed new defects.

## Data engineering, streaming and reliability

Run IDs, patient bounds, immutable manifests, staged checksums, source identities and retry recovery were traced through generator, pipeline and validator. Current generated tests exercise interrupted/committed replay, missing/invalid manifest evidence, duplicate and conflicting events, ADT lifecycle, late events, bed conflicts, forecast eligibility and prediction joins. Bronze drops some invalid required-key/time inputs; Silver rejections cover retained Bronze, so landing/expectation evidence remains part of recovery.

Patient 360 is one row per patient with current-encounter joins. Historical predictions are one row per patient/encounter, and triage/training views can hold multiple events for that pair. The dashboard/Genie fixes align those consumers without altering stored data. Gold empty-input counts are tested with real local Spark. Occupancy comparisons preserve exact observation/origin/target semantics; missing future actuals stay unknown. No medical event incidence or patient outcome is inferred.

Local Structured Streaming fixtures preserve legacy restart behavior, compare an isolated bounded-state path and intentionally reject an incompatible state-schema restart. That test uses disposable local checkpoints only. Native Auto Loader, Lakeflow CDC, Delta version history, actual late-arrival backlog and workspace checkpoint compatibility remain unverified. The migration must use the existing isolated candidate design and native closed-interval parity, not an in-place operator switch.

## ML and MLOps

The actual target is the synthetic generator's acuity label 1–5. The core algorithm remains a 96-tree Random Forest (depth 12, minimum leaf size 2, balanced weights, at most 2 workers). Twelve numeric and three categorical features are preprocessed inside the fitted pipeline. Sampling is deterministic and capped at 4,000 canonical intake rows. Patient-group isolation and event/ingestion cutoffs address within-run identity/temporal leakage; synthetic label-generation similarity and possible overlap with an incumbent's previous training population limit interpretation.

Source gates require majority-baseline comparison, balanced accuracy, macro-F1, at least 20 holdout examples per class, per-class recall non-regression, verified saved artifact and same-holdout incumbent comparison. Retry release manifests and numeric-version scoring preserve lineage; independent external alias writers are not globally serialized. Unknown legacy provenance is retained. Historical intake/revision backlogs drain in bounded batches and current replay coverage is separately enforced.

The exact model Git-blob SHA-256 remains **`59051d324200d5c5cc83bc3a2b9014c3378d1af97612e67415eb3b92a0c0c7fe`**, matching the unchanged bundle variable. Environment version 6 declares MLflow-skinny[databricks] 3.18.1, SDK 0.174.0 and scikit-learn 1.7.2. A separate local evaluator trained on 1,400 generated patients and scored 600 disjoint patients: Random Forest accuracy 0.841667, balanced accuracy 0.877543 and macro-F1 0.870139; majority baseline 0.313333/0.200000/0.095431. These are local synthetic results, not current Champion or clinical metrics. The evaluator's false `manifest_reused_verified_version` output means its local path omitted the release-replay context; that path was **NOT TESTED**, not silently reported as passing. Detailed evidence is in [VALIDATION_REPORT.md](VALIDATION_REPORT.md).

## Consumers, security and governance

The dashboard export has 10 datasets and 18 layout widgets and is excluded from core bundle synchronization. Genie has seven referenced assets, one text-instruction object, six SQL examples, three joins, four filters, three measures and eight benchmark definitions. JSON/source tests do not prove current rendering or answers. Policy chunks/SQL examples are preparation and lookup, not a full RAG implementation.

The optional app validates host/resource identifiers before credential acquisition, uses parameter-safe bounded SQL and a cache bound to its configured service-principal resource identity. Results are aggregate-only with explicit group/time caps; this does not establish actual live grants, endpoint sharing or per-user authorization. Embedded dashboard credentials, ACLs, dataset permissions, Genie ETag and app resource bindings require read-only workspace verification and separate approval before any change.

Gitleaks 8.30.1 found no CareFlow findings in reachable Git history or the scanned checkout. Hash-locked app dependencies (51), shared Delta test dependencies (6), local test environment (45) and three direct model runtime pins had no known advisories in the recorded scan. Actual managed-runtime transitive dependencies and external live secrets were not inspected. No secret values appear in reports. See [root-review-and-validation.json](docs/audit/2026-12-14/root-review-and-validation.json) for exact scopes/commands/digests; final root scans may additionally seal the committed artifacts.

The main branch is reported protected by GitHub metadata; the integration received HTTP 403 for detailed protection settings. Empty visible rulesets do not prove absence of rules. Workflow pins, limited permissions, deployment authorization, release plan checks and dependency auditing were reviewed; local helper tests passed. The observed owner-merge push run skipped deployment; no statement is made about other runs or unread repository variables.

## Compatibility, isolation and performance

Current official [Free Edition limits](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations) describe account-level task/pipeline/warehouse/app quotas and no SLA. [Serverless limitations](https://docs.databricks.com/aws/en/compute/serverless/limitations), [checkpoint rules](https://docs.databricks.com/aws/en/structured-streaming/checkpoints), [Delta concurrency](https://docs.delta.io/concurrency-control/) and the [official reference matrix](docs/audit/2026-12-14/official-reference-matrix.json) constrain the design; supported documentation is not proof of this workspace's entitlements.

Offline validation against the unmodified CLI 1.30.0 bundle JSON schema passed composed `dev`, `free`, `ci` targets. It does not resolve credentials, current-user substitutions, deployment state or plans. Bundle/UC/pipeline sources, model blob and Bronze/Silver files are unchanged; job YAML is semantically unchanged. `dev/free` isolate schema/experiment/workspace roots and remain paused. The existing bound `ci` IDs and 02:00 UTC schedule are preserved in source.

Cross-project reads in the optional billing dashboard and freshness reports intentionally concern scoped project metadata; they do not write another project's business tables. No unintended cross-project write was found. Shared account concurrency/quota and external/manual writers remain operational risks. Current runtime/DBU durations, query plans, file counts and memory usage were unavailable, so no speculative caching, partitioning or compaction optimization was introduced. Local model time is not a Databricks performance benchmark.

## Blockers, limitations and acceptance

| Item | Classification | Next evidence required |
| --- | --- | --- |
| Current resource IDs, schedule, task source and deployment state | Access blocker | Authorized read-only Jobs/Pipelines/bundle-state readback |
| Native clean install, incremental retry, Auto Loader/CDC and checkpoint behavior | Runtime blocker | Approved isolated generated namespace, exact deployed source/runtime/Delta versions and saved outcomes |
| CF-008 legacy state migration | Confirmed existing P2 limitation | Approved isolated migration, native parity/restart/late-event/consumer recovery and quota capacity |
| Dashboard credentials/sharing, Genie and app access | Security/consumer blocker | Read-only effective grants/publication/bindings and aggregate query/render/answer checks |
| Cross-table partial visibility and independent concurrent writers | Documented architectural limitation | Failure/concurrency telemetry and an approved publication/locking design if needed |
| Incumbent overlap, synthetic labels, clinical calibration/outcomes | Model validity limitation | Independent prospective appropriate data/evaluation; not established by this portfolio |
| Query plans, DBUs, storage growth and quota overlap | Performance blocker | Comparable native intervals and account telemetry before optimization |
| Historical TSV assertions and external links | Historical evidence limitation | Exact referenced prior evidence/access; archived status is not current acceptance |

[REMEDIATION_REPORT.md](REMEDIATION_REPORT.md), [DEPLOYMENT_SAFETY_CHECKLIST.md](DEPLOYMENT_SAFETY_CHECKLIST.md), [ROLLBACK_PLAN.md](ROLLBACK_PLAN.md) and [FINAL_ACCEPTANCE_REPORT.md](FINAL_ACCEPTANCE_REPORT.md) define the remaining work. A separate reviewer read the changed executable logic/consumer contracts and reran 25 focused cases plus 12 subtests and three real local Spark cases, finding no introduced reproducible defect. All 18 reviewed file hashes match the corrected source commit; see [independent-change-review.json](docs/audit/2026-12-14/independent-change-review.json). This is a focused change review, not a second complete repository audit. Source remediation is reviewable; deployment readiness and exhaustive native acceptance remain blocked. No zero-defect or production-readiness guarantee is made.

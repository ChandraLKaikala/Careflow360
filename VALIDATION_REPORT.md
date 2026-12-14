# CareFlow360 validation report — December 14, 2026

**Current preflight follow-up:** canonical source `f28fe84a9344d54d930be2172602230e907b6d5e` and locally tested `6bc07de05d2a99005d94d6e96d60b3d81b61f627` share tree `74ee17e76c7d47b839b02cfe832ac236f477337e`. Branch `audit/2026-12-14-careflow-consumer-preflight` starts from reviewed artifact `c372fe524d5586b1c250b6b362699d9737542684` (remote equivalent `84217dd188cd6da2e0caee73a18e93daaa29abb2`). This narrow pass corrects **CF-012 (P2)**, stale consumer/inverse preparation, and **CF-013 (P1)**, effective pipeline read-path validation. [Current evidence](docs/audit/2026-12-14/preflight-validation.json) and [independent review](docs/audit/2026-12-14/independent-preflight-review.json) bind the exact changed source. **50 local cases and 198 subtests pass**; native calls are **0**. Current totals are **13 findings / 12 repository corrections / CF-008 active migration blocked**, with **P0 0 / P1 6 / P2 6 / P3 1**. Active resources, pipeline/model code, checkpoints and default legacy routing are unchanged. Prior lifecycle, Spark, model and CI evidence below retain their original source scope; final exact-tree CI is a separate publication receipt.

## Current narrow preflight validation

`PY` is `/workspace/scratch/643f3d67d927/audit-venv/bin/python` (Python 3.12.16, pytest 9.0.3, PyYAML 6.0.3). All adapters supply generated metadata and bounded SQL responses; **no native or Spark execution** occurred in this pass.

| Exact command from this checkout | Exit | Observed result |
| --- | ---: | --- |
| `PY -m pytest -q tests/test_bounded_state_lifecycle_preparation.py --junitxml=../audit_evidence/care-consumer-preflight-before.xml` | 1 | Expected baseline failures: 1 main assertion and 46 subtests across four methods; old preparer did not read the captured consumers |
| `PY -m pytest -q tests/test_bounded_state_lifecycle_preparation.py::EffectivePipelineRoutingTests --junitxml=../audit_evidence/care-effective-routing-before.xml` | 1 | Expected 15 subtest failures across three methods before routing correction; generated protocol reached the submission boundary |
| `PY -m pytest -q tests/test_bounded_state_lifecycle_preparation.py tests/test_bounded_state_lifecycle.py tests/test_bounded_state_verifier_snapshot.py tests/test_bounded_state_cutover_evidence.py --junitxml=../audit_evidence/care-preflight-final.xml` | 0 | **50 distinct main cases / 198 subtests**, all pass, zero skips, 3.451 s; [JUnit](docs/audit/2026-12-14/preflight-tests.xml), [log](docs/audit/2026-12-14/preflight-tests.log) |
| Changed Python modules/tests parsed with `ast.parse`; `git diff --check` | 0 | Syntax and whitespace checks pass |

The current [validation receipt](docs/audit/2026-12-14/preflight-validation.json) retains exact source/test hashes, commands, before-fix observations and protected-file hashes. Twelve-consumer checks include both snapshots, exact inverse text, ACL ordering, owner/UUID/type/column metadata, API failures and stale artifacts. Actual verifier/cutover entry points reject mismatched effective routing even when supplied specification digests agree. Defaults are derived from the current pipeline code; a correctly matched nondefault landing volume remains valid. Two intermediate new assertions exposed history reads preceding route validation; the route check now runs before those reads. No failure was suppressed.

Independent review reran 15 cases / 84 subtests and 30 additional generated transport/AST probes. These overlap the primary suite and are **not added** to its totals. The prior complete local unit suite, real MLflow replay and Spark fixtures below were not rerun because their executable model, lifecycle runtime and transformation bodies did not change. The prior 303/294 figures are historical; they are not claimed as a full execution of this new source. Final exact-tree CI is reported separately after publication.

## Prior lifecycle and real local replay validation (retained source evidence)

Source `c308ae94b9764659036917523b03b7621493661a` is tree-identical to tested local `090ad5fa0b002577f76b27247ed6026d679d3892`. `PY` below is `/workspace/scratch/643f3d67d927/audit-venv/bin/python` (Python 3.12.16, pytest 9.0.3, PySpark 3.5.8, PyYAML 6.0.3). The unchanged remote CI uses its own pinned environment. Detailed commands, content hashes, IDs and limits are in [lifecycle-validation.json](docs/audit/2026-12-14/lifecycle-validation.json).

| Exact command from this checkout, unless specified | Exit | Result |
| --- | ---: | --- |
| `PY -m unittest discover -s tests -p 'test_*.py' -v` | 0 | **303 executions / 294 distinct IDs**, all pass, zero failures/skips, 5.744 s; [complete log](docs/audit/2026-12-14/lifecycle-unit-tests.log) |
| `PY -m pytest -q tests/test_bounded_state_lifecycle.py tests/test_bounded_state_cutover_evidence.py tests/test_bounded_state_verifier_snapshot.py tests/test_shadow_probability_evidence.py --junitxml=../audit_evidence/care-core-affected-final.xml` | 0 | **42 main cases / 135 subtests**, all pass; subset of the full suite, not additional distinct cases |
| `PY tests/static_validate.py` | 0 | Python/notebook/YAML/replay contracts pass; not whole native notebook execution |
| `SPARK_LOCAL_IP=127.0.0.1 PY tests/integration/check_bounded_lifecycle_reconciliation.py` | 0 | One generated local Spark SQL program, **six cases pass**; [complete log](docs/audit/2026-12-14/lifecycle-spark-reconciliation.log) |
| `../care-eval-venv/bin/python scripts/evaluate_synthetic_triage.py` | 0 | One actual generated-data evaluation and temporary local MLflow registration/replay experiment; [complete log](docs/audit/2026-12-14/lifecycle-local-mlflow.log) |
| `PYTHONPATH=audit-tools/python python audit_evidence/verify_care_lifecycle_schema.py` from the parent audit workspace | 0 | Complete proposed and inverse settings pass unmodified CLI 1.30.0 schema; unsupported-property control rejects. `pipeline_task.refresh_selection` is present in that official schema |

The six Spark cases test full retained-history SQL, not Delta, native Lakeflow, AUTO CDC, state eviction or existing checkpoints. That execution records whole-helper SHA-256 `8ce6eacd13ca975cf4d23841135b976b61d38f299907b68ad37bd52a4f4771e1`; subsequent edits changed only job/run-task and inactive maintenance-policy guards. The exact reconciliation SQL/function and called identity/type helpers remained unchanged. Final run-task source is covered by the 42-case affected/full unit suite and independent direct probes. Earlier checkpoint/downstream programs were not needlessly rerun.

The real local replay uses evaluator SHA-256 `57f06041cc08a92f881d777d148b038eba203a37e719ebb0e04d97c701c9bbd4` and unchanged model notebook SHA-256 `59051d324200d5c5cc83bc3a2b9014c3378d1af97612e67415eb3b92a0c0c7fe`. Production manifest `610f16a3784a295e6a62d91f917d98e815e5fa708150e8fe9b072a3429aea768` produces the same local verified version on replay with **zero extra versions**. Changed manifest and originating-run identities reject without moving Champion; a deliberately wrong artifact also preserves version 2. Training remains 1,400 generated patients / 600 disjoint patients, zero overlap; observed Random Forest accuracy/balanced accuracy/macro-F1 are 0.8416666667 / 0.8775427635 / 0.8701393397. These are local synthetic metrics, not clinical or current workspace results.

The local ML environment is Python 3.12.16, MLflow-skinny 3.18.1, pandas 2.3.3, sklearn 1.7.2 and PyYAML 6.0.2. Its resolved SDK is **0.176.0**, while the unchanged model notebook pins **0.174.0**; native environment equivalence is not claimed. Raw logs retain MLflow missing-pip/schema/pickle warnings; harmless terminal line endings/whitespace are normalized with original and stored hashes recorded. No downloaded untrusted model artifact was loaded.

The [original independent lifecycle review](docs/audit/2026-12-14/independent-lifecycle-review.json) and [final maintenance addendum](docs/audit/2026-12-14/independent-maintenance-review.json) together bind all nine lifecycle paths at the prior c308ae94 source. That final rerun passed 21 cases / 53 subtests plus eleven direct probes; earlier reviewer executions are historical and not added. It reproduced two draft guard gaps that were corrected before commit; missing/replaced contract JSON and stale actual-run routes now fail. The [independent evaluator review](docs/audit/2026-12-14/independent-local-replay-review.json) binds the two remaining paths and passes two focused cases. Independent reruns are separate evidence, not added to primary totals. Native calls, candidate creation, schedule changes, job reset, consumer DDL and checkpoint changes are all **zero**. Exact-head remote CI is a separate subsequent publication receipt.

## Earlier narrow adversarial validation

That earlier tested implementation is source `91927b5a2fa50e816b1867cd09825c76f43a48e0`. `PY` is `/workspace/scratch/643f3d67d927/audit-venv/bin/python`: Python 3.12.16, pytest 9.0.3. The separate SQL-expression demonstration used Python 3.12.16 / SQLite 3.53.1 and generated rows; it is not Spark or native Databricks evidence.

| Exact command from this checkout | Exit | Result |
| --- | ---: | --- |
| `PY -m pytest -q tests/test_bounded_state_cutover_evidence.py -k 'compared_output or alias_boundaries or complete_preparation' --junitxml=/workspace/scratch/643f3d67d927/audit_evidence/CARE_ADVERSARIAL_BEFORE.xml` | 1 | Expected before-fix failures: one main assertion and four subtest assertions; [original evidence](docs/audit/2026-12-14/bounded-state-guards-before.xml). Implementation was parent `ef493232`; new regression fixtures were not yet committed |
| `PY -m pytest -q tests/test_bounded_state_cutover_evidence.py tests/test_bounded_state_verifier_snapshot.py --junitxml=/workspace/scratch/643f3d67d927/audit_evidence/CARE_ADVERSARIAL_TARGETED.xml` | 0 | 19 main cases and 82 subtests pass; [JUnit](docs/audit/2026-12-14/bounded-state-guards-after.xml) |
| `PY -m pytest -q tests/test_migration_query_bounds.py --junitxml=/workspace/scratch/643f3d67d927/audit_evidence/CARE_ADVERSARIAL_QUERY_BOUNDS.xml` | 0 | 10 main cases and 13 subtests pass; [JUnit](docs/audit/2026-12-14/bounded-state-query-bounds.xml) |

The final affected scope is **29 passing distinct main cases / 95 passing subtests, zero final failures/skips**. Subtests and independent reruns are separate counters. The two source helpers and two test modules parse successfully; `git diff --check` passes. Nine active bundle/resource/pipeline/presentation/model files remain byte-identical to adopted main `f073e067`. The prior Spark programs and full unit suite were not rerun: operator, canonical SQL and retained-event identity-query bodies are unchanged. A final exact-head CI result is a separate release receipt; earlier full-suite counts below are historical.

The earlier guard regressions cover producer DML/replacement, canonical-view drift, ownership/type/schema/UUID/version evidence, monotonic candidate updates, preserved legacy snapshots, old/malformed receipts, SQL token collisions and unchanged inverse definitions. No native certification, clinical acceptance or live consumer migration is inferred.

## Earlier full validation at source 990cc444 (retained evidence)

| Exact command using the `PY` interpreter defined below | Exit | Observed result |
| --- | ---: | --- |
| `PY -m unittest discover -s tests -v` | 0 | 276 executions / 267 distinct IDs, 276 passed, 0 failed/skipped; 14.705 s |
| `SPARK_LOCAL_IP=127.0.0.1 PY tests/integration/check_stream_checkpoint_compatibility.py --evidence-json /workspace/scratch/643f3d67d927/audit_evidence/CARE_CF008_FINAL_CHECKPOINT.json` | 0 | One actual local Spark program: state eviction, restart, incompatible-checkpoint rejection, additive schema, old/new timestamp duplicate behavior, late recovery and retained identity conflicts |
| `SPARK_LOCAL_IP=127.0.0.1 PY tests/integration/check_bounded_state_downstream.py --evidence-json /workspace/scratch/643f3d67d927/audit_evidence/CARE_CF008_FINAL_DOWNSTREAM.json` | 0 | One actual local Spark program: eight streams, sixteen updates, twelve equal output schemas/multisets, revised-vital and encounter isolation, canonical ADT interval ordering |

The complete existing unit suite ran once after source freeze; targeted development runs are not added to these totals. Existing helper/security/Delta/ML evidence below is reused because those dependencies and executable sources did not change. Native tests remain **BLOCKED**, not skipped local test cases. This follow-up adds six distinct unit methods to the prior suite. The existing integration program was extended and one downstream integration program was added.

[bounded-state-followup.json](docs/audit/2026-12-14/bounded-state-followup.json) contains exact commands/environment, the unique-ID count/digest and duplicate IDs, source/protected digests, state metrics, output counts, and normalized log hashes. Retained logs include six expected baseline assertion failures, the actual baseline empty comparison exiting0, and one initial new-fixture failure (`Row.__END_AT` access) corrected to keyed access. The final fixture passed; no production code was changed to hide the harness error. Expected `StateSchemaNotCompatible` traces remain visible in the passing negative test.

Native Delta initial-snapshot ordering, AUTO CDC intervals, deployed modules, effective grants, dashboard/Genie execution, model-registry behavior and Free Edition resource usage were not established. The local downstream fixture applies declared row predicates as filters and uses the actual canonical presentation SQL for intervals; it does not emulate native AUTO CDC acceptance.


At prior source `990cc444`, a separate reviewer read all six changed source/test files (1,713 current lines), reran 14 focused cases plus 57 subtests, and checked five additional negative cases. All passed; all reviewed hashes match the source commit. [Independent receipt](docs/audit/2026-12-14/independent-bounded-state-review.json). Native execution was outside that review.

**Initial-audit source/test commit (historical):** `aa2077bd9a96d654e3258d09b91c0214af9c48ff` (tree `5d7a458ff1f49cd709fa6cf04b5d953a04e857e8`). Remote source-equivalent commit: `4b830945ed65c686113721f1980ffbb71576aaa8`, with the identical Git tree. That initial Git-tree mapping is historical; current migration-helper revisions are identified above.

## Identity and environments

Reviewed baseline: `5f900465aec7085f9190d2de9eb5e2fb8b3dcc58`. Tests after corrections executed the bytes committed as `aa2077bd9a96d654e3258d09b91c0214af9c48ff` on `audit/2026-12-14-careflow360`; [AUDIT_COVERAGE.csv](AUDIT_COVERAGE.csv) records content hashes, and the eventual review commit seals those bytes. Source tests ran after all runtime changes; final documentation/ledger checks run separately. No test used real patients or provider data.

- Baseline unit environment: Python 3.12.16, pandas 2.2.3, scikit-learn 1.8.0, PyYAML 6.0.3 ([initial environment](docs/audit/2026-12-14/environment.json)).
- Final shared environment: `/workspace/scratch/643f3d67d927/audit-venv/bin/python`, Python 3.12.16, pandas 2.3.3, scikit-learn 1.7.2, PySpark 3.5.8, PyYAML 6.0.3; [complete freeze](docs/audit/2026-12-14/test-environment.txt).
- Separate synthetic ML environment: `/workspace/scratch/643f3d67d927/care-eval-venv/bin/python`; MLflow-skinny 3.18.1, pandas 2.3.3, scikit-learn 1.7.2, PyYAML 6.0.2. Local registry artifacts were temporary and never uploaded to a workspace.
- Root Delta environment: `/workspace/scratch/643f3d67d927/delta-audit-venv/bin/python`, hash-locked Delta-RS dependencies; exact shared lock SHA-256 `c3ccb2a18abe9ca4b2e6e87d0053602914f32db2d213d0513ef85318b0994e35`.
- Repository CI declares a different Python/PyYAML environment (Python 3.11/PyYAML 6.0.2). Local success is not execution of that remote CI environment.
- Databricks serverless environment 6, native Spark/Delta/MLflow versions and actual transitive packages were **not read from a workspace**.

Captured logs preserve all messages, failures and warnings. Trailing terminal whitespace was normalized for Git; [normalization evidence](docs/audit/2026-12-14/evidence-normalization.json) retains original and normalized hashes. The synthetic environment has no pip module, so `python -m pip freeze` failed; `uv pip freeze --python /workspace/scratch/643f3d67d927/care-eval-venv/bin/python` succeeded and produced [the environment record](docs/audit/2026-12-14/synthetic-evaluation-environment.txt).

All commands below ran from the Careflow360 checkout. `PY` abbreviates the final shared interpreter path above; it is notation in this report, not an undeclared command used during execution. Local Spark programs used `SPARK_LOCAL_IP=127.0.0.1`.

## Initial-audit final test executions (retained evidence)

| Exact command (interpreter abbreviated as described) | Exit | Executions | Result/evidence |
| --- | ---: | ---: | --- |
| `PY -m unittest discover -s tests -p 'test_*.py' -v` | 0 | 270 | All passed in 5.081 s; [log](docs/audit/2026-12-14/final-unit-tests.log) |
| `PY -m unittest discover -s .github -p 'test_databricks*.py' -v` | 0 | 51 | All passed in 6.659 s; mocks/loopback HTTPS, not real auth; [log](docs/audit/2026-12-14/github-guard-tests.log) |
| `PY -m unittest discover -s .github -p 'test_workflow_access.py' -v` | 0 | 12 | All passed in 0.016 s; [log](docs/audit/2026-12-14/workflow-access-tests.log) |
| `/workspace/scratch/643f3d67d927/delta-audit-venv/bin/python .github/test_delta_release_acceptance.py` | 0 | 5 | All passed in 0.458 s; real local Delta-RS, not native Databricks; [log](docs/audit/2026-12-14/delta-release-acceptance.log) |
| `SPARK_LOCAL_IP=127.0.0.1 PY tests/integration/check_gold_count_semantics.py` | 0 | 3 | All passed in 13.309 s; actual Gold function with generated Spark views; [log](docs/audit/2026-12-14/spark-counts-after.log) |

**Final counted total: 341 test executions, 341 passed, 0 failed, 0 skipped.** Imported TestCase classes cause some duplicate executions in the unit suite; this is not a count of 341 distinct scenarios. The focused after-fix runs below are included in the final unit suite and are not added again.

## Additional generated execution programs

| Exact command | Exit | Scope and observed result |
| --- | ---: | --- |
| `SPARK_LOCAL_IP=127.0.0.1 PY tests/integration/check_event_rejection_traceability.py` | 0 | 13.880 s; four rejected rows retain expected reasons/identity; valid late events stay unlabelled |
| `SPARK_LOCAL_IP=127.0.0.1 PY tests/integration/check_historical_census_backtest.py` | 0 | 15.197 s; three methods share one eligible origin/six targets; partial census excluded |
| `SPARK_LOCAL_IP=127.0.0.1 PY tests/integration/check_model_monitoring.py` | 0 | 13.514 s; four exact Spark view queries cover future/expired, duplicate/conflicting observations and distinct runs |
| `SPARK_LOCAL_IP=127.0.0.1 PY tests/integration/check_stream_checkpoint_compatibility.py` | 0 | 27.573 s; disposable legacy restart, additive projection, isolated bounded-state parity and tied-event sequencing |
| `/workspace/scratch/643f3d67d927/care-eval-venv/bin/python scripts/evaluate_synthetic_triage.py` | 0 | Bounded generated cohorts and temporary local MLflow registry; no workspace/Champion access |

The four Spark programs are **four program checks**, not invented unit-test counts. [spark-integration-results.json](docs/audit/2026-12-14/spark-integration-results.json) contains exact command arrays, exits and log paths. The stream test intentionally raises `StateSchemaNotCompatible` for an invalid disposable restart and then passes the expected negative assertion. Its log's suggestion to disable state checks was not followed. Resource/socket warnings and MLflow schema/serialization warnings are retained, not suppressed.

The ML evaluator trained on 1,400 generated patients, held out 600 disjoint patients and found zero identity overlap. Its Random Forest scores were accuracy **0.8416666667**, balanced accuracy **0.8775427635**, macro-F1 **0.8701393397**. Majority baseline: **0.3133333333 / 0.2000000000 / 0.0954314721**. Extra Trees on the same independent cohort: **0.8383333333 / 0.8533091442 / 0.8633901623**. Class supports were 34/89/188/177/112. These measurements support retaining the current model; they do not establish a universal improvement, clinical validity or current workspace model metrics.

In the initial audit, local alias verification advanced test version 1 to 2 and preserved 2 on a deliberately mismatched artifact. `manifest_reused_verified_version=false` is retained in [the log](docs/audit/2026-12-14/synthetic-ml-evaluation.log): this evaluator's local promotion path supplies no release replay key, so that initial release-manifest reuse was **NOT TESTED**. The current real local replay described above supersedes this local evidence gap. Existing mocked release-recovery tests are a separate evidence class. The observed 0.297 s fit time is local-only.

## Baseline and negative regression evidence

| Run | Exit/result | Interpretation |
| --- | --- | --- |
| `python -m unittest discover -s tests -p 'test_*.py' -v` before edits | 0; 261 executions passed in 4.208 s | Existing tests missed the newly reproduced consumer/empty-count defects; [baseline log](docs/audit/2026-12-14/baseline-tests.log) |
| `python tests/test_audit_consumption_contracts.py` on baseline | 1; six tests with eight failing subtests/assertions | Expected reproduction; [before log](docs/audit/2026-12-14/regression-before.log) |
| Same consumer command after fixes | 0; six passed | [after log](docs/audit/2026-12-14/regression-after.log) |
| New Spark count script on baseline | 1; three tests, one failed | Four null counts on empty input; [before log](docs/audit/2026-12-14/spark-counts-before.log) |
| `python tests/test_legacy_upgrade_provenance.py` on baseline | 1; three tests, seven subtest errors | Expected new-signature mismatch, **not** proof of the underlying defect; [log](docs/audit/2026-12-14/legacy-upgrade-before.log) |
| Actual baseline two-argument helper probe | 0; assertions confirmed five absent model parameters/current-source marker rejection | [baseline evidence](docs/audit/2026-12-14/legacy-upgrade-baseline-evidence.json) |
| `python tests/test_legacy_upgrade_provenance.py` after fix | 0; three passed | [after log](docs/audit/2026-12-14/legacy-upgrade-after.log) |

These expected failing baseline probes are retained separately from final acceptance totals. They are not hidden or reclassified as final passing tests.

## Static, format, security and platform checks

`PY tests/static_validate.py` exited 0: Python AST, notebook cells, YAML and replay contracts passed ([log](docs/audit/2026-12-14/static-validation.log)). Final format/link/diff checks are recorded in `docs/audit/2026-12-14/final-artifact-checks.json`. Python compilation is parse-level evidence; notebook cells were not all executed in their intended runtime.

Root reviewed shared release/schedule/workflow/installer/security helpers and recorded exact file digests and line ranges. Gitleaks 8.30.1 scanned reachable refs and the checkout with full redaction, returning zero CareFlow findings. `pip-audit` returned zero known vulnerabilities for the 51 pinned app packages, six byte-identical shared Delta packages, 45 local test packages and three direct model runtime pins. The direct-pin scan does not resolve all managed runtime transitives. Exact commands, exits, scopes and source hashes are in [root-review-and-validation.json](docs/audit/2026-12-14/root-review-and-validation.json).

Offline JSON-schema validation of composed base/includes/target configuration passed all three CareFlow targets against the unmodified Databricks CLI 1.30.0 schema. It does not perform resource lookups or validate live bindings. Schema SHA-256: `e126e9fc7f934ba224ad34c050370c22b47901f99d4e304221c4998f5a0f4801`.

The exact command `/workspace/scratch/643f3d67d927/audit_evidence/tmp/databricks-cli.mbnylF/databricks bundle validate -t ci -o json` exited **1**, reporting unavailable default credentials ([log](docs/audit/2026-12-14/bundle-validate.log)). This is an authentication **BLOCKER**, not a source schema failure or a passed native validation. No deployment plan was claimed.

## Not executed / required native evidence

Current job/pipeline identity/schedules/runs, deployed notebook byte equality, bundle bindings/plan, UC assets/grants/Delta versions, Auto Loader/CDC restart, shadow model release/promotion concurrency, dashboard rendering/embedded credentials, Genie answers, app resource permissions, account quota/DBUs and controlled native failure recovery are **BLOCKED** by workspace access and/or explicit live approval. No provider access was attempted.

When access is restored, start with read-only resource/source/permission checks and save exact timestamps. Obtain approval for isolated generated runtime checks, retain current checkpoints and resources, record runtime/Delta/module digests and test the concrete approved release. A native failure must remain visible and block acceptance; local Spark/Delta-RS/mocks must not substitute for it.

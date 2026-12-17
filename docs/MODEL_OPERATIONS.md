# Synthetic model and hospital operations

> **Evidence scope:** December 10–12 workspace runs, version numbers and earlier benchmark figures below are historical records preserved from the repository. They were not independently read from the workspace during the December 14 audit. The current local generated-data rerun and its exact environment are recorded in [VALIDATION_REPORT.md](../VALIDATION_REPORT.md); no live model or alias was changed.

The manual CPU model comparison retains the patient/encounter keys in its capped local sample and rejects duplicate or invalid labeled encounters before splitting or fitting. Stable hash ties use both keys. This experiment still does not register or promote models.

Notebook 03 publishes department capacity and encounter journeys after Lakeflow refresh. Department bed counts match the synthetic generator. The next-day occupancy forecast is a persistence baseline repeated from the current occupied-bed count. Journey events are ordered by timestamp, event-type precedence and event ID. Completed length of stay requires admission and discharge within the same encounter. Incomplete episodes have a null completed stay.

Notebook 04 fits a candidate on bootstrap or Sundays UTC and runs intake inference every day. Use the notebook widget `training_mode=inference` to skip a fit or `force` to evaluate a candidate manually. Weekly fitting and daily scoring share the existing single-concurrency task. A rejected candidate leaves the incumbent in place. Tied scores retain the existing version. The current candidate’s patient holdout can contain encounters used by an older Champion, so the comparison is a release guard on synthetic data. Independent external evaluation remains unmeasured. A candidate which passes the baseline and same-holdout comparison is registered. Before changing the Champion alias, the task loads that exact UC version, checks its source run and requires identical holdout predictions. A failed artifact check leaves the old alias intact. On a registry error the job continues daily scoring only after reading back the same READY incumbent version and run ID. It records the failure in the candidate MLflow run. A first install without a verified Champion fails closed.

Intake predictions retain their patient/encounter key and append model version, run ID and scoring timestamp. The model task selects the scheduled replay cohort first, then the oldest pending encounters. The default limit is two batches of up to 4,000 per stream per execution. The final task still requires complete coverage of the scheduled cohort. Older backlog can carry over with its status recorded in the run.

Vital history appends one row per identifiable Bronze vital event with matching triage features. It drains older arrivals in ingestion order, including events that reach Bronze after the Silver watermark. Historical timestamp-only rows keep null event IDs and their original lineage. Revised predictions from updated vitals are exploratory.

The writer counts invalid source keys, excludes them from inference, and refuses conflicting Bronze payloads under the same patient, encounter and event ID. Identical copies are processed once. If the history has malformed or duplicate event-keyed rows, keep the table intact and reconcile the evidence before retrying. The job reports event-keyed history at preflight (excluding legacy null event IDs), staged revisions, successfully scored rows, confirmed Delta insertions and eligible revisions still deferred. Existing history counts all keyed rows, even if some are no longer eligible in the current source. Keep the bound job as the only production writer and use a separate schema for an independent manual revision test. The job's concurrency setting governs runs of that job.

The current Patient 360 location uses eligible Bronze ADT rows. Event time orders each encounter. A discharge supersedes a transfer or admission at equal times, followed by a deterministic event-ID tie break. The Silver AUTO CDC table and checkpoint keep their timestamp contract. A late valid event can appear in operational state or revision output independently of the Silver history. The bed allocator uses the same source and discharge precedence.

The feature monitor compares seven recent days of scored intake encounters with the preceding 21 days. It exposes sample sizes and standardized changes in the means of all twelve numeric input features. An empty window or constant reference feature yields a null shift. Version-level agreement includes in-sample encounters. Patient-held-out evaluation metrics remain in MLflow. The dashboard shows scheduled estimates, feature shift and agreement.

For rollback, restore a previously verified model version under the alias approval process. Keep the nullable intake lineage columns and nullable vital event ID. Use a writer that supports those columns if reverting other logic. An older exact-schema or timestamp-only revision writer is incompatible. Preserve the AUTO CDC checkpoint and previously appended rows. Notebook 11 optionally classifies 50 unseen synthetic complaint categories per invocation.

The optional complaint-category enrichment refuses ambiguous or null target keys before invoking AI, selects at most 50 distinct nonempty generated complaint strings, and updates only to one of its six explicit labels. Unknown outputs remain unclassified. The daily core job does not depend on this manual enrichment.

## Model and forecast evidence

The existing CareFlow360 workflow runs daily at 02:00 UTC. Its scoring task evaluates eligibility for training on Sundays UTC and on bootstrap. Databricks Jobs recorded the December 10, 2026 scheduled run as successful. Later scheduled runs require separate observation. The Jobs billing system table recorded 1.2571 DBUs for that scheduled run and 4.1633 DBUs across three CareFlow runs visible from December 1–10. The December 10 manual repair was absent from that billing query at check time.

The exact Unity Catalog Champion version 19 scored 600 freshly generated synthetic patients that were never ingested into the live workspace. The reference candidate used 1,400 different synthetic patients from the same generator. There was zero patient overlap. These results measure performance on this synthetic data-generating process.

| Model | Accuracy | Balanced accuracy | Macro-F1 |
| --- | ---: | ---: | ---: |
| Majority baseline | 0.3133 | 0.2000 | 0.0954 |
| Pinned Champion v19 | 0.8050 | 0.8528 | 0.8444 |
| Candidate | 0.8533 | 0.8866 | 0.8795 |

The cohort held 34, 89, 188, 177 and 112 observations across acuity classes 1 through 5. Champion recall in class 4 was 0.5141 on 177 synthetic patients, the lowest class result. The benchmark recorded no production alias change. The temporary local MLflow registry advanced its test alias from v1 to v2 after exact artifact prediction verification and held the alias when tested with a mismatched artifact.

Run the bounded local benchmark with `python scripts/evaluate_synthetic_triage.py` using the project's test dependencies and MLflow (tested with MLflow 3.18.1 and scikit-learn 1.7.2). Add `--read-champion-version 19` with workspace authentication for the optional read-only comparison against the pinned version while it remains Champion. The script keeps generated cohort rows and local registry files outside the workspace. Databricks serverless validated the supported Unity Catalog SDK artifact route on MLflow-skinny 3.18.1 and SDK 0.174.0. The shadow model advanced from v1 to v2 after exact artifact verification and kept v2 after a mismatch. It trained on 1,400 synthetic patients and scored 600 unseen patients with macro-F1 0.8782. The production Champion stayed on v19. The older native object-storage route returned an upload denial. [Unity Catalog shadow validation](https://dbc-11dcf304-ed66.cloud.databricks.com/?o=7474657016054534#job/422534646826979/run/981167450168193)

## Weekly training manifest

The task uses the UTC job start date for its Sunday release key, including repairs. It records a SHA-256 digest of the deterministic bounded sample and model settings, plus aggregate numeric training references in MLflow. The registry version carries the release key and digest. A retry reuses an existing matching READY version and verifies its exact artifact. A conflicting digest or pending version blocks another registration for that release key and leaves an independently verified incumbent available for inference. Manually forced fits use a digest-keyed release.

When a job run ID is supplied, the task requires the Databricks-managed `job_started_at_ms` value and a source revision. It converts the original job start from Unix milliseconds to UTC, keeps millisecond precision, and rejects malformed values or timestamps more than five minutes in the future. A repair retains the original cutoff regardless of the current date. Deployment validation checks the exact source digest and Databricks-managed job parameters. Interactive `job_started_at`, when supplied, still requires an explicit UTC offset. A manual inference run can use the verified Champion without supplying a source digest. Any fit requires a verified notebook revision, and artifact recovery requires the original run's recorded digest before it resumes a candidate release. To reproduce a past fit, use the original historical cutoff. The training sample considers only intake rows whose event and ingestion timestamps are at or before that cutoff, then chooses the earliest eligible event per encounter. Daily intake and revised-vital scoring continue to use all available intake history.

On December 12, 2026, generation, Lakeflow refresh, presentation views and policy creation succeeded in an existing job run before both training attempts rejected the prior offset-free `iso_datetime` value. Its Jobs API record provides the original start as `1797114760981` milliseconds. A repair can preserve the completed upstream tasks and original replay identity if Databricks supplies the current notebook task parameters and the original job start. Check both before repairing the run. A fresh scheduled run exercises the new parameter separately. [Databricks run](https://dbc-11dcf304-ed66.cloud.databricks.com/jobs/484367296292508/runs/86448698722133) · [Databricks dynamic value references](https://docs.databricks.com/aws/en/jobs/dynamic-value-references)

Release recovery checks at most 10 Unity Catalog registry pages of 25 versions, with exact-version reads for the release tags. An incomplete inventory, repeated continuation token, repeated version, or mismatched version read blocks registration and alias updates. A verified incumbent can continue scoring while an operator reconciles the registry response. A registry with more than 250 versions requires review before the next release. The lookup leaves all model versions intact.

## Monitoring and retraining

The live prediction monitor uses a recent 7-day window and a preceding 21-day reference window. An earlier December 10 version recorded that all four then-monitored features had 51 recent observations and zero reference observations. The updated view emits `INSUFFICIENT_REFERENCE` until at least 50 reference observations exist. It also checks for at least 50 recent observations and nonzero reference variance. With sufficient data, a standardized absolute mean shift of at least 0.5 prompts review. It does not promote or trigger retraining. Review data quality and run a held-out evaluation before choosing a manual candidate fit.

The isolated synthetic reference and cohort had 1,400 and 600 heart-rate readings. The measured shift was −0.034 reference standard deviations under the common generator, and an injected +15 bpm shift measured +0.731. These checks exercise interpretation while live reference counts accumulate.

## Occupancy forecast backtest

The [one-, three-, and seven-day occupancy report](../sql/evaluate_occupancy_horizons.sql) applies a persistence estimate to the exact recorded census from each origin. It reads at most 90 days and pairs each estimate only with the same department on its exact target date. Missing, ambiguous, invalid, or future observations leave actual occupancy and errors null. Run it with a UTC SQL session. These read-only estimates are retrospective calculations from stored snapshots. The scheduled job continues to record its existing next-day forecasts.

The optional admission-volume baseline now uses all observed flow hours, including hours with transfers/discharges but no admissions. It reports the six-hour coverage count and suppresses the estimate when any hour lacks flow evidence. This synthetic heuristic does not verify ingestion completeness.

The [retrospective occupancy backtest](../sql/evaluate_occupancy_forecast.sql) accepts UTC dates `first_day` and `end_day` (exclusive) for windows of 1–90 days. It uses observed timestamps from committed daily census rows, requires all six departments, and reconciles each count with the ADT and triage evidence available at the observed instant. A duplicate bed assignment or a disagreement excludes the entire day. All three methods use identical department–origin–target keys, including complete rolling and weekday history. The generator emits discharge 220–470 minutes after arrival for encounters chosen by its 55% discharge branch. Other encounters have no generated discharge; their LOS is censored. The 48-hour window matches the operational bed reservation rule. It does not establish a maximum LOS. The old October 2–December 9, 2026 ADT-activity report gave 30 adjacent pairs and MAE 3.14 under different eligibility rules. These figures do not validate this committed-census backtest.

The availability-aware backtest admits only triage and ADT that arrived before each 02:00 UTC census. ADT timestamps also pass the production plausibility check. The figures above are historical event-time reconstruction results. Rerun the query for availability-aware metrics. The checked October 2–December 9 slice had no eligible pairs after applying arrival cutoffs, so the report shows `no_eligible_origins` with zero support and null errors. The census is a retrospective proxy for what was available at each origin.


For each alternative forecast, the corresponding persistence comparison uses the same eligible dates.

| Comparison | Department-day pairs | Persistence MAE | Alternative MAE | Persistence RMSE | Alternative RMSE |
| --- | ---: | ---: | ---: | ---: | ---: |
| Trailing three-day mean | 132 | 2.42 | 3.47 | 5.65 | 6.96 |
| Same weekday one week earlier | 120 | 2.78 | 8.33 | 6.26 | 14.72 |

Persistence remains the displayed baseline. The [stored class-recall query](../sql/evaluate_triage_class_recall.sql) reports support by class, model version and run ID. Duplicate predictions, ambiguous labels and unmatched or invalid classes are explicitly reported as excluded support with null recall rather than counted as valid agreement. Use the isolated cohort for out-of-sample metrics. In the stored v19 subset, class 4 had 7 correct predictions out of 13 and class 5 had 2 out of 6.

## Recoverable scoring and release decisions

The intake backlog is the earliest eligible Silver triage fact per patient and encounter, ordered by intake event time and ID. Patient 360 supplies the current-view coverage check only. Bounded runs score the scheduled replay first, then older eligible encounters. A return visit cannot remove its predecessor from the backlog. The task reports pending historical encounters, current encounters, and eligible vital-event revisions separately. New intake and revision rows include the actual feature event time and the largest raw forest probability. Missing historical lineage remains unknown. The raw probability has no clinical interpretation.

Daily scoring requires a READY numeric Champion version and a nonblank originating run ID before loading the artifact. The fallback probe checks up to 16 rows. For both intake and vital revisions, every scored row in each bounded batch must have a finite probability vector in [0, 1] summing to one within 1e-8. The predicted class must match the highest probability in the model’s class order before integer conversion. Invalid output stops the batch before Spark conversion. Investigate the approved model and its inputs before retrying. Previously committed predictions remain intact.

The scoring environment pins scikit-learn 1.7.2 to match Champion v19's registered requirements. Release experiments record the release key, training/sample and cohort digests, cutoff, feature order and deployed code revision before fitting. A completed decision is reused on retry. A fitted candidate with a completed verification artifact resumes the registry step on its original synthetic cohort. The alias is read back after promotion, including reconciliation after an ambiguous acknowledgement. An incumbent fallback must pass artifact loading, feature-order and sample prediction checks. Pending versions receive a bounded status recheck. A persistently pending registration remains visible for investigation without creating another version. Repair the existing release after artifact reconciliation. Keep incumbent, aliased versions, and artifacts referenced by recorded predictions. Review abandoned/unaliased runs after 90 days and retain any artifact needed for replay or audit. No automatic model deletion occurs.

Candidate promotion requires no regression on either macro-F1 or balanced accuracy and an absolute improvement of at least 0.005 in one. As an additional conservative synthetic-demo release policy, the held-out sample must include at least 20 examples of each of the five classes. Compared on exactly the same rows, no class recall may decline by more than five percentage points. The run logs the incumbent class metrics and records a separate retained-Champion decision on insufficient support or class-recall regression. These engineering thresholds are not a clinical safety standard or proof of improved clinical performance. A bootstrap without sufficient support fails closed. Reload compares predicted classes, class order and per-class probabilities before updating Champion. Candidate evaluation records class recall with support, ordinal absolute and severe class errors, multiclass Brier score, and confidence-bin accuracy. The operational dashboard's agreement includes intake rows used in training. Independent results belong to the synthetic benchmark. Automatic drift-triggered promotion remains deferred until representative time windows and stable per-version reference populations are available.

### Independent cohort assessment, December 10, 2026

The pinned v19 model scored two independently seeded cohorts of 600 synthetic encounters at a fixed synthetic clock. Macro-F1 was 0.8783 and 0.8655. In the first cohort, v19 classified 104 of 177 class-4 cases correctly (58.76% recall), with 21 assigned class 3 and 52 assigned class 5. This confirms class-4 confusion across neighboring generated labels. Multiclass Brier score was 0.2370, average raw confidence 0.7318, accuracy 0.8483 and ordinal mean absolute error 0.1567. Three predictions missed by two or more classes. The accompanying script reports support and accuracy in each confidence bin. Replacing intake vitals with the last generated vital event changed 28.17% of predictions, including 1.50% by two or more classes. The generator supplies no independent outcome label for later vitals, so revised-vital accuracy and suitability for patient care remain unestablished.

Actual synthetic occupancy is captured once per observed UTC day and department. The first post-refresh observation remains immutable on repair. Forecasts for the next day and subsequently observed absolute errors are persisted by department and method. Three-day and previous-weekday estimates require complete prior observations. Evaluate performance on a prospective period using matched forecast targets. The errors table flags actual occupancy of at least 80% of the configured synthetic bed capacity. Sparse or absent high-occupancy support limits comparison. Missed observation days remain missing.

On the same fixed 600-encounter cohort, the candidate Random Forest achieved macro-F1 0.8701 and Extra Trees achieved 0.8634 with the same preprocessing and 96-tree CPU budget. Neither comparison changed Champion.

The [prospective occupancy report](../sql/evaluate_prospective_occupancy.sql) compares the trailing three-day mean and same-weekday forecasts with persistence on identical target, origin and department keys, grouped by observed high occupancy. Supply `holdout_start` (inclusive), `holdout_end` (exclusive) and `registered_on` as UTC dates. Record those choices in GitHub before the first target day and use a window of 1–90 days. The report validates the supplied dates but cannot attest when the choices were recorded. It returns metrics only for matching observations in a completed window and labels windows with no qualifying pairs `NO_ELIGIBLE_MATCHES`.

**Registered prospective evaluation window.** On December 10, 2026 UTC, before the first target date, we fixed a four-week evaluation from December 14, 2026 inclusive through January 11, 2027 exclusive. Run the existing report with `registered_on=2026-12-10`, `holdout_start=2026-12-14`, and `holdout_end=2027-01-11`. Compare both alternatives with persistence for all six synthetic departments. Report every supported method and department with paired counts, mean absolute error and signed bias; stratify at the existing 80% high-occupancy threshold. Report sparse or absent support explicitly. Keep these dates, methods and definitions fixed even if some days have no forecasts or census observations.

### Forecast error support

Filtering the October 2–December 9 retrospective backtest to department days at or above 80% of configured synthetic bed capacity left one department-day. Persistence missed by 16 beds on that target; the weekday estimate missed by 43. No qualifying trailing-three-day comparison existed. One retrospective target cannot rank the methods for high occupancy. The next unused target, December 10, lacked an eligible preceding observed origin under the same backtest rule. Prospective observations and error rows will provide additional matched evidence.

### Time-separated training and fallback verification

[Databricks validation run 326634709232845](https://dbc-11dcf304-ed66.cloud.databricks.com/jobs/runs/326634709232845?o=7474657016054534) trained a separate synthetic model with a November 2 UTC cutoff. Both event time and ingestion time had to precede the cutoff. The training split contained 2,065 encounters. Internal holdout macro-F1 was 0.7372 across 835 encounters. The registered test model reached READY as version 1 from MLflow run `6124fbdc4b42416e893891553a6ff225`.

The frozen model then scored 1,735 encounters from later, previously unseen patients through December 9. Macro-F1 was 0.720824, accuracy was 0.673775, multiclass Brier score was 0.402345 and ordinal mean absolute error was 0.344092. It correctly classified 170 of 533 synthetic class-4 encounters. These results measure retrospective generalization to later simulated encounters. Prospective occupancy evaluation still requires matched observations from future target dates.

Retrying the completed training decision with fitting disabled recovered the recorded result. A deliberately incorrect probability vector exercised fallback to the verified incumbent in the isolated registry model. Production Champion remained version 19. To reproduce the bounded check, run [the manual validation script](../scripts/submit_temporal_training_check.py) against the synthetic workspace.

### Prediction run trace and interrupted registration

New intake and revised-vital predictions store the bound job run ID in `scoring_job_run_id`. Use that ID to find the Databricks Jobs task and `model_run_id` to find the MLflow training run. Earlier rows and manual notebook executions without a job ID retain NULL.

On December 10 an isolated registration deliberately stopped after uploading the original MLmodel file for shadow version 2. The Files API refused to generate read credentials for a PENDING_REGISTRATION version. The source tracked model was available, but the workspace could not verify the pending destination bytes. Finalizing that version through a private API would require trusting unverified destination content. The test version was removed after the check. The previously verified shadow version 1 survived, and all 19 production versions reported READY. For a stalled production version, preserve the release and source IDs, retain the verified incumbent and use Databricks support if the version stays pending beyond the bounded polling interval.


## Model source revision

The scheduled model task receives a SHA-256 of
[the triage training notebook](../src/notebooks/04_train_triage_model.py).
The release manifest hashes this revision with the sample and model settings.
The GitHub deployment summary records the exact bundle commit separately.
Changes to workflows or repository documentation keep the model source
revision stable.

After changing the training notebook, run the command below and update
`variables.model_code_revision.default` in [databricks.yml](../databricks.yml).
The test and deployment preview check the value against the actual bytes.

```sh
sha256sum src/notebooks/04_train_triage_model.py
```

### Revised-vital sensitivity on the deployed model

The persisted vital sensitivity comparison requires each revision key to occur once across all scoring runs and each original encounter prediction to occur once. It checks that both acuity labels are valid and that the model lineage matches. The later synthetic vital revisions have no independent outcome labels.

Run the [event sensitivity query](../sql/evaluate_vital_revision_sensitivity.sql) with the Databricks scoring job run ID. The comparison pairs the intake prediction with each identifiable vital event from the same encounter, registered version and MLflow run. It excludes cross-model comparisons. Compare the paired count with the revision manifest to assess coverage.

In [run 276059268868573](https://dbc-11dcf304-ed66.cloud.databricks.com/jobs/484367296292508/runs/276059268868573?o=7474657016054534), the SQL warehouse paired all 548 unique revision events from 108 synthetic encounters with their v19 intake predictions. The predicted class changed for 158 events (28.8%), including 12 events (2.2%) that moved two or more classes. The mean change in raw maximum probability was −0.0429 across 548 pairs. All 548 revisions had a feature timestamp and internally consistent shock index. Repeated vital events share encounters. These figures measure within-encounter sensitivity. The generator supplies no independent post-vital outcome against which to validate accuracy.

A retry restoring an existing registration must match the originating training run as well as the release key and training manifest. Exact-artifact probability verification also requires identical matrix dimensions. A flattened or broadcast-compatible array fails this check before any alias write. An isolated READY test registration rejected a foreign replay origin while preserving its original alias.

Encounter journey arrays expose the most recent 100 events in chronological order and include the total event count and a truncation flag. Admission/discharge times, transfer counts and completed length of stay still use the full encounter history. The underlying ADT data is unchanged.

The prospective evaluation excludes duplicated forecast keys, unavailable or out-of-range occupancy values, and alternative/persistence pairs that disagree on the actual observation or capacity. Its support counts reflect eligible matched pairs, not raw joined rows; investigate excluded rows before interpreting performance.

The optional isolated temporal-check launcher tags the original production training notebook's exact SHA-256, consistent with the deployed model release identity. Its appended validation harness remains separate from the production scoring code. No temporal job was submitted for this change.

The prospective error report requires the next-day target, a valid department, stored absolute error matching forecast minus observed magnitude, and a high-occupancy flag consistent with the observed 80% capacity threshold. Inconsistent stored rows are excluded from matched metrics; investigate their source instead of interpreting them as measured accuracy.

The independent revised-vital sensitivity benchmark pairs each latest generated vital event with its original intake prediction by patient and encounter, not array position. It reports unmatched intake support and rejects ambiguous keys. It still provides no independent later-vital outcome accuracy.

The independent synthetic benchmark checks five-class probability shape, class identity, finite values, normalization and agreement with predicted classes before reporting uncertainty or exercising isolated registry promotion. A malformed output fails the benchmark instead of producing misleading probability evidence. This does not modify the production Champion or establish clinical calibration.

Operational Gold requires populated event, patient and encounter keys and includes events only after their event timestamp. Training history retains the five-minute ingestion tolerance.

### Model-version feature quality

The [feature-quality report](../sql/evaluate_triage_feature_quality_by_version.sql) compares the recent seven days and the preceding 21 days within each registered version and originating MLflow run. Records with an unknown version or run still have counts and quality rates, with a separate status for the missing lineage. It separates missing or NaN values from out-of-range values. Only valid values contribute to means. Both cohorts need 50 valid observations from the same known lineage to qualify for review. Zero-support rates stay null.

The [categorical input report](../sql/monitor_triage_categorical_drift.sql) covers arrival mode, arrival weekday and sex separately for each model version and training run. It counts missing values and categories seen in just one window. The report compares the most recent seven days with the preceding 21 within the same model lineage and reports a share change only when both windows contain at least 50 observations. A missing window gives a NULL share. Synthetic population and generator changes can shift these distributions.

The training run records the version and source run of the Champion used for its holdout comparison. Immediately before changing the alias, the job checks that this incumbent is still current. A retried release already pointing to its verified candidate returns without rewriting the alias. A displaced incumbent or a legacy replay missing the original comparison identity cannot authorize an alias update. Databricks does not expose a conditional alias write here; use the existing single-concurrency job as the production alias writer.

For an independently reviewed **synthetic** event cohort, the [paired revision evaluation](../scripts/evaluate_revised_vital_labels.py) accepts two CSVs. Use the [scoring-run export query](../sql/export_synthetic_revision_pairs.sql) for the first CSV. It returns the event identifiers, feature timestamp, two scores and both original model lineages. The evaluator rejects cross-model pairs. The second contains the three event identifiers, review_id, reviewed_at, label_origin and reference_acuity. Use `independent_synthetic_review` only for documented reviews made independently of the predictions and intake label. Review provenance requires external verification. The script reports missing support and paired ordinal errors by model lineage. Repeated events within an encounter are correlated. No independent revised-vital outcomes are currently available from the generator.

The paired evaluator also reports class-specific support/recall, accuracy, macro-F1 across the fixed five classes, and balanced accuracy across classes with reference support. An absent class has NULL recall; its F1 contributes zero to the fixed-five-class macro average when some reviewed events exist. With no independent reviews, every performance metric remains NULL. Always report the five support counts, reviewed patients, encounters and events; a single supported class or repeated events cannot establish suitability or statistical significance. No promotion threshold is inferred from these metrics.

The export preserves both intake-event identities, measurement timestamps, latest contributing input-ingestion timestamps, scoring times and raw maximum probabilities. Contradictory event identities, a feature measured or ingested after its prediction, an original intake prediction scored after its revision, inconsistent composite revision time and invalid confidence fail the evaluator. Independent reviews may precede scoring but must follow the feature event. Missing legacy provenance remains unknown. Raw-confidence differences use only pairs with both values and include unreviewed pairs, making them a sensitivity measure rather than a performance estimate; the output states that population separately.

For a proposed temporal patient holdout, optionally pass `--training-population training_population.csv`. The CSV must contain `patient_id`, `model_version`, `model_run_id`, `training_cutoff` and `train_cohort_sha256` for the complete unique training-patient population of each evaluated model lineage. Obtain the cutoff and digest from that exact run's existing `careflow_training_cutoff` and `careflow_train_cohort` tags. The evaluator recomputes the existing sorted-ID digest, rejects incomplete/conflicting populations and requires complete pair provenance, zero patient overlap across all encounters, and intake measurements/ingestion and vital measurements strictly after the training cutoff. An old cohort cannot be reconstructed from its digest alone. Independently verify the supplied export and native run identity; matching caller-supplied values is not authentication. Without this optional evidence the report labels patient/temporal holdout `NOT_VERIFIED`.

```bash
python scripts/evaluate_revised_vital_labels.py synthetic_pairs.csv independent_reviews.csv \
  --training-population training_population.csv
```

The command hashes the exact evaluated CSV byte snapshots and evaluator source in its JSON output. Keep the report with the approved cohort definition, source/Delta-version exports and review records. The evaluator neither trains nor promotes a model, and generated regression fixtures are not independent observed labels. Actual revised-vital suitability remains **BLOCKED — FUTURE OBSERVATION** pending independently reviewed synthetic outcomes, a verified held-out cohort and accepted evaluation criteria. Native provenance still requires approved access.

The isolated chronological evaluation reports encounter coverage, accuracy and mean confidence minus accuracy at fixed raw-probability thresholds of 0, 0.5, 0.75 and 0.9. A threshold with zero observations has no accuracy or confidence gap. The report uses later synthetic intake encounters from patients outside the training window. It evaluates confidence without fitting a calibrator or choosing a cutoff on these patients. It supplies no independent labels for revised vitals.

Forecast issuance freezes one UTC origin for the census write and the forecast calculation. The job issues estimates only while that origin day is still current in UTC. A midnight crossover can leave a missing forecast, which remains missing. Duplicate department-day snapshots and impossible bed counts do not supply a lag. A three-day estimate needs three distinct valid days; persistence can still use a valid origin when an earlier day is ambiguous.

Issuance and scoring require one observation with a timestamp on its claimed UTC day, no later than query time, and an occupied-bed count within the recorded capacity. Scoring also requires one issued forecast for the department, origin and method, with its exact next-day target and a forecast within capacity. The nightly task skips ambiguous keys and leaves existing error rows unchanged. Investigate rejected source evidence before treating gaps as forecasts with zero error.

The registry lookup treats an explicitly missing model or alias as a bootstrap condition. A generic invalid-parameter error mentioning Champion stops the job. The compatibility path for older registries recognizes only an explicit missing-alias message for the exact requested name.

New predictions retain the selected Silver intake event ID. For intake, `feature_snapshot_ts` is the triage event time and `feature_inputs_ingested_at` is its ingestion time. Revised-vital features combine intake and vital measurements, so the feature timestamp is the later of the two event times, and the input ingestion timestamp is the later of their two known ingestion times. The original vital event time remains in `latest_vital_ts`. Unknown intake ingestion leaves the combined ingestion time NULL. Historical prediction rows retain unknown provenance.

Release recovery inspects up to 25 matching training attempts before fitting. One earlier completed decision or verification artifact survives newer incomplete attempts. Multiple durable runs, a larger history, or an active matching attempt stop automatic recovery. Reconcile the matching MLflow run IDs and the bound Jobs task before retrying; terminate an orphaned tracking run only after confirming its worker has stopped. No tracking runs are automatically deleted or terminated.

The numeric monitor excludes future event timestamps and labels its comparison population ALL_INTAKE. Use the exact-version and training-run feature-quality report for within-model comparisons. Output class shares and historical agreement distinguish training runs. The class distribution counts each encounter once and excludes observations with blank identity, a future timestamp, an invalid class, or conflicting eligible prediction evidence. Missing, NaN, and out-of-range confidence count as unknown while the valid class still contributes to its share. The quality view counts identical repeated encounter predictions and labels once; conflicting or incomplete values do not establish agreement. The version-level report also excludes ambiguous model lineage.

With local PySpark available, run `python tests/integration/check_model_monitoring.py` to execute the four monitoring queries on isolated fixtures. The test covers current, expired and future events, repeated or conflicting encounter evidence, and distinct MLflow runs for one registered version.

The deterministic 500-patient `occupancy-los-170` generator fixture emitted 278 discharges with observed LOS between 221 and 470 minutes; 222 encounters had no discharge in that fixture. The local Spark regression uses committed zero census records, a partial day with ADT activity, and three methods on one shared origin. Run `python tests/integration/check_historical_census_backtest.py` in a local PySpark environment. A complete committed census establishes a recorded observation; the report cannot certify that every external hospital event arrived. It does not infer clinical LOS or establish future forecast performance.

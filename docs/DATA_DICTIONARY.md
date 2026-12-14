# CareFlow360 data dictionary

All core inputs are generated. Event time records when a synthetic event occurred; `_ingest_ts` records when it arrived. Those timestamps are not interchangeable. The 02:00 UTC job triggers processing; it does not continuously monitor patients.

Names below omit the catalog. In the bound layout, pipeline datasets are in `careflow360`, and presentation names use the split schemas shown. The manual unified layout retains the `bronze_`, `silver_` and `gold_` prefixes in its isolated schema.

## Sixteen managed pipeline datasets

| Dataset | Type | Grain, purpose and lineage |
| --- | --- | --- |
| `bronze_triage` | Streaming table | Landed triage occurrences, including repeated IDs; typed source fields plus arrival metadata |
| `bronze_vitals` | Streaming table | Landed vital-event occurrences |
| `bronze_adt` | Streaming table | Landed admission/transfer/discharge occurrences |
| `bronze_chief_complaints` | Streaming table | Landed complaint-event occurrences |
| `silver_triage` | Streaming table | Accepted/deduplicated triage event IDs; range checks and derived features |
| `silver_vitals` | Streaming table | Accepted/deduplicated vital event IDs; synthetic operational threshold flag |
| `silver_adt` | Streaming table | Accepted/deduplicated ADT event IDs with supported event types |
| `silver_chief_complaints` | Streaming table | Accepted/deduplicated complaint event IDs with nonempty normalized text |
| `silver_triage_quarantine` | Materialized view | Retained Bronze triage rows failing quality rules, with rejection reason |
| `silver_event_rejections` | Materialized view | Rejection evidence across all four retained Bronze streams; excludes narrative/vital payload fields |
| `silver_patient_location_history` | Streaming table | Legacy AUTO CDC SCD2 state/history keyed by patient and encounter; checkpoint-owned |
| `gold_patient_360` | Materialized view | **One latest triage encounter per patient** with encounter-scoped vitals, complaint and reconciled location |
| `gold_hospital_command_center` | Materialized view | One aggregate row; active/ED/ICU/alert counts and average acuity. Empty input yields zero counts and null average |
| `gold_department_hourly` | Materialized view | Department and hour ADT-event counts by supported event type; not an occupancy snapshot |
| `gold_live_alerts` | Materialized view | Current admitted patient/encounter rows meeting synthetic operational thresholds; may be empty |
| `gold_triage_training` | Materialized view | Event-grain accepted triage feature rows; a patient/encounter may have multiple rows. The trainer separately selects the earliest eligible Silver intake |

The nine streaming tables prohibit full refresh. Bronze requires non-null identities and timestamp; dropped input is not guaranteed to appear in Silver rejection tables. Preserve landing files and inspect pipeline expectation metrics. Deduplication and lateness depend on the configured state mode; see [replay recovery](REPLAY_RECOVERY.md).

## Twenty-three split-layout views

| Schema | Views | Count |
| --- | --- | --- |
| `careflow360_bronze` | `triage`, `vitals`, `adt`, `chief_complaints` | 4 |
| `careflow360_silver` | `triage`, `triage_quarantine`, `event_rejections`, `vitals`, `adt`, `chief_complaints`, `patient_location_history` | 7 |
| `careflow360_gold` | `patient_360`, `hospital_command_center`, `department_hourly`, `live_alerts`, `triage_training` | 5 |
| `careflow360_gold` | `triage_model_quality`, `triage_predictions_current`, `department_capacity_forecast`, `encounter_journeys` | 4 |
| `careflow360_gold` | `triage_feature_monitor`, `triage_version_agreement`, `triage_output_distribution` | 3 |

Notebook 03 creates the first 20 unique views, with prediction-dependent views created once their source exists. Notebook 04 recreates the two prediction-dependent views and adds the final three monitors. Repeated definitions are not extra distinct assets.

Most views project their corresponding pipeline datasets. Exceptions and consumer semantics:

| View | Grain and interpretation |
| --- | --- |
| `silver.patient_location_history` | One deterministically ordered valid Silver ADT transition interval per patient/encounter; timestamp, event-type precedence and event ID break ties. It is distinct from the internal CDC table |
| `gold.encounter_journeys` | One patient/encounter journey from recorded ADT transitions. Completed stay duration requires valid admit/discharge ordering |
| `gold.triage_predictions_current` | Stored intake predictions joined to the current patient/encounter pair; historical predictions remain in the physical table |
| `gold.triage_model_quality` | Historical prediction/label agreement by observed synthetic class; can include training rows, so it is not held-out model accuracy |
| `gold.department_capacity_forecast` | One department with current synthetic occupancy/capacity and a scenario; it is not an observed future count |
| `gold.triage_feature_monitor` | Twelve numeric input-feature summaries comparing recent and reference windows over the declared `ALL_INTAKE` population; insufficient windows remain explicit. The separate feature-quality SQL report supplies exact model/run comparisons |
| `gold.triage_version_agreement` | Aggregate observed-label agreement by model lineage |
| `gold.triage_output_distribution` | Synthetic predicted-class shares by model lineage and time window |

Here `silver.` and `gold.` abbreviate the configured split schemas, not literal catalog names.

## Seven notebook-managed physical Gold tables

| Table | Identity and purpose | Writer |
| --- | --- | --- |
| `triage_predictions` | One immutable intake prediction per `(patient_id, encounter_id)`; source intake event, features, model version/run, scoring run/time and input arrival evidence. Legacy unknown lineage remains unknown | Notebook 04 |
| `triage_vital_prediction_history` | One identifiable revision per patient/encounter/vital-event ID; legacy unknown IDs are preserved. Conflicting payloads fail closed | Notebook 04 |
| `policy_chunks` | Stable chunk ID, document ID, title, text and `synthetic_demo_policy` source. Six fabricated documents; no clinical policy authority | Notebook 05 |
| `chief_complaint_categories` | Complaint identity and optional synthetic category; unclassified rows work without an AI endpoint | Notebook 03, optional notebook 11 enrichment |
| `department_daily_occupancy` | Frozen observed occupancy by department/date, derived from canonical transitions | Notebook 03 |
| `department_occupancy_forecast_history` | As-issued department forecast, origin/target date and method; preserves evidence for prospective evaluation | Notebook 03 |
| `department_occupancy_errors` | Forecast-to-observation comparison when the matching target observation exists; no future actual is invented | Notebook 03 |

## Correct count and join semantics

- **Current patients:** distinct `patient_id` in Patient 360; active counts additionally require `is_currently_admitted`.
- **Encounter arrivals:** distinct `(patient_id, encounter_id)` in the selected triage interval. Triage event rows are not necessarily distinct encounters.
- **Predicted encounters:** distinct patient/encounter pairs in historical intake predictions. A returning patient can contribute more than one encounter.
- **Current alert patients:** distinct admitted patients whose current encounter meets the synthetic flag. Joining an event-grain table must not inflate this measure.
- **Training view joins:** Patient 360 to `triage_training` by patient/encounter is one-to-many. Current `live_alerts` joins are at most one matching row for that current pair.
- **Time windows:** dashboard triage-arrival dates are UTC event dates. Ingestion, scoring, source event and forecast target dates answer different questions.

The executable SQL and Python are authoritative for exact types/projections: [pipeline sources](../src/pipelines/), [presentation notebook](../src/notebooks/03_create_views.py), [model notebook](../src/notebooks/04_train_triage_model.py). These definitions do not prove that the current workspace has all assets; the [acceptance report](../FINAL_ACCEPTANCE_REPORT.md) identifies that blocker.

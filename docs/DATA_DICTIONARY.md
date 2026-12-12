# CareFlow360 data dictionary

All data in this deployment is synthetic. The schedule at 02:00 UTC starts a
triggered Lakeflow refresh. The presentation task reads that update, the model
task scores new eligible rows, and the validator checks the committed replay.

| Dataset | Row grain and identity | Freshness and lineage |
| --- | --- | --- |
| `careflow360_bronze.triage`, `vitals`, `adt`, `chief_complaints` | One landed source row per event occurrence. The event ID is the replay identity within its stream. Repeated IDs may appear in Bronze. | Backed by the managed Lakeflow tables in `careflow360`. The generator's immutable manifest records files and checksums by job run. |
| `careflow360_silver.adt` and other event presentation views | One accepted event per event ID in each stream under the configured quality and deduplication rules. | Event time describes when the event occurred. Ingestion time and the source path identify arrival. Inspect rejection and late-arrival evidence separately. |
| `careflow360_silver.patient_location_history` | One ordered interval per patient and encounter transition. Several transitions can share a timestamp. An open interval has no end timestamp. | The public view derives its intervals from valid Silver ADT and uses deterministic tie-breaking. The internal managed CDC table has separate checkpoint state. |
| `careflow360_gold.patient_360`, `encounter_journeys` | One row per patient and encounter. Journey times come from the recorded encounter transitions. | Observed state refreshed from the pipeline and the presentation task. |
| `careflow360_gold.department_capacity_forecast` | One row per department. | Near-term occupancy scenario from the current synthetic census and configured capacity. It is not an observed future count. |
| `careflow360_gold.department_daily_occupancy`, `department_occupancy_forecast_history`, `department_occupancy_errors` | Daily observed census by department. Forecasts and joined error records use an origin date, department and method. | The presentation task keeps frozen observations and forecasts. Evaluation requires observation on the corresponding target date. See the implementation for table names and exact joins. |
| `careflow360_gold.triage_predictions` | One immutable intake prediction per patient and encounter. | Includes the intake event, feature snapshot, scoring time, and actual model version and run identity where available. |
| `careflow360_gold.triage_vital_prediction_history` | One revision per patient, encounter and vital event ID. | Carries the feature snapshot and input ingestion timestamps. Historical rows can have an unknown event ID. The append-only writer validates known keys, rejects conflicting source payloads and leaves eligible deferred revisions for the next run. |

Review [architecture](ARCHITECTURE.md), the
[presentation notebook](../src/notebooks/03_create_views.py), the
[model notebook](../src/notebooks/04_train_triage_model.py) and
[replay recovery](REPLAY_RECOVERY.md) for the corresponding runtime contracts.

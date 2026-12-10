# Synthetic model and hospital operations

Notebook 03 publishes department capacity and encounter journeys after Lakeflow refresh. Department bed counts match the synthetic generator. The next-day occupancy forecast is a persistence baseline repeated from the current occupied-bed count. Journey events are ordered by timestamp and event ID. Completed length of stay requires admission and discharge within the same encounter. Incomplete episodes have a null completed stay.

Notebook 04 fits a candidate on bootstrap or Sundays UTC and runs intake inference every day. Use the notebook widget `training_mode=inference` to skip a fit or `force` to evaluate a candidate manually. Weekly fitting and daily scoring share the existing single-concurrency task. A rejected candidate leaves the incumbent in place. Tied scores retain the existing version. The current candidate’s patient holdout can contain encounters used by an older Champion, so the comparison is a release guard on synthetic data. Independent external evaluation remains unmeasured. A candidate which passes the baseline and same-holdout comparison is registered. Before changing the Champion alias, the task loads that exact UC version, checks its source run and requires identical holdout predictions. A failed artifact check leaves the old alias intact. On a registry error the job continues daily scoring only after reading back the same READY incumbent version and run ID. It records the failure in the candidate MLflow run. A first install without a verified Champion fails closed.

Intake predictions retain their original patient/encounter key. New rows carry the UC version, run ID and scoring timestamp. Legacy rows keep null lineage. A separate insert-only history records up to 4,000 latest observed vital revisions per execution. Read revisions per encounter in timestamp order to compare synthetic predictions after updated vitals. Intermediate vitals between daily observations can be absent. The model was trained on synthetic intake features; applying it to updated vitals is exploratory.

The feature monitor compares seven recent days of scored intake encounters with the preceding 21 days. It exposes sample sizes and standardized changes in the means of three numeric inputs and the output class index. An empty window or constant reference feature yields a null shift. Version-level agreement includes in-sample encounters. Patient-held-out evaluation metrics remain in MLflow. The dashboard shows scheduled estimates, feature shift and agreement.

For rollback, restore a previous verified version as Champion and run inference with the pinned artifact. Existing predictions and their recorded provenance remain intact. For a software rollback keep the three nullable lineage columns and a compatible writer. The older writer enforces exact source/target schema equality and would reject the expanded table. Notebook 11 optionally classifies 50 unseen synthetic complaint categories per invocation.

## Model and forecast evidence

The existing CareFlow360 workflow runs daily at 02:00 UTC. Its scoring task evaluates eligibility for training on Sundays UTC and on bootstrap. Databricks Jobs recorded the December 10, 2026 scheduled run as successful. Later scheduled runs require separate observation. The Jobs billing system table recorded 1.2571 DBUs for that scheduled run and 4.1633 DBUs across three CareFlow runs visible from December 1–10. The December 10 manual repair was absent from that billing query at check time.

The exact Unity Catalog Champion version 19 scored 600 freshly generated synthetic patients that were never ingested into the live workspace. The reference candidate used 1,400 different synthetic patients from the same generator. There was zero patient overlap. These results measure performance on this synthetic data-generating process.

| Model | Accuracy | Balanced accuracy | Macro-F1 |
| --- | ---: | ---: | ---: |
| Majority baseline | 0.3133 | 0.2000 | 0.0954 |
| Pinned Champion v19 | 0.8050 | 0.8528 | 0.8444 |
| Candidate | 0.8533 | 0.8866 | 0.8795 |

The cohort held 34, 89, 188, 177 and 112 observations across acuity classes 1 through 5. Champion recall in class 4 was 0.5141 on 177 synthetic patients, the lowest class result. The benchmark recorded no production alias change. The temporary local MLflow registry advanced its test alias from v1 to v2 after exact artifact prediction verification and held the alias when tested with a mismatched artifact.

Run the bounded local benchmark with `python scripts/evaluate_synthetic_triage.py` using the project's test dependencies and MLflow (tested with MLflow 3.18.1 and scikit-learn 1.7.2). Add `--read-champion-version 19` with workspace authentication for the optional read-only comparison against the pinned version while it remains Champion. The script keeps generated cohort rows and local registry files outside the workspace. The isolated Databricks serverless run trained on the same 1,400 synthetic patients and scored 600 unseen patients. It recorded accuracy 0.8583, balanced accuracy 0.8905 and macro-F1 0.8837. Its driver-local MLflow registry promoted the verified artifact from v1 to v2 and preserved v2 after an artifact mismatch. A separate Unity Catalog attempt reached artifact registration, where the workspace resource policy denied the underlying upload. Unity Catalog promotion remains unverified. The production Champion stayed on version 19. [Successful serverless validation run](https://dbc-11dcf304-ed66.cloud.databricks.com/?o=7474657016054534#job/499407638997139/run/420045024505422)

## Monitoring and retraining

The live prediction monitor uses a recent 7-day window and a preceding 21-day reference window. On December 10 all four features had 51 recent observations and zero reference observations. The updated view emits `INSUFFICIENT_REFERENCE` until at least 50 reference observations exist. It also checks for at least 50 recent observations and nonzero reference variance. With sufficient data, a standardized absolute mean shift of at least 0.5 prompts review. It does not promote or trigger retraining. Review data quality and run a held-out evaluation before choosing a manual candidate fit.

The isolated synthetic reference and cohort had 1,400 and 600 heart-rate readings. The measured shift was −0.034 reference standard deviations under the common generator, and an injected +15 bpm shift measured +0.731. These checks exercise interpretation while live reference counts accumulate.

## Occupancy forecast backtest

The [read-only persistence backtest](../sql/evaluate_occupancy_forecast.sql) reconstructs daily 02:00 UTC as-of census. It applies the 48-hour active-location window, counts distinct occupied beds, and scores each forecast against the next day's reconstructed census. It excludes pairs with no ADT activity in either input interval and uses deterministic event ordering for timestamp ties. The October 2–December 9, 2026 slice supplied 30 adjacent pairs and 180 department-day comparisons. The baseline produced MAE 3.14 beds, RMSE 7.30 beds, and signed forecast-minus-observed bias +1.10 beds. These are backtest results on synthetic history.

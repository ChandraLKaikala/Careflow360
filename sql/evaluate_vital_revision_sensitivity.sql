-- Read-only comparison of event-keyed synthetic revisions to their original intake.
-- Each row is an event. A patient can contribute many revisions.
-- Later vitals have no independent outcome labels in this generator.
WITH revisions AS (
  SELECT *
  FROM workspace.careflow360_gold.triage_vital_prediction_history
  WHERE scoring_job_run_id = :scoring_job_run_id AND vital_event_id IS NOT NULL
), unique_revision_keys AS (
  SELECT h.patient_id, h.encounter_id, h.vital_event_id
  FROM workspace.careflow360_gold.triage_vital_prediction_history h
  LEFT SEMI JOIN (SELECT DISTINCT patient_id, encounter_id, vital_event_id FROM revisions) requested
    USING (patient_id, encounter_id, vital_event_id)
  GROUP BY h.patient_id, h.encounter_id, h.vital_event_id
  HAVING count(*) = 1
), intake AS (
  SELECT *, count(*) OVER (PARTITION BY patient_id, encounter_id) AS key_rows
  FROM workspace.careflow360_gold.triage_predictions
), paired AS (
  SELECT r.scoring_job_run_id, r.model_version, r.model_run_id,
         r.patient_id, r.encounter_id, r.vital_event_id, r.feature_snapshot_ts,
         abs(r.predicted_triage_acuity - p.predicted_triage_acuity) AS class_distance,
         CASE WHEN r.raw_max_probability BETWEEN 0 AND 1
                   AND p.raw_max_probability BETWEEN 0 AND 1
              THEN r.raw_max_probability - p.raw_max_probability END AS probability_change,
         r.shock_index, try_divide(r.heart_rate, r.systolic_bp) AS expected_shock_index
  FROM revisions r
  JOIN unique_revision_keys k USING (patient_id, encounter_id, vital_event_id)
  JOIN intake p USING (patient_id, encounter_id)
  WHERE p.key_rows = 1
    AND r.predicted_triage_acuity BETWEEN 1 AND 5
    AND p.predicted_triage_acuity BETWEEN 1 AND 5
    AND p.model_version = r.model_version AND p.model_run_id = r.model_run_id
)
SELECT scoring_job_run_id, model_version, model_run_id, count(*) AS paired_vital_events,
       count(DISTINCT struct(patient_id, encounter_id)) AS paired_encounters,
       count(DISTINCT struct(patient_id, encounter_id, vital_event_id)) AS distinct_revisions,
       count_if(class_distance > 0) AS changed_class,
       count_if(class_distance >= 2) AS changed_two_or_more_classes,
       count(probability_change) AS paired_probabilities,
       avg(probability_change) AS mean_raw_probability_change,
       count_if(feature_snapshot_ts IS NULL) AS missing_feature_timestamps,
       count_if(NOT (shock_index <=> expected_shock_index)
                AND coalesce(abs(shock_index - expected_shock_index) > 1e-8, true))
         AS inconsistent_shock_index
FROM paired
GROUP BY scoring_job_run_id, model_version, model_run_id

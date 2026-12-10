-- Export the two stored predictions for independently reviewed synthetic events.
-- Keep both model lineages so the paired evaluator can reject mismatches.
SELECT r.patient_id, r.encounter_id, r.vital_event_id,
       date_format(r.feature_snapshot_ts, 'yyyy-MM-dd HH:mm:ss.SSSSSSXXX') AS feature_snapshot_ts,
       p.model_version AS intake_model_version, p.model_run_id AS intake_model_run_id,
       r.model_version AS revision_model_version, r.model_run_id AS revision_model_run_id,
       p.predicted_triage_acuity AS intake_class, r.predicted_triage_acuity AS revision_class
FROM workspace.careflow360_gold.triage_vital_prediction_history r
JOIN workspace.careflow360_gold.triage_predictions p USING (patient_id, encounter_id)
WHERE r.scoring_job_run_id = :scoring_job_run_id AND r.vital_event_id IS NOT NULL

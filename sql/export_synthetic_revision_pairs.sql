-- Export the two stored predictions for independently reviewed synthetic events.
-- Keep both model lineages so the paired evaluator can reject mismatches.
-- Run in a UTC session. Retained NULL lineage/provenance stays unknown.
-- revision_feature_inputs_ingested_at is the latest contributing input ingestion,
-- not a separately reconstructed original vital-ingestion timestamp.
SELECT r.patient_id, r.encounter_id, r.vital_event_id,
       date_format(r.feature_snapshot_ts, 'yyyy-MM-dd HH:mm:ss.SSSSSSXXX') AS feature_snapshot_ts,
       date_format(p.feature_snapshot_ts, 'yyyy-MM-dd HH:mm:ss.SSSSSSXXX') AS intake_feature_snapshot_ts,
       date_format(p.feature_inputs_ingested_at, 'yyyy-MM-dd HH:mm:ss.SSSSSSXXX') AS intake_feature_inputs_ingested_at,
       date_format(p.scored_at, 'yyyy-MM-dd HH:mm:ss.SSSSSSXXX') AS intake_scored_at,
       date_format(r.latest_vital_ts, 'yyyy-MM-dd HH:mm:ss.SSSSSSXXX') AS latest_vital_ts,
       date_format(r.feature_inputs_ingested_at, 'yyyy-MM-dd HH:mm:ss.SSSSSSXXX') AS revision_feature_inputs_ingested_at,
       date_format(r.scored_at, 'yyyy-MM-dd HH:mm:ss.SSSSSSXXX') AS revision_scored_at,
       p.intake_event_id, r.intake_event_id AS revision_intake_event_id,
       p.model_version AS intake_model_version, p.model_run_id AS intake_model_run_id,
       r.model_version AS revision_model_version, r.model_run_id AS revision_model_run_id,
       p.predicted_triage_acuity AS intake_class, r.predicted_triage_acuity AS revision_class,
       p.raw_max_probability AS intake_raw_max_probability,
       r.raw_max_probability AS revision_raw_max_probability
FROM workspace.careflow360_gold.triage_vital_prediction_history r
JOIN workspace.careflow360_gold.triage_predictions p USING (patient_id, encounter_id)
WHERE r.scoring_job_run_id = :scoring_job_run_id AND r.vital_event_id IS NOT NULL

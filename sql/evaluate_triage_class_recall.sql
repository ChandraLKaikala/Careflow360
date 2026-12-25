-- Stored synthetic agreement, not an out-of-sample or clinical metric.
-- Duplicate predictions, missing/ambiguous labels and invalid classes are
-- reported separately rather than inflating or silently disappearing from support.
WITH predictions AS (
  SELECT *, COUNT(*) OVER (PARTITION BY patient_id, encounter_id) AS prediction_rows
  FROM workspace.careflow360_gold.triage_predictions
), labels AS (
  SELECT patient_id, encounter_id, COUNT(*) AS label_rows, MAX(triage_acuity) AS actual_class
  FROM workspace.careflow360_gold.triage_training
  GROUP BY patient_id, encounter_id
), checked AS (
  SELECT COALESCE(p.model_version, 'unknown legacy') AS model_version,
         p.model_run_id, p.predicted_triage_acuity,
         CASE WHEN length(trim(p.patient_id)) > 0 AND length(trim(p.encounter_id)) > 0
                   AND p.patient_id = trim(p.patient_id) AND p.encounter_id = trim(p.encounter_id)
                   AND CAST(p.model_version AS STRING) RLIKE '^[1-9][0-9]{0,18}$'
                   AND length(trim(p.model_run_id)) > 0 AND p.model_run_id = trim(p.model_run_id)
                   AND p.prediction_rows = 1 AND t.label_rows = 1
                   AND t.actual_class IN (1,2,3,4,5)
                   AND p.predicted_triage_acuity IN (1,2,3,4,5)
              THEN t.actual_class END AS actual_class
  FROM predictions p LEFT JOIN labels t
    ON p.patient_id = t.patient_id AND p.encounter_id = t.encounter_id
)
SELECT model_version, model_run_id, actual_class,
       CASE WHEN actual_class IS NULL THEN 'EXCLUDED_INVALID_OR_UNMATCHED' ELSE 'EVALUABLE' END AS coverage_status,
       COUNT(*) AS support,
       CASE WHEN actual_class IS NOT NULL
            THEN SUM(CASE WHEN predicted_triage_acuity = actual_class THEN 1 ELSE 0 END) END AS correct_predictions,
       CASE WHEN actual_class IS NOT NULL
            THEN ROUND(1.0 * SUM(CASE WHEN predicted_triage_acuity = actual_class THEN 1 ELSE 0 END) / COUNT(*),4) END AS class_recall
FROM checked
GROUP BY model_version, model_run_id, actual_class
ORDER BY model_version, model_run_id, actual_class;

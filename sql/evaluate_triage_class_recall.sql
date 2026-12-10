-- Stored synthetic agreement by actual class and model lineage.
-- This population includes training encounters. Use the isolated cohort
-- benchmark for out-of-sample performance.
SELECT coalesce(p.model_version, 'unknown legacy') AS model_version,
       t.triage_acuity AS actual_class,
       count(*) AS support,
       count_if(p.predicted_triage_acuity = t.triage_acuity) AS correct_predictions,
       round(try_divide(count_if(p.predicted_triage_acuity = t.triage_acuity), count(*)), 4) AS class_recall
FROM workspace.careflow360_gold.triage_predictions p
JOIN workspace.careflow360_gold.triage_training t USING (patient_id, encounter_id)
GROUP BY ALL
ORDER BY model_version, actual_class;

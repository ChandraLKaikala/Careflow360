-- Intake feature distributions, grouped by exact model lineage and event time.
-- Null/blank categories remain visible. A missing observation window has no share.
WITH observations AS (
  SELECT feature_snapshot_ts >= current_timestamp() - INTERVAL 7 DAYS AS is_recent,
         model_version, model_run_id,
         stack(3, 'arrival_mode', CAST(arrival_mode AS STRING),
                  'arrival_day', CAST(arrival_day AS STRING),
                  'sex', CAST(sex AS STRING)) AS (feature, raw_value)
  FROM workspace.careflow360_gold.triage_predictions
  WHERE feature_snapshot_ts >= current_timestamp() - INTERVAL 28 DAYS
    AND feature_snapshot_ts <= current_timestamp()
), categories AS (
  SELECT model_version, model_run_id, feature, NULLIF(TRIM(raw_value), '') AS category,
         sum(CASE WHEN is_recent THEN 1 ELSE 0 END) AS recent_n,
         sum(CASE WHEN is_recent THEN 0 ELSE 1 END) AS reference_n
  FROM observations GROUP BY model_version, model_run_id, feature, NULLIF(TRIM(raw_value), '')
), windows AS (
  SELECT *, SUM(recent_n) OVER cohort AS recent_total,
            SUM(reference_n) OVER cohort AS reference_total
  FROM categories
  WINDOW cohort AS (PARTITION BY model_version, model_run_id, feature)
)
SELECT *, try_divide(recent_n, recent_total) AS recent_share,
          try_divide(reference_n, reference_total) AS reference_share,
          CASE WHEN CAST(model_version AS STRING) RLIKE '^[1-9][0-9]{0,18}$'
                 AND length(trim(model_run_id)) > 0 AND model_run_id = trim(model_run_id)
                 AND recent_total >= 50 AND reference_total >= 50
               THEN try_divide(recent_n, recent_total) - try_divide(reference_n, reference_total)
          END AS supported_share_change
FROM windows
ORDER BY model_version, model_run_id, feature, category

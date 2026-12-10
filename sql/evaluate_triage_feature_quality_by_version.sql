-- Read-only diagnostic: isolate population quality by scoring model version.
-- Use the same synthetic ranges as the scheduled triage feature monitor.
WITH values_by_feature AS (
  SELECT COALESCE(CAST(model_version AS STRING), 'unknown legacy') AS model_version,
         feature_snapshot_ts,
         stack(12,
           'age', double(age), 'systolic_bp', double(systolic_bp),
           'diastolic_bp', double(diastolic_bp), 'heart_rate', double(heart_rate),
           'respiratory_rate', double(respiratory_rate), 'temperature_c', double(temperature_c),
           'spo2', double(spo2), 'gcs_total', double(gcs_total), 'pain_score', double(pain_score),
           'num_prior_visits', double(num_prior_visits), 'arrival_hour', double(arrival_hour),
           'shock_index', double(shock_index)) AS (feature, raw_value)
  FROM workspace.careflow360_gold.triage_predictions
  WHERE feature_snapshot_ts >= current_timestamp() - INTERVAL 28 DAYS
    AND feature_snapshot_ts <= current_timestamp()
), limits(feature,low,high) AS (
  VALUES ('age',0,120),('systolic_bp',20,300),('diastolic_bp',10,200),('heart_rate',20,250),
    ('respiratory_rate',1,100),('temperature_c',25,45),('spo2',0,100),('gcs_total',3,15),
    ('pain_score',0,10),('num_prior_visits',0,1000),('arrival_hour',0,23),('shock_index',0,10)
), features AS (
  SELECT v.model_version, v.feature,
         CASE WHEN feature_snapshot_ts >= current_timestamp() - INTERVAL 7 DAYS
              THEN 'recent' ELSE 'reference' END AS cohort,
         CASE WHEN raw_value IS NULL OR isnan(raw_value) THEN 'missing'
              WHEN raw_value BETWEEN low AND high THEN 'valid' ELSE 'invalid' END AS quality_state,
         CASE WHEN NOT isnan(raw_value) AND raw_value BETWEEN low AND high
              THEN raw_value END AS valid_value
  FROM values_by_feature v JOIN limits l ON v.feature=l.feature
), stats AS (
  SELECT model_version, feature,
         SUM(CASE WHEN cohort='recent' THEN 1 ELSE 0 END) AS recent_n,
         SUM(CASE WHEN cohort='reference' THEN 1 ELSE 0 END) AS reference_n,
         SUM(CASE WHEN cohort='recent' AND quality_state='missing' THEN 1 ELSE 0 END) AS recent_missing,
         SUM(CASE WHEN cohort='reference' AND quality_state='missing' THEN 1 ELSE 0 END) AS reference_missing,
         SUM(CASE WHEN cohort='recent' AND quality_state='invalid' THEN 1 ELSE 0 END) AS recent_invalid,
         SUM(CASE WHEN cohort='reference' AND quality_state='invalid' THEN 1 ELSE 0 END) AS reference_invalid,
         AVG(CASE WHEN cohort='recent' THEN valid_value END) AS recent_valid_mean,
         AVG(CASE WHEN cohort='reference' THEN valid_value END) AS reference_valid_mean,
         SUM(CASE WHEN cohort='recent' AND quality_state='valid' THEN 1 ELSE 0 END) AS recent_valid_n,
         SUM(CASE WHEN cohort='reference' AND quality_state='valid' THEN 1 ELSE 0 END) AS reference_valid_n
  FROM features GROUP BY model_version, feature
)
SELECT *,
       try_divide(recent_missing, recent_n) AS recent_missing_rate,
       try_divide(reference_missing, reference_n) AS reference_missing_rate,
       try_divide(recent_invalid, recent_n) AS recent_invalid_rate,
       try_divide(reference_invalid, reference_n) AS reference_invalid_rate,
       CASE WHEN model_version='unknown legacy' THEN 'UNKNOWN_MODEL_VERSION'
            WHEN recent_valid_n<50 OR reference_valid_n<50 THEN 'INSUFFICIENT_VALID_SUPPORT'
            ELSE 'REVIEW_WITHIN_VERSION' END AS support_status
FROM stats
ORDER BY model_version,feature;

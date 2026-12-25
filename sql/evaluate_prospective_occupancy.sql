-- Match each issued alternative with persistence on the same department and target.
-- The first UTC observation is the actual. Missing target days yield no scores.
WITH capacities(department, expected_capacity) AS (
  VALUES ('Emergency',80),('Observation',60),('Medical',60),('Surgical',60),('ICU',40),('Telemetry',40)
), bounds AS (
  SELECT try_cast(:holdout_start AS DATE) AS start_day,
         try_cast(:holdout_end AS DATE) AS end_day,
         try_cast(:registered_on AS DATE) AS registration_day
), review_window AS (
  SELECT *, CASE
    WHEN start_day IS NULL OR end_day IS NULL OR registration_day IS NULL
      OR registration_day >= start_day OR datediff(end_day, start_day) NOT BETWEEN 1 AND 90
      THEN 'INVALID_WINDOW'
    WHEN end_day > CAST(convert_timezone(current_timezone(), 'UTC', current_timestamp()) AS DATE) THEN 'AWAITING_WINDOW_END'
    ELSE 'READY'
  END AS status
  FROM bounds
), counted AS (
  SELECT *, COUNT(*) OVER (
    PARTITION BY origin_day, department, method
  ) AS key_rows
  FROM workspace.careflow360_gold.department_occupancy_errors
  CROSS JOIN review_window
  -- Use the same key as the insert-only MERGE. A conflicting target,
  -- even outside the review window, must invalidate that issue.
  WHERE status = 'READY' AND date_add(origin_day, 1) >= start_day
    AND date_add(origin_day, 1) < end_day
    AND method IN ('persistence', 'trailing_three_days', 'same_weekday')
), eligible AS (
  SELECT counted.* FROM counted JOIN capacities USING (department) WHERE key_rows = 1
    AND actual_beds IS NOT NULL AND capacity = expected_capacity
    AND actual_beds BETWEEN 0 AND capacity
    AND forecast_beds BETWEEN 0 AND capacity
    AND CASE WHEN method = 'trailing_three_days'
             THEN abs(3 * forecast_beds - round(3 * forecast_beds, 0)) <= 0.000001
             ELSE forecast_beds = round(forecast_beds, 0) END
    AND department IS NOT NULL AND length(trim(department)) > 0
    AND target_day = date_add(origin_day, 1)
    AND absolute_error >= 0
    AND abs(absolute_error - abs(forecast_beds - actual_beds)) <= 0.000001
    AND high_occupancy = (actual_beds >= 0.8 * capacity)
), matched AS (
  SELECT a.department, a.method, a.target_day, a.high_occupancy,
         a.absolute_error, p.absolute_error AS persistence_error,
         a.forecast_beds - a.actual_beds AS signed_error
  FROM eligible a
  JOIN eligible p
    ON p.origin_day = a.origin_day AND p.target_day = a.target_day
   AND p.department = a.department AND p.method = 'persistence'
   AND a.actual_beds = p.actual_beds AND a.capacity = p.capacity
   AND a.high_occupancy = p.high_occupancy
  WHERE a.method IN ('trailing_three_days', 'same_weekday')
), metrics AS (
SELECT department, method, high_occupancy, COUNT(*) AS paired_observations,
       ROUND(AVG(absolute_error),2) AS mae_beds,
       ROUND(AVG(persistence_error),2) AS persistence_mae_beds,
       ROUND(AVG(signed_error),2) AS signed_bias_beds, 'OBSERVED' AS report_status
FROM matched
GROUP BY department, method, high_occupancy
)
SELECT * FROM metrics
UNION ALL
SELECT NULL, NULL, NULL, 0, NULL, NULL, NULL,
       CASE WHEN status = 'READY' THEN 'NO_ELIGIBLE_MATCHES' ELSE status END
FROM review_window
WHERE NOT EXISTS (SELECT 1 FROM metrics)
ORDER BY department,method,high_occupancy

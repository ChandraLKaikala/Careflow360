-- Match each issued alternative with persistence on the same department and target.
-- The first UTC observation is the actual. Missing target days yield no scores.
WITH counted AS (
  SELECT *, COUNT(*) OVER (
    PARTITION BY origin_day, target_day, department, method
  ) AS key_rows
  FROM workspace.careflow360_gold.department_occupancy_errors
), eligible AS (
  SELECT * FROM counted WHERE key_rows = 1
    AND actual_beds IS NOT NULL AND capacity > 0
    AND actual_beds BETWEEN 0 AND capacity
    AND forecast_beds BETWEEN 0 AND capacity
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
)
SELECT department, method, high_occupancy, COUNT(*) AS paired_observations,
       ROUND(AVG(absolute_error),2) AS mae_beds,
       ROUND(AVG(persistence_error),2) AS persistence_mae_beds,
       ROUND(AVG(signed_error),2) AS signed_bias_beds
FROM matched
GROUP BY department, method, high_occupancy
ORDER BY department,method,high_occupancy

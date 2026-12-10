-- Match each issued alternative with persistence on the same department and target.
-- The first UTC observation is the actual. Missing target days yield no scores.
WITH matched AS (
  SELECT a.department, a.method, a.target_day, a.high_occupancy,
         a.absolute_error, p.absolute_error AS persistence_error,
         a.forecast_beds - a.actual_beds AS signed_error
  FROM workspace.careflow360_gold.department_occupancy_errors a
  JOIN workspace.careflow360_gold.department_occupancy_errors p
    ON p.origin_day = a.origin_day AND p.target_day = a.target_day
   AND p.department = a.department AND p.method = 'persistence'
)
SELECT department, method, high_occupancy, COUNT(*) AS paired_observations,
       ROUND(AVG(absolute_error),2) AS mae_beds,
       ROUND(AVG(persistence_error),2) AS persistence_mae_beds,
       ROUND(AVG(signed_error),2) AS signed_bias_beds
FROM matched
GROUP BY department, method, high_occupancy
ORDER BY department,method,high_occupancy

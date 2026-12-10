-- Bounded read-only backtest for the deployed persistence baseline.
-- Use the workspace SQL warehouse with the UTC session timezone.
-- For reproducibility, change the two parameters below, keeping an exclusive end.
WITH settings AS (
  SELECT DATE '2026-10-02' AS first_day, DATE '2026-12-10' AS end_day
), adt AS (
  SELECT a.* FROM workspace.careflow360.bronze_adt a CROSS JOIN settings s
  WHERE a.event_ts >= CAST(s.first_day AS TIMESTAMP) - INTERVAL 2 DAYS
    AND a.event_ts < CAST(s.end_day AS TIMESTAMP) + INTERVAL 2 HOURS
    AND a._ingest_ts IS NOT NULL
    AND a.event_ts <= a._ingest_ts + INTERVAL 5 MINUTES
    AND a.event_type IN ('A01_ADMIT', 'A02_TRANSFER', 'A03_DISCHARGE')
), observed_days AS (
  SELECT DISTINCT date_add(to_date(event_ts - INTERVAL 2 HOURS), 1) AS day
  FROM adt
  WHERE _ingest_ts < CAST(date_add(to_date(event_ts - INTERVAL 2 HOURS), 1) AS TIMESTAMP) + INTERVAL 2 HOURS
), origins AS (
  SELECT d.day AS origin_day, date_add(d.day, 1) AS target_day
  FROM observed_days d JOIN observed_days next ON next.day = date_add(d.day, 1)
  CROSS JOIN settings s WHERE d.day >= s.first_day AND next.day < s.end_day
), snapshot_days AS (
  SELECT origin_day AS day FROM origins UNION SELECT target_day AS day FROM origins
), snapshots AS (
  SELECT day, CAST(day AS TIMESTAMP) + INTERVAL 2 HOURS AS as_of FROM snapshot_days
), cohorts AS (
  SELECT s.day, s.as_of, t.patient_id, t.encounter_id
  FROM snapshots s JOIN workspace.careflow360_silver.triage t ON t.event_ts < s.as_of
    AND t._ingest_ts < s.as_of
  QUALIFY row_number() OVER (PARTITION BY s.day, t.patient_id
                             ORDER BY t.event_ts DESC, t.event_id DESC) = 1
), latest_location AS (
  SELECT c.day, a.department, a.bed_id, a.event_type
  FROM cohorts c JOIN adt a ON a.patient_id = c.patient_id AND a.encounter_id = c.encounter_id
    AND a._ingest_ts < c.as_of
    AND a.event_ts < c.as_of AND a.event_ts >= c.as_of - INTERVAL 48 HOURS
  QUALIFY row_number() OVER (PARTITION BY c.day, c.patient_id
    ORDER BY a.event_ts DESC, CASE a.event_type
        WHEN 'A03_DISCHARGE' THEN 3 WHEN 'A02_TRANSFER' THEN 2 ELSE 1 END DESC,
        a.event_id DESC) = 1
), departments(department) AS (
  VALUES ('Emergency'), ('Observation'), ('Medical'), ('Surgical'), ('ICU'), ('Telemetry')
), census AS (
  SELECT s.day, d.department, count(DISTINCT a.bed_id) AS occupied
  FROM snapshots s CROSS JOIN departments d LEFT JOIN latest_location a
    ON a.day = s.day AND a.department = d.department AND a.event_type <> 'A03_DISCHARGE'
  GROUP BY s.day, d.department
), rolling AS (
  SELECT *,
         avg(occupied) OVER (PARTITION BY department ORDER BY unix_date(day)
                              RANGE BETWEEN 2 PRECEDING AND CURRENT ROW) AS trailing_mean,
         count(*) OVER (PARTITION BY department ORDER BY unix_date(day)
                         RANGE BETWEEN 2 PRECEDING AND CURRENT ROW) AS trailing_days
  FROM census
), forecasts AS (
  SELECT o.origin_day, p.department, p.occupied AS current_beds, a.occupied AS actual,
         CASE WHEN p.trailing_days = 3 THEN p.trailing_mean END AS trailing_forecast,
         prior.occupied AS weekday_forecast
  FROM origins o JOIN rolling p ON p.day = o.origin_day
  JOIN census a ON a.day = o.target_day AND a.department = p.department
  LEFT JOIN census prior ON prior.day = date_sub(o.target_day, 7) AND prior.department = p.department
), errors AS (
  SELECT origin_day, department, actual, method, predicted FROM forecasts
  LATERAL VIEW stack(
    5, 'persistence_all', double(current_beds),
       'persistence_matched_trailing', CASE WHEN trailing_forecast IS NOT NULL THEN double(current_beds) END,
       'trailing_three_days', trailing_forecast,
       'persistence_matched_weekday', CASE WHEN weekday_forecast IS NOT NULL THEN double(current_beds) END,
       'same_weekday_last_week', double(weekday_forecast)
  ) AS method, predicted
  WHERE predicted IS NOT NULL
), metrics AS (
  SELECT method, coalesce(department, 'All departments') AS department,
         count(DISTINCT origin_day) AS evaluated_forecast_days,
         count(*) AS evaluated_department_days,
         round(avg(abs(predicted - actual)), 2) AS mae_beds,
         round(sqrt(avg(pow(predicted - actual, 2))), 2) AS rmse_beds,
         round(avg(predicted - actual), 2) AS signed_bias_beds
  FROM errors GROUP BY GROUPING SETS ((method, department), (method))
)
SELECT * FROM metrics
UNION ALL
SELECT 'no_eligible_origins', 'All departments', 0, 0,
       CAST(NULL AS DOUBLE), CAST(NULL AS DOUBLE), CAST(NULL AS DOUBLE)
WHERE NOT EXISTS (SELECT 1 FROM metrics)
ORDER BY method, department

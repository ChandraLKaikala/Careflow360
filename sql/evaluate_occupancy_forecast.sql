-- Bounded read-only backtest for the deployed persistence baseline.
-- Use the workspace SQL warehouse with the UTC session timezone.
-- For reproducibility, change the two parameters below, keeping an exclusive end.
WITH settings AS (
  SELECT DATE '2026-10-02' AS first_day, DATE '2026-12-10' AS end_day
), adt AS (
  SELECT a.* FROM workspace.careflow360_silver.adt a CROSS JOIN settings s
  WHERE a.event_ts >= CAST(s.first_day AS TIMESTAMP) - INTERVAL 2 DAYS
    AND a.event_ts < CAST(s.end_day AS TIMESTAMP) + INTERVAL 2 HOURS
), observed_days AS (
  SELECT DISTINCT date_add(to_date(event_ts - INTERVAL 2 HOURS), 1) AS day
  FROM adt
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
  QUALIFY row_number() OVER (PARTITION BY s.day, t.patient_id
                             ORDER BY t.event_ts DESC, t.event_id DESC) = 1
), latest_location AS (
  SELECT c.day, a.department, a.bed_id, a.event_type
  FROM cohorts c JOIN adt a ON a.patient_id = c.patient_id AND a.encounter_id = c.encounter_id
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
), errors AS (
  SELECT o.origin_day, p.department, p.occupied AS predicted, a.occupied AS actual
  FROM origins o JOIN census p ON p.day = o.origin_day
  JOIN census a ON a.day = o.target_day AND a.department = p.department
)
SELECT coalesce(department, 'All departments') AS department,
       count(DISTINCT origin_day) AS evaluated_forecast_days,
       count(*) AS evaluated_department_days,
       round(avg(abs(predicted - actual)), 2) AS mae_beds,
       round(sqrt(avg(pow(predicted - actual, 2))), 2) AS rmse_beds,
       round(avg(predicted - actual), 2) AS signed_bias_beds
FROM errors GROUP BY GROUPING SETS ((department), ())
ORDER BY department

-- Read-only persistence estimates and exact-date verification on published census snapshots.
-- Run on an existing SQL warehouse with the session timezone set to UTC.
WITH capacities(department, expected_capacity) AS (
  VALUES ('Emergency',80),('Observation',60),('Medical',60),('Surgical',60),('ICU',40),('Telemetry',40)
), unique_snapshots AS (
  SELECT snapshot_day, department, max(observed_at) AS observed_at,
         max(occupied_beds) AS occupied_beds, max(capacity) AS capacity
  FROM workspace.careflow360_gold.department_daily_occupancy
  WHERE snapshot_day BETWEEN date_sub(current_date(), 89) AND current_date()
    AND department IN ('Emergency','Observation','Medical','Surgical','ICU','Telemetry')
  GROUP BY snapshot_day, department
  HAVING count(*) = 1
), valid_snapshots AS (
  SELECT snapshot_day, department, observed_at, occupied_beds, capacity
  FROM unique_snapshots JOIN capacities USING (department)
  WHERE to_date(observed_at) = snapshot_day AND observed_at <= current_timestamp()
    AND capacity = expected_capacity AND occupied_beds BETWEEN 0 AND capacity
), horizons(horizon_days) AS (
  VALUES (1), (3), (7)
), estimates AS (
  SELECT origin.snapshot_day AS origin_day, origin.observed_at AS origin_observed_at,
         date_add(origin.snapshot_day, h.horizon_days) AS target_day, h.horizon_days,
         origin.department, origin.occupied_beds AS forecast_beds
  FROM valid_snapshots origin CROSS JOIN horizons h
)
SELECT e.origin_day, e.origin_observed_at, e.target_day, e.horizon_days, e.department,
       e.forecast_beds, a.occupied_beds AS actual_beds,
       e.forecast_beds - a.occupied_beds AS signed_error_beds,
       abs(e.forecast_beds - a.occupied_beds) AS absolute_error_beds,
       CASE WHEN a.snapshot_day IS NOT NULL THEN 'OBSERVED'
            WHEN e.target_day >= current_date() THEN 'AWAITING_TARGET'
            ELSE 'UNAVAILABLE_TARGET' END AS target_status
FROM estimates e LEFT JOIN valid_snapshots a
  ON a.department = e.department AND a.snapshot_day = e.target_day
ORDER BY e.origin_day DESC, e.department, e.horizon_days;

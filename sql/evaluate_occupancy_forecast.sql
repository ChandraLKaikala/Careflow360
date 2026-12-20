-- Read-only retrospective census backtest. Set the SQL session timezone to UTC.
-- For the original date slice use first_day=2026-10-02 and end_day=2026-12-10 (exclusive).
WITH settings AS (
  SELECT try_cast(:first_day AS DATE) AS first_day, try_cast(:end_day AS DATE) AS end_day
), capacities(department, beds) AS (
  VALUES ('Emergency',80),('Observation',60),('Medical',60),('Surgical',60),('ICU',40),('Telemetry',40)
), captured AS (
  SELECT s.snapshot_day, s.observed_at, s.department, s.occupied_beds, s.capacity, c.beds
  FROM workspace.careflow360_gold.department_daily_occupancy s
  CROSS JOIN settings w LEFT JOIN capacities c ON c.department=s.department
  WHERE datediff(w.end_day, w.first_day) BETWEEN 1 AND 90
    AND s.snapshot_day BETWEEN date_sub(w.first_day,7) AND date_sub(w.end_day,1)
), complete_days AS (
  SELECT snapshot_day, max(observed_at) AS as_of FROM captured GROUP BY snapshot_day
  HAVING count(*)=6 AND count(DISTINCT department)=6 AND count(DISTINCT observed_at)=1
     AND count_if(observed_at IS NOT NULL AND date(observed_at)=snapshot_day AND observed_at<=current_timestamp()
                  AND capacity=beds AND occupied_beds BETWEEN 0 AND beds)=6
), triage_ranked AS (
  SELECT s.snapshot_day, s.as_of, t.patient_id, t.encounter_id,
         row_number() OVER (PARTITION BY s.snapshot_day,t.patient_id ORDER BY t.event_ts DESC,t.event_id DESC) AS rn
  FROM complete_days s JOIN workspace.careflow360_silver.triage t
    ON t.event_ts < s.as_of AND t._ingest_ts < s.as_of
   AND t.event_ts <= t._ingest_ts + INTERVAL 5 MINUTES
   -- Match Gold's operational event keys before ranking either stream.
   AND length(trim(t.event_id)) > 0 AND length(trim(t.patient_id)) > 0 AND length(trim(t.encounter_id)) > 0
), adt AS (
  SELECT a.* FROM workspace.careflow360.bronze_adt a CROSS JOIN settings w
  WHERE a.event_ts >= cast(date_sub(w.first_day,9) AS TIMESTAMP) AND a.event_ts < cast(w.end_day AS TIMESTAMP)
    AND a.event_type IN ('A01_ADMIT','A02_TRANSFER','A03_DISCHARGE')
    AND a.event_ts <= a._ingest_ts + INTERVAL 5 MINUTES
    AND length(trim(a.event_id)) > 0 AND length(trim(a.patient_id)) > 0 AND length(trim(a.encounter_id)) > 0
), identified AS (
  SELECT a.*, row_number() OVER (PARTITION BY event_id ORDER BY _ingest_ts,_source_file,event_ts,
    patient_id,encounter_id,event_type,department,bed_id) AS identity_rank FROM adt a
), locations AS (
  SELECT s.snapshot_day, s.patient_id, a.department, a.bed_id, a.event_type,
    row_number() OVER (PARTITION BY s.snapshot_day,s.patient_id ORDER BY a.event_ts DESC,
      CASE a.event_type WHEN 'A03_DISCHARGE' THEN 3 WHEN 'A02_TRANSFER' THEN 2 ELSE 1 END DESC,a.event_id DESC) AS rn
  FROM triage_ranked s JOIN identified a
    ON a.patient_id=s.patient_id AND a.encounter_id=s.encounter_id AND a.identity_rank=1
   AND a._ingest_ts < s.as_of AND a.event_ts < s.as_of AND a.event_ts >= s.as_of - INTERVAL 48 HOURS
  WHERE s.rn=1
), assigned AS (
  SELECT snapshot_day, department, bed_id, count(*) AS assignments
  FROM locations WHERE rn=1 AND event_type<>'A03_DISCHARGE' AND bed_id IS NOT NULL
  GROUP BY snapshot_day,department,bed_id
), occupied AS (
  SELECT snapshot_day,department,count(*) AS beds FROM assigned GROUP BY snapshot_day,department
), bad_days AS (
  SELECT snapshot_day FROM assigned GROUP BY snapshot_day,bed_id HAVING sum(assignments)>1
  UNION
  SELECT a.snapshot_day FROM assigned a LEFT JOIN capacities c ON a.department=c.department
  WHERE c.department IS NULL
  UNION
  SELECT c.snapshot_day FROM captured c LEFT JOIN occupied o
    ON o.snapshot_day=c.snapshot_day AND o.department=c.department
  WHERE c.occupied_beds <> coalesce(o.beds,0)
), census AS (
  SELECT c.snapshot_day, c.department, c.occupied_beds
  FROM captured c JOIN complete_days d USING(snapshot_day)
  WHERE NOT EXISTS (SELECT 1 FROM bad_days b WHERE b.snapshot_day=c.snapshot_day)
), rolling AS (
  SELECT *, avg(occupied_beds) OVER trailing_days AS trailing,
            count(*) OVER trailing_days AS trailing_n,
            max(occupied_beds) OVER same_weekday AS weekday,
            max(occupied_beds) OVER next_day AS actual
  FROM census WINDOW
    trailing_days AS (PARTITION BY department ORDER BY unix_date(snapshot_day) RANGE BETWEEN 2 PRECEDING AND CURRENT ROW),
    same_weekday AS (PARTITION BY department ORDER BY unix_date(snapshot_day) RANGE BETWEEN 6 PRECEDING AND 6 PRECEDING),
    next_day AS (PARTITION BY department ORDER BY unix_date(snapshot_day) RANGE BETWEEN 1 FOLLOWING AND 1 FOLLOWING)
), matched AS (
  SELECT snapshot_day AS origin_day, department, occupied_beds AS persistence, trailing, weekday, actual
  FROM rolling CROSS JOIN settings w
  WHERE trailing_n=3 AND weekday IS NOT NULL AND actual IS NOT NULL
    AND snapshot_day >= w.first_day AND date_add(snapshot_day,1) < w.end_day
), errors AS (
  SELECT origin_day, department, actual, method, predicted FROM matched
  LATERAL VIEW stack(3, 'persistence',double(persistence),'trailing_three_days',double(trailing),
                        'same_weekday_last_week',double(weekday)) AS method,predicted
), metrics AS (
  SELECT method, coalesce(department,'All departments') AS department,
         count(DISTINCT origin_day) AS evaluated_forecast_days,count(*) AS evaluated_department_days,
         round(avg(abs(predicted-actual)),2) AS mae_beds,round(sqrt(avg(pow(predicted-actual,2))),2) AS rmse_beds,
         round(avg(predicted-actual),2) AS signed_bias_beds
  FROM errors GROUP BY GROUPING SETS ((method,department),(method))
)
SELECT * FROM metrics
UNION ALL
SELECT CASE WHEN first_day IS NULL OR end_day IS NULL OR datediff(end_day,first_day) NOT BETWEEN 1 AND 90
            THEN 'invalid_window' ELSE 'no_eligible_origins' END, 'All departments', 0, 0,
       CAST(NULL AS DOUBLE), CAST(NULL AS DOUBLE), CAST(NULL AS DOUBLE)
FROM settings WHERE NOT EXISTS (SELECT 1 FROM metrics)
ORDER BY method, department

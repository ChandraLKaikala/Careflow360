-- Read-only synthetic operational benchmarks for encounters admitted in the
-- preceding 14 days. The journey display can truncate the original admission.
WITH recent_encounters AS (
  SELECT patient_id, encounter_id, min(admitted_at) AS admitted_at,
         max(discharged_at) AS discharged_at,
         CASE WHEN max(discharged_at) BETWEEN min(admitted_at) AND current_timestamp()
               -- The published division rounds hours; allow less than 0.01 seconds.
               AND abs(max(completed_stay_hours) * 60.0 - timestampdiff(MINUTE, min(admitted_at), max(discharged_at))) <= 0.0001
              THEN max(completed_stay_hours) END AS completed_stay_hours
  FROM workspace.careflow360_gold.encounter_journeys
  WHERE admitted_at BETWEEN current_timestamp() - INTERVAL 14 DAYS AND current_timestamp()
    AND length(trim(patient_id)) > 0 AND patient_id = trim(patient_id)
    AND length(trim(encounter_id)) > 0 AND encounter_id = trim(encounter_id)
  GROUP BY patient_id, encounter_id
  HAVING count(*) = 1
), admission_departments AS (
  SELECT j.patient_id, j.encounter_id,
         CASE WHEN count(a.event_ts) = 1 AND min(a.department) = trim(min(a.department))
                   AND length(min(a.department)) > 0 THEN min(a.department) END AS admission_department
  FROM recent_encounters j
  LEFT JOIN workspace.careflow360_silver.adt a
    ON a.patient_id = j.patient_id AND a.encounter_id = j.encounter_id
   AND a.event_type = 'A01_ADMIT' AND a.event_ts = j.admitted_at
  GROUP BY j.patient_id, j.encounter_id
), outcomes AS (
  SELECT j.patient_id, j.encounter_id, j.admitted_at, j.discharged_at, j.completed_stay_hours,
         a.admission_department, min(t.event_ts) AS first_triage_at
  FROM recent_encounters j
  JOIN admission_departments a
    ON a.patient_id = j.patient_id AND a.encounter_id = j.encounter_id
  LEFT JOIN workspace.careflow360_silver.triage t
    ON t.patient_id = j.patient_id AND t.encounter_id = j.encounter_id
   AND t.event_ts BETWEEN j.admitted_at AND coalesce(j.discharged_at, current_timestamp())
   AND t.event_ts <= current_timestamp()
  GROUP BY j.patient_id, j.encounter_id, j.admitted_at, j.discharged_at, j.completed_stay_hours,
           a.admission_department
)
SELECT admission_department,
       count(*) AS admissions,
       count(completed_stay_hours) AS completed_encounters,
       approx_percentile(completed_stay_hours, 0.5) AS median_completed_stay_hours,
       approx_percentile(completed_stay_hours, 0.9) AS p90_completed_stay_hours,
       count(first_triage_at) AS measured_admit_to_triage,
       approx_percentile(timestampdiff(MINUTE, admitted_at, first_triage_at), 0.5) AS median_admit_to_triage_minutes,
       SUM(CASE WHEN discharged_at IS NULL THEN 1 ELSE 0 END) AS open_encounters,
       SUM(CASE WHEN discharged_at IS NOT NULL AND completed_stay_hours IS NULL THEN 1 ELSE 0 END) AS invalid_discharge_encounters
FROM outcomes GROUP BY admission_department ORDER BY admission_department;

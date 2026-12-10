-- Read-only synthetic operational benchmarks for encounters admitted in the
-- preceding 14 days. The journey display can truncate the original admission.
WITH recent_encounters AS (
  SELECT patient_id, encounter_id, admitted_at, discharged_at, completed_stay_hours
  FROM workspace.careflow360_gold.encounter_journeys
  WHERE admitted_at BETWEEN current_timestamp() - INTERVAL 14 DAYS AND current_timestamp()
), admission_departments AS (
  SELECT j.patient_id, j.encounter_id,
         CASE WHEN count(DISTINCT a.department) = 1 THEN min(a.department) END AS admission_department
  FROM recent_encounters j
  LEFT JOIN workspace.careflow360_silver.adt a
    ON a.patient_id = j.patient_id AND a.encounter_id = j.encounter_id
   AND a.event_type = 'A01_ADMIT' AND a.event_ts = j.admitted_at
  GROUP BY j.patient_id, j.encounter_id
), outcomes AS (
  SELECT j.patient_id, j.encounter_id, j.admitted_at, j.completed_stay_hours,
         a.admission_department, min(t.event_ts) AS first_triage_at
  FROM recent_encounters j
  JOIN admission_departments a
    ON a.patient_id = j.patient_id AND a.encounter_id = j.encounter_id
  LEFT JOIN workspace.careflow360_silver.triage t
    ON t.patient_id = j.patient_id AND t.encounter_id = j.encounter_id
   AND t.event_ts BETWEEN j.admitted_at AND coalesce(j.discharged_at, current_timestamp())
   AND t.event_ts <= current_timestamp()
  GROUP BY j.patient_id, j.encounter_id, j.admitted_at, j.completed_stay_hours,
           a.admission_department
)
SELECT admission_department,
       count(*) AS admissions,
       count(completed_stay_hours) AS completed_encounters,
       approx_percentile(completed_stay_hours, 0.5) AS median_completed_stay_hours,
       approx_percentile(completed_stay_hours, 0.9) AS p90_completed_stay_hours,
       count(first_triage_at) AS measured_admit_to_triage,
       approx_percentile(timestampdiff(MINUTE, admitted_at, first_triage_at), 0.5) AS median_admit_to_triage_minutes
FROM outcomes GROUP BY admission_department ORDER BY admission_department;

-- Read-only synthetic operational benchmarks for the preceding 14 days.
WITH outcomes AS (
  SELECT j.patient_id, j.encounter_id, j.admitted_at, j.discharged_at,
         j.completed_stay_hours, element_at(j.journey, 1).department AS admission_department,
         min(t.event_ts) AS first_triage_at
  FROM workspace.careflow360_gold.encounter_journeys j
  LEFT JOIN workspace.careflow360_silver.triage t
    ON t.patient_id = j.patient_id AND t.encounter_id = j.encounter_id
   AND t.event_ts >= j.admitted_at
  WHERE j.admitted_at >= current_timestamp() - INTERVAL 14 DAYS
  GROUP BY ALL
)
SELECT admission_department,
       count(*) AS admissions,
       count_if(discharged_at IS NOT NULL) AS completed_encounters,
       approx_percentile(completed_stay_hours, 0.5) AS median_completed_stay_hours,
       approx_percentile(completed_stay_hours, 0.9) AS p90_completed_stay_hours,
       count_if(first_triage_at IS NOT NULL) AS measured_admit_to_triage,
       approx_percentile(timestampdiff(MINUTE, admitted_at, first_triage_at), 0.5) AS median_admit_to_triage_minutes
FROM outcomes GROUP BY admission_department ORDER BY admission_department;

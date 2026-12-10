-- Read-only synthetic ingestion diagnostics. Run each statement independently.

-- Quarantined under the future-timestamp contract and late arrivals retained in Bronze.
WITH events AS (
  SELECT 'adt' AS stream, event_id, event_ts, _ingest_ts FROM workspace.careflow360.bronze_adt
  UNION ALL SELECT 'triage', event_id, event_ts, _ingest_ts FROM workspace.careflow360.bronze_triage
  UNION ALL SELECT 'vitals', event_id, event_ts, _ingest_ts FROM workspace.careflow360.bronze_vitals
  UNION ALL SELECT 'chief_complaints', event_id, event_ts, _ingest_ts FROM workspace.careflow360.bronze_chief_complaints
)
SELECT stream, count(*) AS bronze_rows,
       count_if(event_ts > _ingest_ts + INTERVAL 5 MINUTES) AS quarantined_future_timestamps,
       count_if(event_ts < _ingest_ts - INTERVAL 1 DAY) AS arrivals_over_24_hours_late,
       count_if(event_id IS NULL) AS missing_event_ids_in_window,
       count(event_id) - count(DISTINCT event_id) AS repeated_event_ids_in_window,
       count_if(event_ts IS NULL) AS missing_event_timestamps_in_window
FROM events
WHERE _ingest_ts >= current_timestamp() - INTERVAL 14 DAYS
GROUP BY stream ORDER BY stream;

-- Raw parser/identity and Silver expectation rejection telemetry, when Lakeflow emits it.
SELECT timestamp, origin.update_id, origin.flow_name,
       get_json_object(details, '$.flow_progress.data_quality.dropped_records') AS dropped_records,
       get_json_object(details, '$.flow_progress.data_quality.expectations') AS expectations,
       get_json_object(details, '$.flow_progress.metrics.num_unprocessed_files') AS reported_unprocessed_files
FROM event_log(TABLE(workspace.careflow360.bronze_adt))
WHERE event_type = 'flow_progress'
  AND timestamp >= current_timestamp() - INTERVAL 14 DAYS
  AND (get_json_object(details, '$.flow_progress.data_quality') IS NOT NULL
       OR get_json_object(details, '$.flow_progress.metrics.num_unprocessed_files') IS NOT NULL)
ORDER BY timestamp DESC LIMIT 120;

-- Triage quarantine contents summarized by reason. Future invalid rows from the
-- other domains remain quarantined in Bronze, outside the Silver watermarks.
SELECT rejection_reason, count(*) AS records
FROM workspace.careflow360.silver_triage_quarantine
GROUP BY rejection_reason ORDER BY rejection_reason;

-- Bounded 14-day diagnostic: identical duplicate IDs versus differing payloads.
-- Ingestion metadata is intentionally excluded. This is not an all-time key guarantee.
SELECT 'adt' AS stream, COUNT(*) AS repeated_ids,
       COALESCE(COUNT_IF(payload_variants > 1), 0) AS conflicting_ids,
       COALESCE(SUM(occurrences - 1), 0) AS extra_rows
FROM (
  SELECT event_id, COUNT(*) AS occurrences,
         COUNT(DISTINCT STRUCT(event_id, patient_id, encounter_id, event_ts, event_type, department, bed_id, operation, source)) AS payload_variants
  FROM workspace.careflow360.bronze_adt
  WHERE _ingest_ts >= current_timestamp() - INTERVAL 14 DAYS
    AND event_id IS NOT NULL
  GROUP BY event_id HAVING COUNT(*) > 1
)
UNION ALL
SELECT 'triage' AS stream, COUNT(*) AS repeated_ids,
       COALESCE(COUNT_IF(payload_variants > 1), 0) AS conflicting_ids,
       COALESCE(SUM(occurrences - 1), 0) AS extra_rows
FROM (
  SELECT event_id, COUNT(*) AS occurrences,
         COUNT(DISTINCT STRUCT(event_id, patient_id, encounter_id, event_ts, arrival_mode, arrival_hour, arrival_day, age, sex, systolic_bp, diastolic_bp, heart_rate, respiratory_rate, temperature_c, spo2, gcs_total, pain_score, num_prior_visits, triage_acuity, source)) AS payload_variants
  FROM workspace.careflow360.bronze_triage
  WHERE _ingest_ts >= current_timestamp() - INTERVAL 14 DAYS
    AND event_id IS NOT NULL
  GROUP BY event_id HAVING COUNT(*) > 1
)
UNION ALL
SELECT 'vitals' AS stream, COUNT(*) AS repeated_ids,
       COALESCE(COUNT_IF(payload_variants > 1), 0) AS conflicting_ids,
       COALESCE(SUM(occurrences - 1), 0) AS extra_rows
FROM (
  SELECT event_id, COUNT(*) AS occurrences,
         COUNT(DISTINCT STRUCT(event_id, patient_id, encounter_id, event_ts, heart_rate, spo2, systolic_bp, diastolic_bp, temperature_c, respiratory_rate, fall_detected, source)) AS payload_variants
  FROM workspace.careflow360.bronze_vitals
  WHERE _ingest_ts >= current_timestamp() - INTERVAL 14 DAYS
    AND event_id IS NOT NULL
  GROUP BY event_id HAVING COUNT(*) > 1
)
UNION ALL
SELECT 'chief_complaints' AS stream, COUNT(*) AS repeated_ids,
       COALESCE(COUNT_IF(payload_variants > 1), 0) AS conflicting_ids,
       COALESCE(SUM(occurrences - 1), 0) AS extra_rows
FROM (
  SELECT event_id, COUNT(*) AS occurrences,
         COUNT(DISTINCT STRUCT(event_id, patient_id, encounter_id, event_ts, chief_complaint_raw, source)) AS payload_variants
  FROM workspace.careflow360.bronze_chief_complaints
  WHERE _ingest_ts >= current_timestamp() - INTERVAL 14 DAYS
    AND event_id IS NOT NULL
  GROUP BY event_id HAVING COUNT(*) > 1
)
ORDER BY stream;

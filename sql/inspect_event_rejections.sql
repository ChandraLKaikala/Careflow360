-- Read-only, aggregate Silver rejection traceability for retained Bronze rows.
-- A row can have several reasons; reason_count is not a distinct-row count.
-- Pre-Bronze expectation drops remain in Lakeflow metrics, not in this view.
SELECT event_stream, reason AS rejection_reason,
       count(*) AS reason_count,
       count(DISTINCT event_id) AS identified_events,
       min(_ingest_ts) AS first_observed_ingest_ts,
       max(_ingest_ts) AS last_observed_ingest_ts
FROM workspace.careflow360_silver.event_rejections
LATERAL VIEW explode(rejection_reasons) reasons AS reason
WHERE coalesce(_ingest_ts, event_ts) >= current_timestamp() - INTERVAL 14 DAYS
   OR (_ingest_ts IS NULL AND event_ts IS NULL)
GROUP BY event_stream, reason
ORDER BY event_stream, reason;

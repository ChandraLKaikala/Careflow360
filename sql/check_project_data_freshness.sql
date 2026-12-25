-- Read-only operational evidence for the existing Free Edition workspace.
-- Each source produces one row. Missing or ambiguous evidence is not fresh.
WITH careflow_scoring AS (
  SELECT max(scored_at) AS observed_at
  FROM workspace.careflow360_gold.triage_predictions
  WHERE scored_at >= current_timestamp() - INTERVAL 14 DAYS
), retail_curation AS (
  SELECT CASE WHEN count(*) = 1 AND count_if(status = 'PUBLISHED') = 1
              AND max(published_version) = max(candidate_version)
              AND max(length(trim(published_version))) > 0
              AND max(published_version) = max(trim(published_version))
              AND max(length(trim(publication_id))) > 0
              AND max(publication_id) = max(trim(publication_id))
              THEN max(published_at) END AS observed_at,
         count(*) AS marker_count
  FROM workspace.retail_monitoring.curation_publication
  WHERE dataset_group = 'retail_silver_gold'
), summaries AS (
  SELECT 'CareFlow360' AS project, 'Intake scoring' AS evidence, observed_at,
         CASE WHEN observed_at IS NULL THEN 'NO_RECENT_EVIDENCE'
              WHEN observed_at > current_timestamp() THEN 'INVALID_TIMESTAMP'
              WHEN observed_at < current_timestamp() - INTERVAL 36 HOURS THEN 'STALE'
              ELSE 'RECENT' END AS freshness
  FROM careflow_scoring
  UNION ALL
  SELECT 'Retail AI', 'Committed Silver and Gold', observed_at,
         CASE WHEN marker_count <> 1 OR observed_at IS NULL THEN 'PUBLICATION_UNCONFIRMED'
              WHEN observed_at > current_timestamp() THEN 'INVALID_TIMESTAMP'
              WHEN observed_at < current_timestamp() - INTERVAL 36 HOURS THEN 'STALE'
              ELSE 'RECENT' END
  FROM retail_curation
)
SELECT project, evidence, observed_at, freshness FROM summaries ORDER BY project

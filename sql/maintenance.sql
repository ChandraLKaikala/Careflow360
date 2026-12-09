-- CareFlow360 — Delta maintenance (manual use, or run src/notebooks/10_maintenance.py
-- as the job's maintenance task instead)
-- OPTIMIZE then VACUUM RETAIN 168 HOURS on every owned Delta-backed table.
-- RETAIN 168 HOURS is 7 days, expressed in hours: Databricks VACUUM only accepts
-- a HOURS interval and rejects a DAYS interval with a parse syntax error, so
-- never write a DAYS interval here. Housekeeping only: no rows, schemas, or
-- quality results change. Run after a successful daily job run.
--
-- Tables covered (12): the 9 streaming tables in the SDP pipeline working
-- schema (careflow360) — 4 bronze, 4 silver, 1 SCD2 location history — plus
-- the 3 physical Delta tables in the gold presentation schema
-- (careflow360_gold) written by notebooks 03/04/05.
-- Tables NOT covered, by design:
--   * Materialized views (silver_triage_quarantine and the 5 gold_* views in
--     the pipeline schema): recomputed by the pipeline refresh; they are
--     pipeline-managed, not maintenance targets here.
--   * Presentation views (careflow360_bronze/silver/gold *_views): views have
--     no files to compact or vacuum.
-- Databricks predictive optimization also manages OPTIMIZE/VACUUM for Unity
-- Catalog pipeline tables automatically; this explicit pass is the auditable,
-- idempotent housekeeping step that runs even where predictive optimization
-- has not (yet) run, and it logs a per-table row count. The daily pipeline
-- refresh runs inside the 168-hour retention window, so a streaming read
-- never falls behind the vacuumed files.

OPTIMIZE workspace.careflow360.bronze_triage;
VACUUM workspace.careflow360.bronze_triage RETAIN 168 HOURS;
OPTIMIZE workspace.careflow360.bronze_vitals;
VACUUM workspace.careflow360.bronze_vitals RETAIN 168 HOURS;
OPTIMIZE workspace.careflow360.bronze_adt;
VACUUM workspace.careflow360.bronze_adt RETAIN 168 HOURS;
OPTIMIZE workspace.careflow360.bronze_chief_complaints;
VACUUM workspace.careflow360.bronze_chief_complaints RETAIN 168 HOURS;

OPTIMIZE workspace.careflow360.silver_triage;
VACUUM workspace.careflow360.silver_triage RETAIN 168 HOURS;
OPTIMIZE workspace.careflow360.silver_vitals;
VACUUM workspace.careflow360.silver_vitals RETAIN 168 HOURS;
OPTIMIZE workspace.careflow360.silver_adt;
VACUUM workspace.careflow360.silver_adt RETAIN 168 HOURS;
OPTIMIZE workspace.careflow360.silver_chief_complaints;
VACUUM workspace.careflow360.silver_chief_complaints RETAIN 168 HOURS;
OPTIMIZE workspace.careflow360.silver_patient_location_history;
VACUUM workspace.careflow360.silver_patient_location_history RETAIN 168 HOURS;

OPTIMIZE workspace.careflow360_gold.triage_predictions;
VACUUM workspace.careflow360_gold.triage_predictions RETAIN 168 HOURS;
OPTIMIZE workspace.careflow360_gold.policy_chunks;
VACUUM workspace.careflow360_gold.policy_chunks RETAIN 168 HOURS;
OPTIMIZE workspace.careflow360_gold.chief_complaint_categories;
VACUUM workspace.careflow360_gold.chief_complaint_categories RETAIN 168 HOURS;

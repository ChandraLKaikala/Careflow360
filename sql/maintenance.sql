-- CareFlow360 read-only Delta file inspection.
-- Materialized views and Presentation views are outside this table list.
-- For OPTIMIZE and VACUUM, use notebook 10_maintenance.py after validation.
-- It checks Lakeflow update continuity and weekly eligibility before vacuuming.

DESCRIBE DETAIL workspace.careflow360.bronze_triage;
DESCRIBE DETAIL workspace.careflow360.bronze_vitals;
DESCRIBE DETAIL workspace.careflow360.bronze_adt;
DESCRIBE DETAIL workspace.careflow360.bronze_chief_complaints;
DESCRIBE DETAIL workspace.careflow360.silver_triage;
DESCRIBE DETAIL workspace.careflow360.silver_vitals;
DESCRIBE DETAIL workspace.careflow360.silver_adt;
DESCRIBE DETAIL workspace.careflow360.silver_chief_complaints;
DESCRIBE DETAIL workspace.careflow360.silver_patient_location_history;
DESCRIBE DETAIL workspace.careflow360_gold.triage_predictions;
DESCRIBE DETAIL workspace.careflow360_gold.triage_vital_prediction_history;
DESCRIBE DETAIL workspace.careflow360_gold.policy_chunks;
DESCRIBE DETAIL workspace.careflow360_gold.chief_complaint_categories;

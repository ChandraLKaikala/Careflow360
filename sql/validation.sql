-- Databricks notebook source
-- QUICKSTART ONLY — not used by the DAB job. The table names below refer
-- to the single-schema unified quickstart layout (schema careflow360_dev,
-- tables named bronze_*/silver_*/gold_* in that one schema; see
-- sql/00_setup.sql and QUICKSTART.md). The DAB job instead uses the split
-- layout (careflow360_bronze / careflow360_silver / careflow360_gold) and
-- validates with notebook 06_validate, not with this file. Do not run this
-- against a DAB-deployed workspace expecting the split layout.
-- Replace <CATALOG> before running.
USE CATALOG `<CATALOG>`;
USE SCHEMA careflow360_dev;

SHOW TABLES;

SELECT 'bronze_triage' AS asset, COUNT(*) AS rows FROM bronze_triage
UNION ALL SELECT 'bronze_vitals', COUNT(*) FROM bronze_vitals
UNION ALL SELECT 'bronze_adt', COUNT(*) FROM bronze_adt
UNION ALL SELECT 'silver_triage', COUNT(*) FROM silver_triage
UNION ALL SELECT 'silver_vitals', COUNT(*) FROM silver_vitals
UNION ALL SELECT 'gold_patient_360', COUNT(*) FROM gold_patient_360
UNION ALL SELECT 'gold_live_alerts', COUNT(*) FROM gold_live_alerts;

SELECT * FROM gold_hospital_command_center;

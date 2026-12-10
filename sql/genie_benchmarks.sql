-- Databricks notebook source
-- Queries you can use to benchmark Genie responses after configuring the agent.
-- Replace <CATALOG>.

USE CATALOG `<CATALOG>`;
USE SCHEMA careflow360_gold;

-- Q: How many patients are currently in the emergency department?
SELECT COUNT(*) AS ed_patients
FROM patient_360
WHERE is_currently_admitted AND current_department = 'Emergency';

-- Q: Which department currently has the most admitted patients?
SELECT current_department, COUNT(*) AS patients
FROM patient_360
WHERE is_currently_admitted
GROUP BY current_department
ORDER BY patients DESC;

-- Q: Show the latest operational alerts.
SELECT patient_id, event_ts, heart_rate, spo2, systolic_bp, temperature_c
FROM live_alerts
ORDER BY event_ts DESC
LIMIT 50;

-- Q: How many admission, transfer and discharge events happened by hour?
SELECT event_hour, event_type, SUM(event_count) AS events
FROM department_hourly
GROUP BY event_hour, event_type
ORDER BY event_hour, event_type;

-- Policy citation source fixture
SELECT DISTINCT document_id, title, source
FROM policy_chunks
WHERE document_id = 'POL-001';

-- Policy unavailable source fixture
SELECT DISTINCT document_id, title, source
FROM policy_chunks
WHERE document_id = 'POL-007';

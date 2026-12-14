# Cohort validation and manual upgrade safeguards

The legacy upgrader requires `model_code_revision` as the SHA-256 of the exact Git model notebook blob and compares the exported source bytes. Its model task carries pipeline schema, replay ID, job run ID and Databricks-managed start milliseconds; validation receives the model backlog task value. Use the bound bundle runbook for the current `ci` deployment.

Scheduled validation checks manifest path identity, patient bounds, byte budget, duplicate keys and exact format representation (legacy missing version still defaults to 1). It rejects invalid cohort and reconciliation counts. ADT checks bind the patient prefix and reject unexpected event types and missing encounter/time evidence.

Manual job upgrade requires canonical reviewed notebook roots, bounded strict notebook exports and unique executable paths. Pipeline library paths must be safe, unique and match the exact reviewed source set (or the reviewed root glob). Before updating, it rereads the job settings and checks active runs again. This does not provide an atomic lock. No live job update or deployment was initiated. Offline tests do not establish actual Databricks notebook export or Lakeflow acceptance.

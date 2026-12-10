# Cohort validation and manual upgrade safeguards

Scheduled validation checks manifest path identity, patient bounds, byte budget, duplicate keys and exact format representation (legacy missing version still defaults to 1). It rejects invalid cohort and reconciliation counts. ADT checks bind the patient prefix and reject unexpected event types and missing encounter/time evidence.

Manual job upgrade requires canonical reviewed notebook roots, bounded strict notebook exports and unique executable paths. Pipeline library paths must be safe, unique and match the exact reviewed source set (or the reviewed root glob). Before updating, it rereads the job settings and checks active runs again. This does not provide an atomic lock. No live job update or deployment was initiated. Offline tests do not establish actual Databricks notebook export or Lakeflow acceptance.

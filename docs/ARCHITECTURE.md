# CareFlow360 Architecture

## Logical architecture

```text
Synthetic event generator
        |
        v
Unity Catalog managed volume
        |
        v
Auto Loader / Lakeflow
        |
  +-----+-------+-------------+
  |             |             |
Bronze ADT   Bronze Triage  Bronze Vitals ...
  |             |             |
  +-------------+-------------+
                |
                v
              SILVER
  dedupe / quality / enrichment / watermarks
                |
                +--> AUTO CDC -> SCD2 patient location history
                |
                v
               GOLD
  Patient 360 / command center / alerts / ML features
       |                     |
       v                     v
    AI/BI                  MLflow (bootstrap / Sunday candidate)
 capacity / journeys          | exact verified Champion
                              v
                     daily intake + vital history
                              |
                       feature shift / agreement
```

## Deployed schemas and manual demo

The scheduled deployment uses `workspace.careflow360` for the landing volume and pipeline datasets, with separate `careflow360_bronze`, `careflow360_silver` and `careflow360_gold` presentation schemas. The optional manual quickstart uses one isolated schema (`careflow360_dev`) with layer prefixes. The Streamlit app is available as source for an optional separate deployment. See the [workspace runbook](DATABRICKS_WORKSPACE_SYNC.md).

## Streaming model

Synthetic generation only. `01_generate_sample_data.py` produces many small JSON files under Unity Catalog Volumes. Auto Loader treats them as an incrementally arriving source. This lets you demonstrate event-time processing, watermarks, deduplication, streaming tables and a daily triggered Lakeflow refresh without requiring a paid Kafka/Event Hubs infrastructure.

In a production hospital, the replay layer would be replaced by approved source integrations such as HL7/FHIR interfaces, device gateways, CDC feeds or cloud event buses.

## CDC / SCD2

`silver_adt` is the event stream. `silver_patient_location_history` uses `dp.create_auto_cdc_flow(... stored_as_scd_type="2")` keyed by patient and encounter, ordered by event timestamp. This maintains the legacy streaming history without changing its checkpoint compatibility. The Silver presentation location-history view reads valid Silver ADT events in deterministic timestamp, event-type precedence, and event-ID order. It preserves the existing timestamp endpoint columns and consumer view identity. At identical times, earlier events may have equal start and end timestamps; the final ordered event remains open.

## Security boundary

This repository contains no real PHI. Do not use Free Edition for real protected health information. Production healthcare deployments require organization-specific security, privacy, access-control, networking, audit, contractual and regulatory controls.

# AI/BI Dashboard + Genie Agent

## Dashboard

**CareFlow360 Hospital Operations Dashboard** is the standalone published dashboard for the scheduled deployment. It shows synthetic daily arrivals, predictions, model agreement and complaint categories. The Lakeview API returned the published dashboard on December 10, 2026 (ID `01f1d736e970117691b85864cd342c10`).

The [tracked definition](../dashboards/careflow_hospital_operations.json) is a reference export. The core bundle excludes it from synchronization. Use the existing dashboard for operational review, and check its dataset refresh independently of the scheduled job.

For an isolated manual quickstart, the [sample SQL](../sql/dashboard_queries.sql) targets the unified schema. Adapt catalog and schema names before running it. The three-page Hospital Command Center described in the November 2026 changelog records the earlier dashboard layout.

## Genie Agent

The former Genie bundle was removed from this repository (it was never part of the Free Edition deployment); create the Genie space manually from the approved presentation datasets if your workspace has Genie.

Recommended questions:

- How many patients are currently in the emergency department?
- Which department currently has the most admitted patients?
- Show the latest synthetic operational alerts.
- Compare admission, transfer and discharge events by hour.
- What is the triage-acuity mix by department?

Use `sql/genie_benchmarks.sql` to independently verify Genie answers.

## Guardrail instruction

When configuring an optional Genie space, identify the datasets as synthetic or approved public portfolio data. Limit the space to operational analytics and prohibit diagnoses, treatment advice and clinical recommendations.

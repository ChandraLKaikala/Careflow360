# AI/BI Dashboard + Genie Agent

## Dashboard

**CareFlow360 Hospital Operations Dashboard** is the standalone published dashboard for the scheduled deployment. It shows synthetic daily arrivals, predictions, model agreement and complaint categories. The Lakeview API returned the published dashboard on December 10, 2026 (ID `01f1d736e970117691b85864cd342c10`).

The [tracked definition](../dashboards/careflow_hospital_operations.json) is a reference export. The core bundle excludes it from synchronization. Use the existing dashboard for operational review, and check its dataset refresh independently of the scheduled job.

For an isolated manual quickstart, the [sample SQL](../sql/dashboard_queries.sql) targets the unified schema. Adapt catalog and schema names before running it. The three-page Hospital Command Center described in the November 2026 changelog records the earlier dashboard layout.

## Genie Agent

The live **CareFlow360 Hospital Operations Agent** uses seven Gold tables. Its
[versioned Genie configuration](../extensions/genie/careflow_space.json) includes
instructions, sample questions, example SQL, joins and eight benchmark questions.
Prediction comparisons match both patient and encounter. MLflow records accuracy
for each training run.

Bundle sync copies the JSON into Workspace. To update the live agent, apply the
serialized configuration to the existing Genie space with its current ETag, then
read it back and compare it with GitHub. Verify a prediction question against
the Gold tables after deployment.

Recommended questions:

- How many patients are currently in the emergency department?
- Which department currently has the most admitted patients?
- Show the latest synthetic operational alerts.
- Compare admission, transfer and discharge events by hour.
- What is the triage-acuity mix by department?

Use `sql/genie_benchmarks.sql` to independently verify Genie answers.

## Guardrail instruction

When configuring an optional Genie space, identify the datasets as synthetic or approved public portfolio data. Limit the space to operational analytics and prohibit diagnoses, treatment advice and clinical recommendations.

Policy updates verify existing chunk-ID uniqueness, reject an ID collision with another document/source, and stop on retired synthetic-demo chunks. Review a CDF-compatible retirement and optional index synchronization before changing the document set; the writer does not automatically delete older or unrelated records.

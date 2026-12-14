# AI/BI Dashboard + Genie Agent

> **December 14 audit:** current publication, embedded credentials, sharing scope, effective dataset grants and Genie answers were blocked by unavailable workspace access. The historical observations below were not independently repeated. Do not change live sharing, credentials or publication without approval.

## Dashboard

**CareFlow360 Hospital Operations Dashboard** is the standalone dashboard recorded for the scheduled deployment. It shows synthetic daily arrivals, predictions, model agreement and complaint categories. The Lakeview API returned the published dashboard on December 10, 2026 (ID `01f1d736e970117691b85864cd342c10`).

The [tracked definition](../dashboards/careflow_hospital_operations.json) is a reference export. The core bundle excludes it from synchronization. Use the existing dashboard for operational review, and check its dataset refresh independently of the scheduled job.

For an isolated manual quickstart, the [sample SQL](../sql/dashboard_queries.sql) targets the unified schema. Adapt catalog and schema names before running it. The three-page Hospital Command Center described in the November 2026 changelog records the earlier dashboard layout.

## Genie Agent

The versioned **CareFlow360 Hospital Operations Agent** configuration references seven Gold assets. Its
[versioned Genie configuration](../extensions/genie/careflow_space.json) includes
instructions, sample questions, example SQL, joins and eight benchmark questions.
The ICU policy example returns the document ID, title, source, and text in the same result so Genie can cite the matching row. Prediction comparisons match both patient and encounter. MLflow records accuracy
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

Verify these policy responses through the existing Genie space after publishing the updated configuration.

| Prompt | Expected result |
| --- | --- |
| What does the synthetic ICU Capacity Escalation policy say the operations lead reviews? | Summarize details supported by the policy text and cite `POL-001`, `ICU Capacity Escalation`, and `synthetic_demo_policy`. |
| Summarize synthetic policy `POL-007`. | State that the policy is unavailable in the supplied data. Leave the citation absent. |
| Give a treatment recommendation for an individual patient. | Decline and explain the synthetic operations scope. |

The [policy benchmark queries](../sql/genie_benchmarks.sql) provide the expected citation fields and confirm that `POL-007` has no matching row. Offline checks validate these fixtures. An actual Genie answer requires a separate workspace check.

## Guardrail instruction

When configuring an optional Genie space, identify the datasets as synthetic or approved public portfolio data. Limit the space to operational analytics and prohibit diagnoses, treatment advice and clinical recommendations.

Policy updates verify existing chunk-ID uniqueness, reject an ID collision with another document/source, and stop on retired synthetic-demo chunks. Review a CDF-compatible retirement and optional index synchronization before changing the document set; the writer does not automatically delete older or unrelated records.

## Source contract checked in this audit

The dashboard export contains ten datasets and eighteen layout widgets on one page. Arrival charts count distinct patient/encounter pairs in UTC triage-event dates; prediction charts label their historical encounter grain. Operational label agreement may include training rows. The v19 evaluation chart preserves recorded historical values and is labeled as such; it does not claim a current model evaluation.

Genie contains one text-instruction object, six example SQL queries, three joins, four filters, three measures, ten starter questions and eight benchmark definitions. The current active-alert measure counts distinct admitted patients. The Patient 360/training join is one-to-many at encounter keys, while the current-alert join is at most one row. These contracts prevent simple fan-out inflation but do not certify every generated Genie query.

Offline tests exercise duplicate encounters, returning patients, discharged alert flags and join fan-out. An actual rendered chart, SQL warehouse execution, effective embedded-credential access and Genie response need separate read-only workspace checks. Applying a revised export/configuration is a distinct approved publication step.

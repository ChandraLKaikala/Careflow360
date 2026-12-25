# Project Run Consumption

Keep each physical text line in a single JSON array entry and serialize the page layout before its type and layout version. This preserves the Databricks Git folder round trip without changing the SQL.

[Project Run Consumption](../dashboards/project_run_consumption.lvdash.json)
is a shared, read-only AI/BI dashboard definition for the three existing
CareFlow360, DrugSafety360, and Retail AI Databricks jobs. It reports net DBUs,
the number of attributed job runs, and the latest usage date in the most recent
30 calendar dates, including today.

The query reads only `system.billing.usage` for workspace `7474657016054534` and
the three bound job IDs. Billing correction quantities contribute to the net
sum. A missing usage record leaves the total and latest date blank. Billing
ingestion can lag, and usage without a matching job ID falls outside this view.
Use it for observed job resource usage. Free Edition quota consumption and
invoice cost require separate sources.

Import the definition as an AI/BI draft using the existing SQL warehouse. Viewers
need access to that warehouse and read permission on `system.billing.usage`. If
published, use viewers' own data access by leaving embedded credentials off.
Keep refresh on demand. The dashboard is independent of the production bundles
and creates no tables, new compute, task, schedule, or permission.

## Compare scheduled execution with observed data

Run the read-only [freshness query](../sql/check_project_data_freshness.sql) on
the current shared warehouse. It shows recent CareFlow intake scoring and the
last confirmed Retail curation publication. The 36-hour threshold gives the
daily workloads a 12-hour grace period. Missing timestamps, future metadata,
and duplicate or uncommitted Retail markers have explicit states. These
outputs are point-in-time data evidence. Use the existing schedule status
workflow to check whether the jobs fired.

For DrugSafety while the Marketplace hold is active, verify only the
authorization gate and the existing synthetic dashboard receipt. A successful
authorization check does not refresh licensed datasets.

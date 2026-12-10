# Project Run Consumption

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

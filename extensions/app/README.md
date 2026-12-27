# Databricks App Extension — CareFlow360 Command Center

The app uses a [hash-locked dependency file](src/requirements.txt) for Linux
and Python 3.11. See the [release guide](../../docs/DATABRICKS_CI_CD.md#app-dependency-updates)
for dependency updates.

A Flask synthetic hospital-operations dashboard backed by Databricks SQL
Warehouse and App service-principal authentication. It displays aggregated
KPI, department census, alert and patient-flow data. The SQL connector sets the session timezone explicitly to UTC. Snapshot and hourly offsets require valid hour and minute fields before conversion to UTC. **It is not clinical
decision support or a continuous live-monitoring system. Do not use PHI.**

## Optional deployment

This app uses a separate bundle from the [scheduled data pipeline](../../docs/DATABRICKS_WORKSPACE_SYNC.md). Check whether the target workspace permits app and SQL warehouse access before deploying.

The core Gold tables must exist, the App service principal needs read
permissions on the bound tables, and the SQL warehouse must be available.

```bash
cd extensions/app

databricks bundle validate \
  --var="catalog=<CATALOG>" \
  --var="warehouse_id=<WAREHOUSE_ID>"

databricks bundle deploy \
  --var="catalog=<CATALOG>" \
  --var="warehouse_id=<WAREHOUSE_ID>"

databricks bundle run careflow_command_center \
  --var="catalog=<CATALOG>" \
  --var="warehouse_id=<WAREHOUSE_ID>"
```

The app receives the warehouse ID and four three-part Unity Catalog table
names through resource-bound environment variables in app.yaml. These values
are validated before use in SQL. The App validates the HTTPS hostname against the Databricks Free Edition workspace domain before requesting service-principal credentials. No access token is embedded in source code.

The four Gold bindings must use a single catalog and schema with consistent
presentation or unified `gold_` table names.

## Startup checks

Use `GET /healthz` or `HEAD /` to check worker liveness without starting SQL or OAuth discovery. Verify the rendered aggregates separately with an authenticated `GET /`. Only a bare workspace hostname or an HTTPS workspace URL is accepted. OAuth discovery starts on the first uncached query. Failed discovery is retried on a later request. The dashboard evicts a section with an unexpected schema before rendering.

## Dashboard behavior

- Census totals are checked before applying the row limit. The chart stays unavailable if the limit would omit any department, even when a cached KPI matches the partial sum. SQL rejects surrounding whitespace including tabs and Unicode spaces on patient, encounter and flow department keys.

- Live alerts represent current observations for admitted patients, grouped by event hour. They are not a history of every alert. Within the selected window, SQL checks for a single alert per patient, nonblank unpadded patient and encounter keys, and a true alert flag. Only hourly aggregates reach the App.
- Labels must be printable. Flow records must use one of the three ADT event types. Floating-point counts at or above 2⁵³ cannot establish exact totals. Integer results keep their signed 64-bit range.
- A rejected activity result or invalid snapshot is evicted immediately. If the census disagrees with a valid snapshot, the next request reloads both. Other sections retain their normal cache lifetime.

- The department chart checks each admitted patient against the full Patient 360 grain, including conflicting discharged rows and identities that differ only by surrounding spaces. It withholds ambiguous counts or totals that disagree with the latest available active, ED or ICU snapshot. An empty chart is reported as zero only when all three corresponding KPI counts are zero and admission status is known. Refresh on a mismatch. Matching aggregate counts cannot prove a shared database snapshot across independently cached queries.

- SQL results are aggregate-only and explicitly limited. Missing or invalid KPI
  counts display **Unavailable**. A measured zero displays **0**.
- When active admissions are known, the App checks that the available ED and ICU patient counts together fit within that total. It checks alert patients separately because they can also be in the ED or ICU. Contradictory counts hide the snapshot and department census. The independent hourly charts remain available.
- Charts and their associated record tables are withheld when counts, group labels or hour coordinates are invalid. Counts use signed 64-bit integer values. Alert groups must satisfy falls ≤ alerts and require observed fall flags. ADT totals require one valid record per hour, event type and department. Unknown counts remain unavailable.
- Alert and ADT flow queries read the last **7 days** of event timestamps,
  returning at most **100 hourly groups** per section. Charts represent the
  returned groups. Missing groups indicate unavailable observations.
- The app caches query results for **120 seconds**, not connections or
  credentials. **Refresh dashboard** clears this cache and re-queries.
  It does **not** trigger or deploy the Databricks ingestion pipeline.
- Sections fail independently with a safe message. Logs contain exception classes rather than raw backend errors. The client fetches at most 101 rows and rejects responses over the 100-row contract or with malformed column metadata.
- The latest snapshot must have exactly one row and a valid nonfuture datetime or full ISO timestamp. Ambiguous, missing or future-dated snapshot evidence withholds KPI values; older-than-**30-hours** valid snapshots display a staleness warning.
- Recent activity excludes future alert timestamps and future hourly flow groups.

## Offline regression checks

Run these commands from the repository root.

```bash
python -m unittest discover -s tests -p 'test_*.py' -v
python tests/static_validate.py
```

Offline tests cover SQL query construction, resource validation and repository
contracts. They **do not** test Databricks deployment, live SQL permissions,
warehouse performance or any clinical use case.

### Optional Flask checks

From the repository root on Linux with Python 3.11, install the locked App
packages into a separate environment and run the dashboard with generated
aggregates. The [Databricks Apps runtime](https://docs.databricks.com/aws/en/dev-tools/databricks-apps/app-runtime) supplies the port for a single Gunicorn worker. The worker caches aggregate results across authorized viewers. Use a same-origin browser POST to refresh. Restart the worker after changing resource bindings.

```bash
app_env="$(mktemp -d)"
python3.11 -m venv "$app_env"
"$app_env/bin/python" -m pip install --require-hashes -r extensions/app/src/requirements.txt
"$app_env/bin/python" extensions/app/check_dashboard.py -v
```

The checks use Flask’s test client with a simulated SQL connector and
authentication configuration. They exercise chart and metric output, cache
reuse, refresh, warehouse changes, inconsistent counts, stale or future snapshots, and isolated
section failures. No workspace credentials are needed. Verify native App
permissions and browser rendering separately.

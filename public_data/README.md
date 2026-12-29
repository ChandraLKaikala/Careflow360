# Public hospital respiratory reporting

CareFlow360 uses the CDC National Healthcare Safety Network’s **Weekly Hospital Respiratory Data Metrics by Jurisdiction** for a separate public-data track. This is a free, weekly CDC release of observed hospital aggregates. It covers the United States, states, DC and territories in the feed. The track uses only public aggregates and their reporting coverage. Source datasets are identified as U.S. Government Works on the CDC portal. [CDC dataset and data dictionary](https://data.cdc.gov/Public-Health-Surveillance/Weekly-Hospital-Respiratory-Data-HRD-Metrics-by-Ju/ua7e-t2fy/about_data)

The adapter fetches a rolling window of up to eight completed Sunday–Saturday reporting weeks in one bounded Socrata request. Each record is keyed by week ending and CDC jurisdiction code. The same window is fetched again to pick up CDC corrections and backfill. Regional subtotals are excluded. `USA` is the national observation published by CDC. Summing geography rows would combine overlapping scopes and could magnify publication or coverage differences. [CDC reporting guidance](https://www.cdc.gov/nhsn/psc/hospital-respiratory-reporting.html)

| Measure | Reporting period and interpretation |
| --- | --- |
| Inpatient and ICU beds | Wednesday bed counts for reporting hospitals. Capacity and occupancy have their own reporting coverage. |
| Inpatient and ICU occupancy | Wednesday CDC-published percentage. The dashboard shows reporting percentages. Gold also retains the reporting hospital counts. |
| Confirmed COVID-19, influenza and RSV admissions | Separate Sunday–Saturday totals for hospitals reporting each measure for the full week. A person could be counted in more than one disease series. |
| Week-over-week change | Difference from the same jurisdiction exactly seven days earlier. Both observations need matching positive counts and percentages of reporting hospitals for the given measure. Occupancy changes use percentage points and require both values in the range 0–100. Matching coverage cannot establish that the actual hospitals were identical. |

Missing CDC values stay null. JSON decimal metrics are parsed before rounding to their declared decimal scale, with original occupancy and coverage compared against 100% before rounding. If CDC reports either above 100%, the current snapshot leaves that metric null and retains the other measures for the jurisdiction. The history table preserves the value at its declared decimal scale and flags the original anomaly for investigation. A reported zero stays zero, alongside the relevant reporting coverage. CDC can revise totals, and small jurisdictions can have unavailable metrics even when they appear in the feed. The adapter starts with the first full week of the reporting period that began November 1, 2024. A duplicate key, invalid or incomplete reporting timestamp or absent national row for the latest week fails the ingest. Before staging, each Saturday from the window start through the latest available release must contain all 57 jurisdictions, including USA. A reporting lag is allowed. Missing interior weeks or jurisdictions require investigation. Numeric strings with whitespace, underscores or non-ASCII digits are rejected.

Before SQL publication, the refresh bounds the staged file read, checks the digest recorded by fetch, and independently rechecks the complete jurisdiction grid against the staged UTC observation date. Noncanonical date strings and incomplete coverage block publication even when the staged checksum agrees. Each staged row must contain exactly the expected fields with nullable nonnegative integer counts and normalized decimal percentages. UTC fetch and warehouse receipt timestamps must include seconds and a zero offset, with at most six fractional digits. The Bronze view exposes one normalized CDC record per row with its fetch timestamp and source attribution. Silver types the current snapshot’s at most 456 week–jurisdiction records. Gold displays at most 57 jurisdictions for the latest available reporting week. `week_ending` is the source period’s final day, `occupancy_observation_date` is Wednesday, and `observed_at` is the fetch timestamp. `data_lag_days` measures the calendar days elapsed since the week ended and includes the source’s normal publishing lag.

Run `python3 -B public_data/refresh.py fetch` to exercise public-source acquisition. The `public-source-ingestion.yml` workflow connects source acquisition to publication. This track is an aggregate public-health reporting example. The synthetic operational simulation and triage model retain their separate inputs and purpose.

## Refresh and recovery

The [public refresh](../.github/workflows/public-source-ingestion.yml) runs Fridays at 21:37 UTC and supports a manual dispatch on a validated main commit. GitHub fetches an allowlisted public endpoint without Databricks credentials. The staged receipt binds its contents to the protected revision and the UTC observation timestamp. The protected publish step binds the validated records as SQL parameters on the existing Free Edition serverless warehouse. This avoids reliance on outbound internet access from Databricks. Refreshes depend on upstream availability, Actions scheduling and compute quotas.

**Snapshot first seen** is when the current window was first observed in this publication, even if later checks found the same content. Check the [automatic run history](https://github.com/ChandraLKaikala/Careflow360/actions/workflows/public-source-ingestion.yml?query=event%3Aschedule) for the last polling time. GitHub can start scheduled workflows late. A window ending before the current Gold week fails publication and leaves the newer snapshot in place. Verify the CDC release before retrying. Same-week corrections remain eligible.

A successful refresh adds one content-identified window to the managed Delta table `workspace.careflow360_public.snapshots` if the content differs from the current window. The three views in that schema expose only the latest accepted window. Bronze expands the records, Silver applies types and Gold supplies the [dashboard draft](hospital_capacity.lvdash.json). Open it in the synchronized Databricks Git folder and select the existing serverless warehouse. The draft stays private to existing authorized viewers.

The refresh checks all three projections before inserting and reads back the payload digest, original CDC attribution, a unique latest UTC observation time and row counts afterward. SQL results must belong to the requested statement and fit in a single complete result chunk. Rows must match the reported column count and Databricks inline result types. The installer checks ownership markers and physical object types before reuse. It compares each existing view definition with the reviewed SQL before publishing. An unchanged replay keeps the previous observation time and originating commit. On a failed readback, inspect the warehouse statement and latest snapshot before retrying the workflow. The job serializes publishers. Do not run concurrent independent writers. The deployment lock also prevents new scheduled refreshes. To recover an older definition or window, review the retained snapshot and restore the selected contract through a tested PR. No automatic purge or migration of existing objects runs here.

```sql
SELECT observed_at, source_name, snapshot_id, source_revision
FROM workspace.careflow360_public.snapshots
ORDER BY observed_at DESC LIMIT 5
```

### SQL result integrity

The refresh reads at most 20 inline JSON rows per verification query. It rejects inconsistent column positions, row widths and chunk metadata before using results as publication evidence. A successful empty query can return zero chunks.

### Scheduled publication integrity

GitHub Actions records the snapshot envelope and history manifest SHA-256 digests as separate fetch-step outputs. The protected history manifest binds the UTC fetch start and the validated source row count to the Parquet digest and revision. The publisher rejects future starts, batches older than 30 minutes and staged row counts that differ from the source. Restart from fetch after a timeout. The publication step verifies each successful fetch independently before writing to Databricks. A missing or changed digest blocks that input even when a replacement file contains its own matching checksum. Rerun the full workflow from reviewed main to regenerate the inputs. Local runs outside Actions retain the file and data checks without the independent step outputs.

### Table widget compatibility

The dashboard files use the Databricks AI/BI version 2 table specification. Each column binds its query field and display label. Review the [Databricks Labs Lakeview model](https://github.com/databrickslabs/lsql/blob/main/src/databricks/labs/lsql/lakeview/model.py) before adding legacy rendering options. After sync, check table rendering separately from SQL results and published dashboard access.

Keep each text widget line in its own JSON array entry, including blank lines. Databricks splits embedded newlines on export, which can otherwise block Git folder updates even when the displayed text matches.

Preserve the exported page key order as well. Databricks writes layout before pageType and layoutVersion. Git compares the serialized bytes even when two definitions parse to identical JSON.

### Inline SQL evidence

The CDC publisher accepts one inline result. An empty external-link list is valid. A continuation or a nonempty link list stops acceptance. When supplied, the manifest, result and single chunk byte counts must be equal nonnegative integers. These are service metadata, not a checksum of the source.

Open `hospital_capacity` for both the **Current** and **History** tabs. The standalone `hospital_history` dashboard retains its existing links. Both history views use the same archive queries.

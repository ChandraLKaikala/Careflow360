# Public hospital respiratory reporting

CareFlow360 uses the CDC National Healthcare Safety Network’s **Weekly Hospital Respiratory Data Metrics by Jurisdiction** for a separate public-data track. This is a free, weekly CDC release of observed hospital aggregates. It covers the United States, states, DC and territories in the feed. The track uses only public aggregates and their reporting coverage. Source datasets are identified as U.S. Government Works on the CDC portal. [CDC dataset and data dictionary](https://data.cdc.gov/Public-Health-Surveillance/Weekly-Hospital-Respiratory-Data-HRD-Metrics-by-Ju/ua7e-t2fy/about_data)

The adapter fetches a rolling window of up to eight completed Sunday–Saturday reporting weeks in one bounded Socrata request. Each record is keyed by week ending and CDC jurisdiction code. The same window is fetched again to pick up CDC corrections and backfill. Regional subtotals are excluded. `USA` is the national observation published by CDC. Summing geography rows would combine overlapping scopes and could magnify publication or coverage differences. [CDC reporting guidance](https://www.cdc.gov/nhsn/psc/hospital-respiratory-reporting.html)

| Measure | Reporting period and interpretation |
| --- | --- |
| Inpatient and ICU beds | Wednesday bed counts for reporting hospitals. Capacity and occupancy have their own reporting coverage. |
| Inpatient and ICU occupancy | Wednesday CDC-published percentage. The dashboard carries the number and percentage of hospitals reporting each measure. |
| Confirmed COVID-19, influenza and RSV admissions | Separate Sunday–Saturday totals for hospitals reporting each measure for the full week. A person could be counted in more than one disease series. |
| Week-over-week change | Difference from the same jurisdiction exactly seven days earlier. Both observations need matching positive counts and percentages of reporting hospitals for the given measure. Occupancy changes use percentage points and require both values in the range 0–100. Matching coverage cannot establish that the actual hospitals were identical. |

Missing CDC values stay null. A reported zero stays zero, alongside the relevant reporting coverage. CDC can revise totals, and small jurisdictions can have unavailable metrics even when they appear in the feed. The adapter starts with the first full week of the reporting period that began November 1, 2024. A duplicate key, invalid date or absent national row for the latest week fails the ingest.

The Bronze table holds one normalized CDC record per row with its fetch timestamp and source attribution. Silver types the current snapshot’s at most 456 week–jurisdiction records. Gold displays at most 57 jurisdictions for the latest available reporting week. `week_ending` is the source period’s final day, `occupancy_observation_date` is Wednesday, and `observed_at` is the fetch timestamp. `data_lag_days` measures the calendar days elapsed since the week ended and includes the source’s normal publishing lag.

Run `python3 -B public_data/refresh.py fetch` to exercise public-source acquisition. The `public-source-ingestion.yml` workflow connects source acquisition to publication. This track is an aggregate public-health reporting example. The synthetic operational simulation and triage model retain their separate inputs and purpose.

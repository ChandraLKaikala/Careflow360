# CDC hospital reporting history

The public history table `workspace.careflow360_public_history.observations` is the full comparable weekly hospital respiratory series from November 9, 2024 onward. This is the first full reporting week under the mandate that began November 1, 2024. Earlier CDC rows span separate reporting regimes, including voluntary reporting and different definitions for weekly occupancy and admissions. [CDC NHSN hospital reporting guidance](https://www.cdc.gov/nhsn/psc/hospital-respiratory-reporting.html)

| `report_vintage` | Meaning | Public source |
| --- | --- | --- |
| `revised` | Latest CDC values for each reporting week, incorporating backfills and corrections | [CDC dataset ua7e-t2fy](https://data.cdc.gov/d/ua7e-t2fy) · [Socrata JSON API](https://data.cdc.gov/resource/ua7e-t2fy.json) |
| `initial_release` | Observations as CDC first published them for the week | [CDC dataset rhwp-grxi](https://data.cdc.gov/d/rhwp-grxi) · [Socrata JSON API](https://data.cdc.gov/resource/rhwp-grxi.json) |

Each row is keyed by `(report_vintage, week_ending, jurisdiction)` and carries its published dataset ID and API URL. `week_ending` is the Saturday of the Sunday–Saturday reporting period. `occupancy_observation_date` is the Wednesday for bed capacity and occupancy. Confirmed COVID-19, influenza and RSV admissions cover the entire reporting week. Each measure preserves its source reporting coverage and nulls. `jurisdiction_level` distinguishes the CDC national total (`USA`), HHS regions and states or territories. These geographic aggregates overlap, and the two vintages describe the same periods. Filter to a single vintage and suitable geographic scope before aggregating or visualizing. The national time series uses `revised` and `USA`.

As checked on December 20, 2026, the API listed 110 weeks through December 12, 2026 and 14,650 observations across both vintages. The revised release had 7,370 rows, 67 per week. The initial releases had 7,280 rows. Nine early initial releases had 57 rows, with HHS regional rows absent. Coverage can vary even when the jurisdiction row is present. `has_out_of_range_percentage` identifies published values above 100%, including some territorial occupancy values and Wisconsin coverage in the July 25, 2026 initial release. The table preserves those reported values for audit.

The build reads the two datasets in bounded 52-week date partitions, reconciles row counts to CDC, checks week and geographic coverage, and fails on duplicate keys or changes in CDC’s dataset update timestamp during collection. Each metadata response must identify the requested CDC dataset before its update time is trusted. Both vintages are checked again before writing the joint artifact. DuckDB writes a typed Parquet artifact for publication. The historical series uses its own Databricks schema and leaves the [latest-week hospital reporting track](README.md) and synthetic workload independent.

The history publisher accepts only a managed Delta observations table. It validates the protected main revision before fetching and accepts only a small receipt with one revision and one digest. Invalid run attempts or column contracts stop before any warehouse request. The upload checks the digest and size on the same open file used for transport.

The historical adapter parses percentages with decimal arithmetic and verifies that values fit their target type after rounding. Its anomaly flag compares the original source percentage with 100%, so rounding to 100.00 cannot erase a source coverage anomaly.

The refresh stages the current snapshot and history in separate GitHub Actions steps. Each input can publish only after its own fetch succeeds and the triggering main revision passes validation. If a fetch fails, the other input can still publish, and the workflow reports failure for the incomplete refresh.

Before merging into an existing table, the publisher checks that each staged key matches at most one target row. A duplicate match stops publication before the observations table is modified. The post-merge readback still verifies the committed rows. Both comparisons include target-only keys. A shortened feed or a withdrawn historical key requires review before publication can proceed. The publisher never automatically deletes a withdrawn observation.

The publisher checks staged source keys for uniqueness, nonempty values and canonical spacing before merging. Databricks SQL evidence must describe the same statement and a complete result.

The history fetch reports the number of source rows used to build Parquet. Both CDC adapters validate the provider’s full local midnight timestamp and parse JSON decimal metrics before rounding to the published scale.

Before the Delta MERGE, the warehouse independently verifies each staged row’s report key, CDC dataset and URL, geography, Saturday report date and Wednesday occupancy date. The out-of-range flag must be present and cannot be false for a stored percentage above 100. A true flag remains valid when rounding hides the original anomaly.

### Scheduled publication integrity

GitHub Actions records the snapshot envelope and history manifest SHA-256 digests as separate fetch-step outputs. The publication step verifies each successful fetch independently before writing to Databricks. A missing or changed digest blocks that input even when a replacement file contains its own matching checksum. Rerun the full workflow from reviewed main to regenerate the inputs. Local runs outside Actions retain the file and data checks without the independent step outputs.

Weekly history uploads send a temporary snapshot of the exact Parquet bytes checked against the fetch receipt. Keep enough runner scratch space for one extra staged file. A late SQL response requires a query-history check before retry.

The warehouse rejects unfinished or future reporting weeks and negative counts or percentages before merging. Missing metrics remain null. The history dashboard leaves out-of-range reporting percentages blank while preserving valid measures on the same row. The archive retains the original reported values at their declared precision and the source anomaly flag.

# Recover a CareFlow360 replay

The scheduled CareFlow360 job allows one active run. Use **Repair run** on the original failed run so the generator receives the original `run_id`. Keep the job serialized with any manual generation or pipeline refresh.

| State | Evidence | Recovery |
| --- | --- | --- |
| Staging | Staged files exist without `prepared.json` and no landing files belong to this run. | The generator removes its recognized batch files before regenerating. Unexpected files or directories stop the repair and remain available for inspection. |
| Prepared or partially published | `_staging/<run_id>/prepared.json` exists. It records exact batch paths and checksums across the four streams. | Repair the original run. The generator verifies the original inventory and publishes only missing files. New replays wait for this repair. |
| Committed | `manifests/<run_id>.json` exists. | The generator restores the original run and patient-count task values from the immutable manifest. |
| Legacy interruption | Landing files exist and neither marker exists. | Investigate the original run, landing contents, and pipeline update history before repairing. Preserve the files and checkpoints. The generator stops because it cannot verify the original inventory. |

A checksum or inventory error requires investigation. Preserve the staged and published files and check what Lakeflow has already consumed. If later data has advanced the event-time watermark, compare all four Bronze and Silver run counts and review late-event metrics before deciding how to recover. The job's final validation compares all layer counts with the manifest. The mutable latest-manifest file is for browsing.

Before committing a newly published run, the generator checks the complete destination inventory and recomputes each batch digest. It also checks staged content on first publication, not only on retry. A corrupted move acknowledgement leaves the prepared marker for investigation and does not emit a successful task hand-off.

## Static policy chunks

The first run creates the Delta table through SQL with Change Data Feed enabled, then appends the synthetic policy chunks. Repairs preserve the table identity and merge source rows that changed.

## Delta maintenance

The final job task inspects 13 owned Delta tables, including the vital-event prediction history, on Sunday UTC by default. Set `maintenance_day_utc` to a weekday from 0 (Monday) through 6 (Sunday) on an equivalent controlled run if a different window is needed. It reads file counts with `DESCRIBE DETAIL` and compacts tables with at least 32 files.

The task allows `VACUUM RETAIN 168 HOURS` only with a current successful update and its previous success within retention, completion of all nine streaming flows, no intervening flow errors, and verified landing inventory with zero unsettled source files. Set `verified_consumer_retention=true` only after confirming downstream consumers can recover within 168 hours. Unknown progress, commit acknowledgements or consumer retention skip VACUUM. File-count-triggered OPTIMIZE can still run. Forecast-history tables use their separate forecasting lifecycle. Use the [read-only maintenance checks](../sql/maintenance.sql) for file metadata.

Maintenance matches each visible JSON file to one committed receipt by its full path relative to the configured stream directory. Distinct nested files can share a basename. A receipt outside the configured landing root cannot authorize VACUUM, and duplicate paths, unmatched paths, ambiguous receipts, or missing commit acknowledgements count as unsettled. Unknown or negative backlog counts and future-dated update timestamps cannot authorize VACUUM. OPTIMIZE remains independently eligible under the existing file-size and file-count policy.

## Timestamp quarantine and stream diagnostics

The diagnostic counts missing event IDs and timestamps visible in Bronze separately from repeated non-null IDs. Compare these counts with Lakeflow expectations for records dropped before Bronze writes.

The nightly validator treats generator bed identifiers such as `ED-005` as physical beds across all departments. Two admitted patients cannot share one even if a row's recorded department disagrees. Legacy bed identifiers remain scoped by department. Legacy-only conflicts retain their existing warning policy, and patients with no assigned bed are excluded from sharing checks.

The ingestion contract admits event times at most five minutes ahead of the recorded ingestion timestamp. Bronze retains implausible rows for investigation. Silver applies the check before watermark and deduplication. The same check protects direct Bronze consumers of location, bed and vital data. A valid late event can still contribute to operational reconciliation or revised-vital scoring. Late-arrival duration and actual watermark exclusion are distinct measurements.

Use the [read-only quality SQL](../sql/inspect_stream_quality.sql) for quarantined timestamps, late arrivals, repeated IDs and Lakeflow rejection telemetry. Null telemetry means Lakeflow did not expose a measurement for that flow or update. Triage quarantine additionally lists rejected records by reason. A separate bounded 14-day query distinguishes identical replay IDs from conflicting payloads across all four Bronze streams. The scheduled validator also checks event-ID uniqueness and bidirectional Bronze/Silver event identity (including patient, encounter and event timestamp) within its generated cohort, so equal totals alone cannot hide substitution or duplication. A mismatch blocks acceptance without rewriting checkpoint state. For that manifest-scoped synthetic cohort, ADT validation requires an Emergency admission, at most one transfer to a different department, and a discharge in the last occupied department. Transitions must advance event time. Boarding can have a null bed.

The `careflow360_silver.event_rejections` view adds row-level evidence for Silver quality exclusions across triage, vitals, ADT and complaints retained in Bronze. It records all applicable reasons, event/patient/encounter identity, event and ingestion times, and the original source path. It excludes raw complaint text and vital measurements from its projection. The [aggregate rejection report](../sql/inspect_event_rejections.sql) covers fourteen days and separately includes rows without any usable timestamp. A row with several reasons contributes to several reason counts. The original triage quarantine keeps its payload and first-reason contract.

The materialized rejection view reads retained Bronze independently of streaming state. It neither changes checkpoint operators nor labels every missing Silver row as a quality reject: duplicate suppression and plausible late events need their separate reconciliation evidence. Existing Bronze `expect_or_drop` rules can remove null identities or timestamps before a Bronze row is retained; those historical payloads cannot be reconstructed by this view. Review their Lakeflow expectation metrics and immutable source files. The distinction follows the [Lakeflow expectation and quarantine patterns](https://docs.databricks.com/aws/en/ldp/expectation-patterns).

Bronze uses an explicit schema and allows up to 50 files per Auto Loader microbatch. The scheduled generator checks the full visible landing inventory against Bronze source paths and committed checkpoint entries before publishing. Pending plus planned files may total at most 50 per stream. Repairs count already published pending files only once. Files are matched by their complete path relative to the configured stream root, including nested directories. The path must start at that root after the optional `dbfs:` or `file:` scheme. A foreign path containing a copy of the configured root farther down cannot certify a file as consumed. Keep the generator and pipeline serialized and use the bounded scheduled job for releases. Existing files above the cap need investigation before an update. A direct managed-pipeline refresh can process multiple microbatches and bypasses the generator's admission check. Preserve discovered files until checkpoint state and the manifest reconcile.

Interactive generation limits intentional inter-batch sleeping to 300 seconds across populated batches, in addition to the existing patient and file caps. An excessive total wait is rejected before resource creation or landing writes. The scheduled no-delay configuration is unchanged.

## State compatibility and bounded-state pilot

**Evidence boundary for this section and the historical paragraphs below:** the prior managed-pilot counts, object-preservation claims and December 10 results are retained reports from an earlier release. They were not re-executed or independently recertified for source `990cc4444f32a87f45ce02a8e9c9c2c4dcd8dac8`. The current follow-up ran only local generated Spark and mocked CLI fixtures. Format2 receipts, deployed-source equality, native Delta initial-snapshot ordering, AUTO CDC and live consumer rollback still require new approved native evidence. See [the recorded follow-up results](audit/2026-12-14/bounded-state-followup.json).

The existing job uses the legacy event-ID state operator and timestamp-only AUTO CDC sequence. Stateless timestamp filtering leaves the stored operator and SCD2 schema compatible. Before changing state layout, preserve the landing volume and the per-run manifests. Validate any new source field or type against a fresh checkpoint and compare source schemas, key coverage, rejects and SCD2 intervals. Unrecognized JSON fields do not change the declared Bronze schema.

For a pilot, use a separate synthetic landing volume, fresh schema with a name ending in `_state_v2`, fresh pipeline identity and `careflow.streaming_state_profile=isolated_v2`. That profile uses bounded watermark deduplication, and orders AUTO CDC changes by timestamp, ADT precedence and event ID. Its SCD2 endpoints are structs. Run a bounded replay containing duplicates, equal timestamps and out-of-order arrivals. Confirm no duplicate open version and record expected transitions, row counts, key parity and state sizes. The deduplication horizon covers one day of event time. Validate the upstream key contract before promoting consumers that require permanent identity enforcement. Keep the current checkpoint and consumers until a reviewed isolated cutover. Rollback can keep the old pipeline and consumer bindings available.

## Retention and staged cleanup

Retain generated files, immutable per-run manifests and historical event tables for the life of the active pipeline and its replay/recovery window. Their retention decisions must be made together. The advisory latest manifest can be rebuilt from verified immutable manifests. The regular job never purges landing, checkpoint or history files.

A committed replay cleans its staging only after the prepared and committed manifests match, the published files pass inventory and SHA-256 verification, and any remaining staged copies match their manifest digests. Both the scheduled replay and explicit cleanup use nonrecursive removal of verified files and empty directories. Unrecognized entries and corrupt staged copies remain available for investigation. For an abandoned committed run, open the generator notebook directly during an idle maintenance window. Set `cleanup_committed_staging_only=true`, the exact existing `run_id`, and the corresponding catalog, schema, and volume. Cleanup mode does not publish files, start Lakeflow, or set task values. A missing marker, damaged landing copy or uncommitted prepared run remains available for investigation.

Returning-patient, duplicate-identity and out-of-order fixtures exercise replay recovery. The [isolated seasonal capacity fixture](../tests/test_seasonal_capacity_scenarios.py) compares fixed seven-day July and December admission waves in Emergency and ICU. It exercises the production bed allocator in memory and checks boarding, reserved beds, department boundaries and reuse at discharge. The scheduled generator and model or forecast baselines continue to use their original cohorts. Run the fixture with `python -m unittest discover -s tests -p test_seasonal_capacity_scenarios.py`.

For synthetic operations review, the [hospital flow query](../sql/inspect_synthetic_hospital_flow.sql) reports admissions, completed encounters, median and 90th-percentile completed stays, and synthetic admission-to-triage latency by admission department. The query looks up the original admission in Silver ADT even when the Gold journey display has truncated it. Conflicting, missing, and blank admission departments appear in the unknown (null) group. Only unique patient-and-encounter rows contribute. A completed stay needs a valid duration and a discharge between admission and the query time. Triage after discharge or the query time is excluded. Longer forecast horizons remain deferred until there is independent evaluation coverage for them.

Run the [local checkpoint fixture](../tests/integration/check_stream_checkpoint_compatibility.py) with PySpark 3.5 or later. It restarts the legacy query at the same disposable checkpoint, verifies the bounded profile on a fresh checkpoint, and checks equal-time sequence precedence. PySpark 3.5.3 reported three retained and zero evicted keys for the legacy operator after a four-day watermark advance. The bounded operator retained one and evicted two, with the same three published output rows.

The isolated managed pilot verified four deterministic SCD2 states on equal-time ADT events, then inserted an older transfer on a second incremental update. The five reconstructed intervals joined without gaps in sequence, and only the final discharge version remained open. Bronze retained the future and duplicate fixtures; Silver excluded the future event and suppressed the duplicate. The steady-state branch selection remained legacy on the existing pipeline. The warehouse also verified nine completed production streaming flows and found unsettled commit telemetry on 131 landing files in each stream. Those file states were insufficient to authorize VACUUM.


### Full-history state migration rehearsal

A fresh isolated v2 pipeline can set `careflow.bronze_source_schema` to the existing Bronze schema in the same catalog. The source is read-only and keeps original ingestion timestamps, unlike replaying raw files into a second Bronze. Delta initial snapshots are read in event-time order. Freeze production writes during a parity check, compare all Silver payloads and current SCD2 states, and re-run the isolated update to verify stable replay. Record checkpoint and output identities before comparing. Keep the existing pipeline ID, consumer table identities and checkpoint until parity and a rollback plan are verified. Changing a live checkpoint's deduplication operator or SCD2 endpoint type in place is unsafe.

The four Bronze streams, four Silver streams, and managed SCD2 history declare `pipelines.reset.allowed=false`. Lakeflow preserves their checkpoints when a full refresh is requested. Ordinary incremental updates remain available. This protection is separate from the scheduled file-count budget and does not set a total file limit on a direct update. Use a fresh isolated checkpoint for intentional operator replacement. [Databricks pipeline update guidance](https://docs.databricks.com/aws/en/ldp/updates)

On December 10, 2026 UTC, an isolated serverless streaming target kept its identity and an original row that had been deleted from its source when a full refresh was requested. It also ingested the new append. The following ordinary update succeeded without adding duplicates. The temporary pipeline, schema, and notebook were removed.


The unchanged full-history rehearsal matched every Silver payload in both directions across ADT (9,705), triage (4,735), vitals (22,497) and complaints (4,735). Managed v2 produced 9,705 SCD2 states versus 9,677 legacy states. All 17 different open states were identical-time ties, and each v2 choice was the independently verified terminal discharge. Eleven affected an encounter visible in current Patient 360. The deterministic Silver presentation query matched all normalized v2 rows, retained all legacy event payloads, and passed the separate late/tie fixture. Its existing view is altered in place to preserve consumer identity and permissions. The managed legacy history, job, pipeline and checkpoint stay intact.

### Verify the complete candidate before changing consumers

**Do not create or run a candidate from these instructions without separate explicit approval.** Confirm authorized runtime access and actual quota capacity first. The documented [Free Edition limit](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations) of one pipeline per type can block a second same-type candidate. Do not delete, replace or change the existing pipeline to make room. Both the legacy and candidate pipeline must be triggered (`continuous=false`) and idle when compared; a paused job alone cannot establish this.

Use only the Silver and Gold source files as libraries in a fresh isolated pipeline. Set `careflow.catalog` to the existing catalog, `careflow.schema` to the new `*_state_v2` schema, `careflow.streaming_state_profile` to `isolated_v2`, and `careflow.bronze_source_schema` to the existing Bronze schema. Gold uses the original Bronze ADT table for the same canonical location logic. Keep production ingestion idle during the checks, and capture all four Bronze Delta versions before starting the candidate. Run an incremental update and a second incremental update with unchanged sources. Use the same existing SQL warehouse for both comparisons. Each CLI request has a 45-second timeout; the verifier starts no further polling calls after a 60-second polling budget. A timeout or a lost or malformed polling response triggers best-effort cancellation of a known unfinished statement. A failed check never authorizes a cutover.

```bash
python scripts/verify_bounded_state_candidate.py \
  --warehouse-id YOUR_EXISTING_WAREHOUSE_ID \
  --candidate-schema YOUR_ISOLATED_SCHEMA_state_v2 \
  --candidate-pipeline-id YOUR_ISOLATED_PIPELINE_ID \
  --output first-verification.json
```

After the second incremental candidate update, run the same verifier with `--previous-verification first-verification.json --output second-verification.json`. Format2 receipts bind all four distinct physical Bronze table UUIDs and Delta versions, the unchanged legacy completed update, both pipeline specification digests, and the reviewed local source manifest. The verifier reads source identities/versions and pipeline identities/updates/specifications before and after comparison; any drift aborts certification. The second receipt must come from a different completed incremental update of the same candidate with unchanged sources, legacy state, configuration and complete output evidence. Export deployed Silver/Gold/presentation source separately and match it to the local manifest: local hashes do not establish what the workspace ran.

Require zero unexplained differences in either direction and zero Bronze event IDs with conflicting business payloads across the full retained history. Both the first and second comparison now reject empty historical evidence. Receipts are accepted only within one hour; missing outputs, future timestamps, stale evidence, duplicate JSON keys, non-Delta/replaced source tables or reused source UUIDs fail closed. Format1 receipts must be regenerated; editing their format number does not satisfy the new contract. A failed parity/identity check has explicit `verification_status=FAIL` and a nonzero exit; it cannot prepare a migration. Snapshot drift aborts without writing a receipt. Receipt output is a new owner-only file.

The verifier compares all Silver outputs including quarantine and rejection evidence, all five Gold outputs, and the normalized timestamp endpoints of CDC. It excludes only the command center's refresh timestamp. A mismatch in a time-relative Gold field requires investigation before switching the consumer. Keep verified immutable-manifest intake and stable event IDs and event times as release preconditions. A one-day streaming watermark cannot enforce permanent ID uniqueness if producers reuse IDs or change their original event times. The [Spark API contract](https://spark.apache.org/docs/3.5.8/api/python/reference/pyspark.sql/api/pyspark.sql.DataFrame.dropDuplicatesWithinWatermark.html) limits the duplicate guarantee to the documented event-time horizon.

Use the read-only preparation command during a maintenance window after the existing bound daily job is paused and idle:

```bash
python scripts/prepare_bounded_state_cutover.py \
  --warehouse-id YOUR_EXISTING_WAREHOUSE_ID \
  --job-id 484367296292508 \
  --first-verification first-verification.json \
  --second-verification second-verification.json \
  --output bounded-state-cutover.json
```

The command is restricted to the existing bound `ci` job `484367296292508`. Its readback must confirm all seven task identities and the original 02:00 UTC schedule in the separately approved paused state. The `refresh_lakehouse` task must still target legacy pipeline `dde7c33b-8715-4666-8f6b-ad2af0848966` with `full_refresh=false`; the candidate must have a different pipeline identity. The actual `create_presentation_views` task must use the reviewed notebook and matching catalog, producer schema, Silver schema and Gold schema. Missing parameters, conflicting/duplicate job-level overrides and a misrouted `--gold-schema` fail before artifact output. A syntactically valid schema name alone does not establish project ownership.

Preparation rechecks source UUIDs/versions, both triggered idle pipeline specifications/updates, the paused idle job and its complete settings digest. It captures each of twelve consumers' object IDs, owners, direct grants, columns and exact original definitions, then prepares `ALTER VIEW` statements and inverse statements. Before output it rereads all consumers and frozen inputs and aborts on drift. The new owner-only artifact contains both full verification receipts and a canonical SHA-256 integrity checksum. It may contain principal names; keep it private. Each input receipt is limited to 64 KiB; the offline plan reader is limited to 1 MiB. Duplicate JSON keys are rejected in both.

Verify the prepared artifact locally without a Databricks connection:

```bash
python scripts/prepare_bounded_state_cutover.py --verify-plan bounded-state-cutover.json
```

This checks freshness, checksum, both complete receipts, source and route identities, all twelve exact apply/inverse definitions and reverse rollback order. Changing only the checksum cannot make invalid SQL routes or an incomplete inventory valid. A checksum is not a signature, permission grant, writer lock or deployment authorization. Re-read live identities, permissions, definitions and source snapshots immediately before any separately approved DDL. Stop on any drift.

The generated artifact is preparation, not completed migration evidence. A sequence of view statements is not atomic. Validate identity, owner, grants, schemas and results after each change and restore the original definitions if any check fails. Before resuming the bound `ci` job, coordinate a persistent candidate update after every Bronze append and persistent consumer routing: the current presentation task otherwise recreates its configured legacy routes. Keep the original producer/checkpoints operational for rollback. No source code change or offline fixture in this release proves those live steps succeeded.

On December 10, 2026 UTC, a managed candidate ran twice against unchanged Bronze versions and matched all eleven published outputs both times, including 2,710 Patient 360 rows, 4,910 training rows and 10,084 canonical location intervals. The verifier found zero duplicate event IDs in all four Bronze snapshots. Native Lakeflow stream metrics measured 37,756 evicted keys and 5,513 retained keys across the four bounded operators. Each of the five isolated Gold consumer views switched and rolled back with identical data, owner, object ID and grants. The pilot pipeline, schema and notebooks were removed. The disposable Spark checkpoint experiment rejected the in-place operator switch with `StateSchemaNotCompatible`. The original checkpoint then consumed the same input successfully. A separate bounded-checkpoint restart accepted a nullable payload column and kept prior output rows readable with null in the new field.

Keep the original managed producers, checkpoints and consumer definitions throughout rehearsal. Capture current view definitions, owner and grants before a proposed switch. Verify equivalent source snapshots and consistent schemas, then exercise `ALTER VIEW` on an isolated consumer and restore the exact captured definition. Changes to several independent views require a maintenance window because a sequence of DDL statements does not guarantee an atomic release. Coordinate a persistent candidate lifecycle and verify the candidate's ongoing input and access before routing any production consumer to it.

For a consumer rollback, use ALTER VIEW on the same Silver presentation object and restore the captured definition selecting from the legacy managed location table. An isolated route change and rollback preserved the object ID and grants and restored the prior 9,677-row result. Internal managed state migration remains a separate cutover because the two stateful layouts are incompatible.

## Explicit late-event recovery policy

The one-day event-time watermark in the isolated bounded profile is a state-retention horizon, not a promise that an event arriving 24 hours late will be accepted. Bronze is the authoritative retained input. Treat a plausible, valid keyed Bronze event absent from the matching Silver snapshot as a reconciliation exception; distinguish expected quality rejects and duplicate identities from genuinely missing late events. Current operational ADT reconciliation already reads canonical Bronze independently of streaming SCD2 state. Never assume that this recovers all Silver, historical, or training outputs.

When reconciliation detects a genuine late event, use a separately approved window to freeze writers, capture the four Bronze UUIDs/versions and existing consumer definitions, and run the documented fresh isolated v2 candidate against retained Bronze history with original ingestion timestamps. Reconcile all payloads in both directions and compare deterministic ADT transitions, occupancy and scoring inputs. A recovered event can make the candidate intentionally different from legacy output: record its immutable event/patient/encounter/time identity, source version and exact downstream differences in a private operator review. The existing strict verifier must continue to fail on those differences until an explicit historical reconciliation decision is approved. Do not relabel candidate-only rows as parity, discard them, or weaken equality to obtain a success receipt.

The current local fixture demonstrates this boundary: a plausible old event and an old duplicate arriving after watermark advance are both dropped; chronological replay into a fresh disposable v2 checkpoint recovers the genuine event and produces one candidate-only row. Reusing an earlier event ID with a newer beyond-window timestamp emits twice under bounded state versus once under legacy; the complete retained-Bronze payload-conflict check reports one conflict and rejects it. Producer IDs and original event times must remain immutable. If any check fails, keep the original pipeline/checkpoint and investigate; do not reset state, delete landing files or rewrite frozen forecast observations. Monitor unresolved late-event exceptions before any retention proposal. Native late-history acceptance for the current source is still unverified.

### Reproduce the available offline evidence

With PySpark 3.5.8 and an installed Java runtime, these commands use generated data and fresh temporary local checkpoints only. Evidence files must not already exist:

```bash
SPARK_LOCAL_IP=127.0.0.1 python tests/integration/check_stream_checkpoint_compatibility.py --evidence-json checkpoint-evidence.json
SPARK_LOCAL_IP=127.0.0.1 python tests/integration/check_bounded_state_downstream.py --evidence-json downstream-evidence.json
python -m unittest discover -s tests -p 'test_bounded_state*.py' -v
```

The checkpoint fixture measures three retained/zero evicted keys for legacy versus one/two for isolated v2 at its recorded watermark advance; measured local state memory was 1,184 and 1,136 bytes. These small fixture values are not native cost forecasts. The downstream fixture runs two updates at each of four checkpoints per profile against equivalent generated inputs and checks exact schemas and row multisets for eleven Silver/Gold outputs and canonical ADT intervals. It tests returning encounters, a late transfer, equal-time discharge precedence, replay suppression, rejected input and revised vital history. Patient 360 has two patients and ML input has three encounters; existing consumption-contract tests cover dashboard/Genie definitions. Native AUTO CDC, actual model fitting/registry, published dashboard/Genie answers, effective permissions and workspace resource usage remain separate acceptance requirements.

Silver filters null, empty, and space-only event identities before the existing watermark and deduplication operators. Triage quarantine uses the same identity checks, including missing encounter IDs. A disposable checkpoint replay verifies that an existing legacy checkpoint resumes with the stateless predicate. Preserve the managed checkpoint.

Migration comparisons accept only a single complete inline SQL chunk with exact manifest row counts, no continuation, and an explicit untruncated status. Missing or inconsistent metadata leaves the comparison uncertified.

Weekly maintenance first reads the physical Delta UUID of every configured table and rejects duplicate identities. It checks the corresponding UUID again immediately before each OPTIMIZE or VACUUM and rechecks the file threshold for compaction. These reads detect changes between checks; they do not lock the catalog name. With consumer retention unverified, the job skips all VACUUM-only event-log and file-state queries.

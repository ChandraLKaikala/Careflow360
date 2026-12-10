# Recover a CareFlow360 replay

The scheduled CareFlow360 job allows one active run. Use **Repair run** on the original failed run so the generator receives the original `run_id`. Keep the job serialized with any manual generation or pipeline refresh.

| State | Evidence | Recovery |
| --- | --- | --- |
| Staging | Staged files exist without `prepared.json` and no landing files belong to this run. | The generator regenerates that run's staging on repair. |
| Prepared or partially published | `_staging/<run_id>/prepared.json` exists. It records exact batch paths and checksums across the four streams. | Repair the original run. The generator verifies the original inventory and publishes only missing files. New replays wait for this repair. |
| Committed | `manifests/<run_id>.json` exists. | The generator restores the original run and patient-count task values from the immutable manifest. |
| Legacy interruption | Landing files exist and neither marker exists. | Investigate the original run, landing contents, and pipeline update history before repairing. Preserve the files and checkpoints. The generator stops because it cannot verify the original inventory. |

A checksum or inventory error requires investigation. Preserve the staged and published files and check what Lakeflow has already consumed. If later data has advanced the event-time watermark, compare all four Bronze and Silver run counts and review late-event metrics before deciding how to recover. The job's final validation compares all layer counts with the manifest. The mutable latest-manifest file is for browsing.

## Static policy chunks

The first run creates the Delta table through SQL with Change Data Feed enabled, then appends the synthetic policy chunks. Repairs preserve the table identity and merge source rows that changed.

## Delta maintenance

The final job task inspects the 12 owned Delta tables on Sunday UTC by default. Set `maintenance_day_utc` to a weekday from 0 (Monday) through 6 (Sunday) on an equivalent controlled run if a different window is needed. It reads file counts with `DESCRIBE DETAIL` and compacts tables with at least 32 files.

The task allows `VACUUM RETAIN 168 HOURS` only when the latest Lakeflow update completed within 36 hours and the preceding completed update was less than 168 hours earlier. Missing or unreadable progress skips VACUUM. The event-log check measures update continuity, so review flow errors, input backlog, and consumer retention requirements before any exceptional maintenance. Use the [read-only SQL inspection file](../sql/maintenance.sql) to check table metadata. Keep checkpoints and existing streaming operators during routine recovery.

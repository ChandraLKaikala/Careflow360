"""Publish validated public Parquet batches to an incremental Delta history table."""

from datetime import datetime, timedelta, timezone
import hashlib
import json
import os
import re
import stat
import tempfile
import sys
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, build_opener

if __package__:
    from . import history, refresh
else:
    import history
    import refresh


MAX_BYTES = 200 * 1024 * 1024
MAX_ROWS = 5_000_000
VOLUME = "history_ingress"
TABLE = "observations"
MARKER = "Public history v1"
IDENTIFIER = re.compile(r"[a-z][a-z0-9_]{0,62}")


def identifier(value):
    if not IDENTIFIER.fullmatch(value):
        raise ValueError("Unexpected public history identifier")
    return value


def sql_contract():
    columns = tuple(map(identifier, history.COLUMNS))
    primary_key = identifier(history.PRIMARY_KEY)
    if (primary_key not in columns or len(set(columns)) != len(columns)
            or {"history_id", "ingested_at", "source_revision"} & set(columns)):
        raise ValueError("Invalid public history column contract")
    return columns, primary_key


def parquet_digest(data, *, snapshot=None):
    before = os.fstat(data.fileno())
    if not stat.S_ISREG(before.st_mode) or not 12 <= before.st_size <= MAX_BYTES:
        raise ValueError("Public Parquet batch is missing or oversized")
    if data.read(4) != b"PAR1":
        raise ValueError("Expected a Parquet file")
    data.seek(-4, os.SEEK_END)
    if data.read(4) != b"PAR1":
        raise ValueError("Incomplete Parquet file")
    data.seek(0)
    digest = hashlib.sha256()
    remaining = before.st_size
    while remaining:
        chunk = data.read(min(1024 * 1024, remaining))
        if not chunk:
            raise ValueError("Public Parquet batch changed before hashing")
        digest.update(chunk)
        if snapshot is not None:
            snapshot.write(chunk)
        remaining -= len(chunk)
    after = os.fstat(data.fileno())
    if (data.read(1)
            or (before.st_size, before.st_mtime_ns, before.st_ctime_ns)
                != (after.st_size, after.st_mtime_ns, after.st_ctime_ns)):
        raise ValueError("Public Parquet batch changed during hashing")
    data.seek(0)
    return digest.hexdigest(), before.st_size


def file_digest(path):
    with refresh.open_staged(path) as data:
        return parquet_digest(data)[0]


def files_request(method, remote, local=None, *, expected_digest=None):
    host = os.getenv("DATABRICKS_HOST", "").rstrip("/")
    token = os.getenv("DATABRICKS_TOKEN")
    if host != refresh.WORKSPACE or not token:
        raise ValueError("Expected the authorized workspace credentials")
    target = host + "/api/2.0/fs/files" + remote
    headers = {"Authorization": "Bearer " + token}
    opener = build_opener(refresh.NoRedirect())
    if local is None:
        with opener.open(Request(target, method=method, headers=headers), timeout=45):
            return
    # Stream only the bytes actually hashed. The shared scratch path can
    # change after verification while the HTTP transport reads the body.
    with refresh.open_staged(local) as data, tempfile.TemporaryFile() as payload:
        actual_digest, size = parquet_digest(data, snapshot=payload)
        payload.seek(0)
        if actual_digest != expected_digest:
            raise ValueError("Public Parquet digest changed before upload")
        headers.update({"Content-Type": "application/octet-stream", "Content-Length": str(size)})
        with opener.open(Request(target, method=method, headers=headers, data=payload), timeout=90):
            return


def comparable_columns(columns, primary_key):
    metadata = set(getattr(history, "METADATA_COLUMNS", ()))
    comparable = tuple(name for name in columns if name != primary_key and name not in metadata)
    if not comparable or primary_key in metadata or not metadata <= set(columns):
        raise ValueError("Invalid history metadata contract")
    return comparable


def differences(columns):
    return " OR ".join(f"NOT (dst.{name} <=> src.{name})" for name in columns)


def merge_sql(table, staging, columns, primary_key):
    fields = (*columns, "history_id", "ingested_at", "source_revision")
    comparable = comparable_columns(columns, primary_key)
    changed = differences(comparable)
    updates = ", ".join(f"dst.{name} = src.{name}" for name in fields if name != primary_key)
    return f"""
MERGE INTO {table} dst USING (
    SELECT {', '.join(columns)}, :digest AS history_id,
           current_timestamp() AS ingested_at, :revision AS source_revision
    FROM {staging}
) src
ON dst.{primary_key} = src.{primary_key}
WHEN MATCHED AND ({changed}) THEN UPDATE SET {updates}
WHEN NOT MATCHED THEN INSERT ({', '.join(fields)})
    VALUES ({', '.join('src.' + name for name in fields)})
"""


def history_preflight(table, staging, primary_key):
    # Both vintages are complete snapshots. A missing old key needs review,
    # never an implicit deletion or a stale row surviving a successful refresh.
    return f"""SELECT count(*), count(DISTINCT src.{primary_key})
FROM {staging} src
FULL OUTER JOIN {table} dst ON src.{primary_key} = dst.{primary_key}"""


def history_row_integrity_sql(staging, metric_columns):
    """Reconcile each staged row to the reviewed meaning of its key and attribution."""
    geography = {
        "national": ["USA"],
        "region": sorted(history._REGIONS),
        "state_or_territory": sorted(history._STATE_AND_NATIONAL - {"USA"}),
    }
    allowed_geography = " OR ".join(
        f"(jurisdiction_level = '{level}' AND jurisdiction IN ({', '.join(repr(code) for code in codes)}))"
        for level, codes in geography.items()
    )
    allowed_attribution = " OR ".join(
        f"(report_vintage = '{vintage}' AND source_dataset_id = '{dataset}' "
        f"AND source_url = 'https://{history.HOST}/resource/{dataset}.json')"
        for vintage, dataset in history._DATASETS.items()
    )
    nonnegative = " AND ".join(f"coalesce({identifier(name)} >= 0, true)" for name in metric_columns)
    percentage_columns = [name for name in metric_columns if name.endswith("_pct")]
    over_limit = " OR ".join(f"coalesce({identifier(name)} > 100, false)" for name in percentage_columns)
    return f"""SELECT COUNT(*) FROM {staging}
WHERE NOT coalesce(
    week_ending >= DATE '2024-11-09' AND weekday(week_ending) = 5 AND week_ending < CURRENT_DATE
    AND ({nonnegative})
    AND occupancy_observation_date = date_sub(week_ending, 3)
    AND ({allowed_geography})
    AND ({allowed_attribution})
    AND source_key = concat_ws('|', report_vintage, CAST(week_ending AS STRING), jurisdiction)
    AND has_out_of_range_percentage IS NOT NULL
    AND (has_out_of_range_percentage OR NOT ({over_limit})), false)
"""


def check_batch(rows, started_at):
    if type(rows) is not int or not 0 < rows <= MAX_ROWS:
        raise ValueError("Invalid history source row count")
    started = refresh.utc_timestamp(started_at)
    now = datetime.now(timezone.utc)
    if started.utcoffset() != timedelta(0) or not now - timedelta(minutes=30) <= started <= now:
        raise ValueError("Stale or future history fetch")


def publish(path, revision, expected_digest, expected_rows, started_at):
    check_batch(expected_rows, started_at)
    columns, primary_key = sql_contract()
    if not re.fullmatch(r"[0-9a-f]{40}", revision) or file_digest(path) != expected_digest:
        raise ValueError("Staged history file did not match the protected revision or digest")
    comparable = comparable_columns(columns, primary_key)
    attempt = os.environ["GITHUB_RUN_ID"] + "-" + os.environ["GITHUB_RUN_ATTEMPT"]
    if not re.fullmatch(r"[1-9][0-9]{0,19}-[1-9][0-9]{0,11}", attempt):
        raise ValueError("Unexpected GitHub run attempt")
    sql = refresh.statement
    schema = refresh.SCHEMA + "_history"
    catalog, namespace = map(identifier, schema.split("."))
    sql(f"CREATE SCHEMA IF NOT EXISTS {schema} COMMENT '{MARKER}'")
    owner = sql(
        f"SELECT comment FROM {catalog}.information_schema.schemata WHERE schema_name = :name",
        {"name": namespace},
    )
    if owner != [[MARKER]]:
        raise ValueError("Public schema does not have the expected ownership marker")

    table = f"{schema}.{TABLE}"
    volume = f"{schema}.{VOLUME}"
    sql(f"CREATE VOLUME IF NOT EXISTS {volume} COMMENT '{MARKER}'")
    volume_info = sql(
        f"SELECT comment, volume_type FROM {catalog}.information_schema.volumes "
        "WHERE volume_schema = :schema AND volume_name = :name",
        {"schema": namespace, "name": VOLUME},
    )
    if volume_info != [[MARKER, "MANAGED"]]:
        raise ValueError("Unrecognized public history ingress volume")
    table_info = sql(
        f"SELECT comment, data_source_format, table_type FROM {catalog}.information_schema.tables "
        "WHERE table_schema = :schema AND table_name = :name",
        {"schema": namespace, "name": TABLE},
    )
    if table_info and table_info != [[MARKER, "DELTA", "MANAGED"]]:
        raise ValueError("Unrecognized public history table")

    # Unique per workflow attempt. Avoid reuse after a partial or unacknowledged upload.
    remote = f"/Volumes/{catalog}/{namespace}/{VOLUME}/{attempt}-{expected_digest}.parquet"
    staging = f"read_files('{remote}', format => 'parquet')"
    files_request("PUT", remote, path, expected_digest=expected_digest)
    result = sql(f"""SELECT count(*), count(DISTINCT {primary_key}),
min(length(trim(CAST({primary_key} AS STRING)))),
count_if(CAST({primary_key} AS STRING) <> trim(CAST({primary_key} AS STRING)))
FROM {staging}""")
    if (len(result) != 1 or len(result[0]) != 4
            or any(not isinstance(cell, str) or not re.fullmatch(r"0|[1-9][0-9]{0,8}", cell)
                   for cell in result[0])
            or not 0 < int(result[0][0]) <= MAX_ROWS or result[0][0] != result[0][1]
            or int(result[0][2]) < 1 or result[0][3] != "0"):
        raise ValueError("History batch keys are missing, duplicated, noncanonical or oversized")
    if result[0][0] != str(expected_rows):
        raise ValueError("Staged history row count differs from source")
    if sql(history_row_integrity_sql(staging, tuple(history.source._FIELDS))) != [["0"]]:
        raise ValueError("History batch includes inconsistent CDC row attribution or observations")
    if table_info:
        matches = sql(history_preflight(table, staging, primary_key))
        if matches != [[result[0][0], result[0][0]]]:
            raise ValueError("Public history preflight found duplicate existing history keys or missing source keys")
    else:
        sql(f"""CREATE TABLE {table} USING DELTA COMMENT '{MARKER}' AS
SELECT {', '.join(columns)}, CAST(NULL AS STRING) AS history_id,
       CAST(NULL AS TIMESTAMP) AS ingested_at, CAST(NULL AS STRING) AS source_revision
FROM {staging} WHERE FALSE""")
    check_batch(expected_rows, started_at)
    sql(merge_sql(table, staging, columns, primary_key),
        {"digest": expected_digest, "revision": revision})
    changed = differences(comparable)
    checks = sql(f"""SELECT count(*), count(DISTINCT src.{primary_key}),
count_if(dst.{primary_key} IS NULL OR ({changed}))
FROM {staging} src
FULL OUTER JOIN {table} dst ON src.{primary_key} = dst.{primary_key}""")
    if checks != [[result[0][0], result[0][0], "0"]]:
        raise ValueError("History readback found differences")
    files_request("DELETE", remote)
    print(table, "reconciled", result[0][0], "source rows", flush=True)


def unique_receipt_fields(pairs):
    fields = {}
    for key, value in pairs:
        if key in fields:
            raise ValueError("Duplicate public history receipt field")
        fields[key] = value
    return fields


def main(command):
    path = Path(os.environ["RUNNER_TEMP"]) / "public-history.parquet"
    receipt = path.with_suffix(".json")
    revision = os.environ["GITHUB_SHA"]
    if not re.fullmatch(r"[0-9a-f]{40}", revision) or os.environ["GITHUB_REF"] != "refs/heads/main":
        raise ValueError("Unexpected public history revision or branch")
    if command == "fetch":
        if any(p.exists() or p.is_symlink() for p in (path, receipt)):
            raise ValueError("Public history scratch file already exists")
        started_at = datetime.now(timezone.utc).isoformat()
        rows = history.build(path)["rows"]
        check_batch(rows, started_at)
        data = json.dumps({"revision": revision, "digest": file_digest(path),
                           "rows": rows, "started_at": started_at}).encode()
        with receipt.open("xb") as stream:
            stream.write(data)
        refresh.record_fetch(data)
        print("Validated source batch rows", rows, flush=True)
    elif command == "publish":
        with refresh.open_staged(receipt) as stream:
            raw_manifest = stream.read(513)
        if len(raw_manifest) > 512:
            raise ValueError("Unverified public history manifest")
        manifest = json.loads(raw_manifest, object_pairs_hook=unique_receipt_fields)
        if (not isinstance(manifest, dict) or set(manifest) != {"revision", "digest", "rows", "started_at"}
                or manifest["revision"] != revision or not isinstance(manifest["digest"], str)
                or not re.fullmatch(r"[0-9a-f]{64}", manifest["digest"])):
            raise ValueError("Unverified public history manifest")
        refresh.verify_fetch(raw_manifest, "CDC_HISTORY_DIGEST")
        publish(path, revision, manifest["digest"], manifest["rows"], manifest["started_at"])
    else:
        raise ValueError("Expected fetch or publish")


if __name__ == "__main__":
    try:
        main(sys.argv[1])
    except HTTPError as error:
        sys.exit(f"Public history request returned HTTP {error.code}")
    except (KeyError, OSError, ValueError, TypeError, IndexError, RuntimeError) as error:
        sys.exit(f"Public history refresh stopped ({type(error).__name__})")

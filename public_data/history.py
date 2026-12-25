"""Build the full comparable CDC NHSN hospital history as typed Parquet."""

from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
import re
from urllib.parse import urlencode

if __package__:
    from . import source
    from .refresh import fetch
else:
    import source
    from refresh import fetch

HOST = source.HOST
PRIMARY_KEY = "source_key"
FIRST_WEEK = date(2024, 11, 9)
_DATASETS = {"revised": "ua7e-t2fy", "initial_release": "rhwp-grxi"}
_STATE_AND_NATIONAL = frozenset(source._JURISDICTIONS)
_REGIONS = frozenset(f"Region {number}" for number in range(1, 11))
_JURISDICTIONS = _STATE_AND_NATIONAL | _REGIONS
_PARTITION_WEEKS = 52
_WEEK = timedelta(weeks=1)
_SCHEMA = {
    PRIMARY_KEY: "VARCHAR NOT NULL PRIMARY KEY",
    "report_vintage": "VARCHAR NOT NULL",
    "source_dataset_id": "VARCHAR NOT NULL",
    "source_url": "VARCHAR NOT NULL",
    "week_ending": "DATE NOT NULL",
    "occupancy_observation_date": "DATE NOT NULL",
    "jurisdiction": "VARCHAR NOT NULL",
    "jurisdiction_level": "VARCHAR NOT NULL",
    "has_out_of_range_percentage": "BOOLEAN NOT NULL",
    **{field: sql_type for field, (_, sql_type) in source._FIELDS.items()},
}
COLUMNS = tuple(_SCHEMA)
DASHBOARD_SQL = """
SELECT week_ending, occupancy_observation_date, inpatient_beds, icu_beds,
       inpatient_occupancy_pct, icu_occupancy_pct, inpatient_reporting_pct, icu_reporting_pct,
       covid_admissions, influenza_admissions, rsv_admissions,
       covid_reporting_pct, influenza_reporting_pct, rsv_reporting_pct,
       has_out_of_range_percentage, source_url
FROM {history}
WHERE report_vintage = 'revised' AND jurisdiction = 'USA'
"""


def _source_version(read, dataset_id):
    metadata = read(f"https://{HOST}/api/views/{dataset_id}.json")
    revision = metadata.get("rowsUpdatedAt") if isinstance(metadata, dict) else None
    if isinstance(metadata, dict) and metadata.get("id") != dataset_id:
        raise ValueError("Unexpected CDC NHSN history metadata identity")
    if type(revision) is not int or revision < 1:
        raise ValueError(f"CDC NHSN dataset {dataset_id} did not provide its update time")
    return revision


def _date_filter(start, stop):
    return f"weekendingdate >= '{start}T00:00:00.000' AND weekendingdate < '{stop}T00:00:00.000'"


def _expected_count(read, resource, start, stop):
    query = urlencode({"$select": "count(*) AS row_count", "$where": _date_filter(start, stop)})
    payload = read(f"{resource}?{query}")
    if not isinstance(payload, list) or len(payload) != 1 or not isinstance(payload[0], dict):
        raise ValueError("CDC NHSN returned an invalid history count")
    count = payload[0].get("row_count")
    if not isinstance(count, str) or not re.fullmatch(r"0|[1-9][0-9]{0,8}", count):
        raise ValueError("CDC NHSN returned an invalid history count")
    parsed = int(count)
    if parsed > (stop - start).days // 7 * len(_JURISDICTIONS):
        raise ValueError("CDC NHSN returned an invalid history count")
    return parsed


def _page(read, resource, start, stop):
    weeks = (stop - start).days // 7
    limit = weeks * len(_JURISDICTIONS) + 1
    fields = ["weekendingdate", "jurisdiction", *(field for field, _ in source._FIELDS.values())]
    query = urlencode({
        "$select": ",".join(fields),
        "$where": _date_filter(start, stop),
        "$order": "weekendingdate ASC, jurisdiction ASC",
        "$limit": limit,
    })
    payload = read(f"{resource}?{query}")
    if not isinstance(payload, list) or len(payload) >= limit:
        raise ValueError("CDC NHSN returned a malformed or oversized history partition")
    return payload


def _week_ending(row, start, stop):
    try:
        timestamp = source.reporting_timestamp(row.get("weekendingdate"))
    except (TypeError, ValueError) as exc:
        raise ValueError("CDC NHSN returned an invalid reporting date") from exc
    week = timestamp.date()
    if timestamp.time() != time.min or timestamp.tzinfo is not None or week.weekday() != 5 or not start <= week < stop:
        raise ValueError("CDC NHSN returned an out-of-window or invalid reporting date")
    return week


def _jurisdiction_level(jurisdiction):
    if jurisdiction == "USA":
        return "national"
    if jurisdiction in _REGIONS:
        return "region"
    return "state_or_territory"


def _records(read, today, vintage, dataset_id, *, revisions=None):
    if not isinstance(vintage, str) or _DATASETS.get(vintage) != dataset_id:
        raise ValueError("Unexpected CDC history source identity")
    # All page boundaries are Saturdays. Stop at the first uncompleted Saturday.
    end = today + timedelta(days=(5 - today.weekday()) % 7)
    resource = f"https://{HOST}/resource/{dataset_id}.json"
    revision = _source_version(read, dataset_id)
    expected_count = _expected_count(read, resource, FIRST_WEEK, end)
    by_week = {}
    rows = []
    start = FIRST_WEEK
    while start < end:
        stop = min(start + _PARTITION_WEEKS * _WEEK, end)
        for row in _page(read, resource, start, stop):
            if not isinstance(row, dict):
                raise ValueError("CDC NHSN returned a malformed history row")
            week = _week_ending(row, start, stop)
            jurisdiction = row.get("jurisdiction")
            if not isinstance(jurisdiction, str) or jurisdiction not in _JURISDICTIONS:
                raise ValueError("CDC NHSN returned an unexpected history jurisdiction")
            jurisdictions = by_week.setdefault(week, set())
            if jurisdiction in jurisdictions:
                raise ValueError(f"CDC NHSN returned a duplicate {vintage} reporting key for {week}")
            jurisdictions.add(jurisdiction)
            # Preserve percentages outside 0–100 in the published record and flag them.
            values = {field: source._number(row.get(cdc_field), cdc_field, sql_type)
                      for field, (cdc_field, sql_type) in source._FIELDS.items()}
            out_of_range = any(field.endswith("_pct") and values[field] is not None
                               and Decimal(str(row[cdc_field])) > 100
                               for field, (cdc_field, _) in source._FIELDS.items())
            rows.append((f"{vintage}|{week}|{jurisdiction}", vintage, dataset_id, resource,
                         week, week - timedelta(days=3), jurisdiction, _jurisdiction_level(jurisdiction),
                         out_of_range, *values.values()))
        start = stop
    if not by_week:
        raise ValueError(f"CDC NHSN {vintage} returned an empty history")
    if len(rows) != expected_count:
        raise ValueError(f"CDC NHSN {vintage} source and collected row counts differ")
    last_week = max(by_week)
    week = FIRST_WEEK
    while week <= last_week:
        jurisdictions = by_week.get(week, set())
        valid = jurisdictions == _JURISDICTIONS or (vintage == "initial_release" and jurisdictions == _STATE_AND_NATIONAL)
        if not valid:
            raise ValueError(f"CDC NHSN {vintage} is missing expected jurisdictions for {week}")
        week += _WEEK
    if revision != _source_version(read, dataset_id):
        raise ValueError(f"CDC NHSN {vintage} changed while reading its history. Retry the ingest.")
    if revisions is not None:
        revisions[dataset_id] = revision
    return rows


def verify_revisions(read, revisions):
    for dataset_id, revision in revisions.items():
        if _source_version(read, dataset_id) != revision:
            raise ValueError(f"CDC NHSN dataset {dataset_id} changed before publication. Retry the ingest.")


def build(path):
    """Write a validated, typed Parquet artifact to the caller's destination."""
    import duckdb

    today = datetime.now(timezone.utc).date()
    revisions = {}
    rows = [row for vintage, dataset_id in _DATASETS.items()
            for row in _records(fetch, today, vintage, dataset_id, revisions=revisions)]
    verify_revisions(fetch, revisions)
    definitions = ", ".join(f"{column} {sql_type}" for column, sql_type in _SCHEMA.items())
    placeholders = ", ".join("?" for _ in COLUMNS)
    with duckdb.connect() as db:
        db.execute(f"CREATE TABLE history ({definitions})")
        db.executemany(f"INSERT INTO history VALUES ({placeholders})", rows)
        db.execute("COPY (SELECT * FROM history ORDER BY source_key) TO ? (FORMAT PARQUET, COMPRESSION ZSTD)", [str(path)])
    return {"rows": len(rows)}

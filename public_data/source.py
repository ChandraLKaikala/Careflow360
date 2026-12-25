"""CDC NHSN weekly hospital capacity and admissions by jurisdiction."""

from datetime import date, datetime, time, timedelta
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
import re
from urllib.parse import urlencode

HOST = "data.cdc.gov"
SOURCE_NAME = "CDC NHSN Weekly Hospital Respiratory Data Metrics by Jurisdiction"
SOURCE_URL = f"https://{HOST}/Public-Health-Surveillance/Weekly-Hospital-Respiratory-Data-HRD-Metrics-by-Ju/ua7e-t2fy/about_data"
_RESOURCE_URL = f"https://{HOST}/resource/ua7e-t2fy.json"
_JURISDICTIONS = tuple(sorted("""
    AK AL AR AS AZ CA CO CT DC DE FL GA GU HI IA ID IL IN KS KY LA MA MD ME MI MN
    MO MP MS MT NC ND NE NH NJ NM NV NY OH OK OR PA PR RI SC SD TN TX USA UT VA VI VT WA WI WV WY
""".split()))
_WEEKS = 8
_FIRST_COMPARABLE_WEEK = date(2024, 11, 9)
_ROW_LIMIT = _WEEKS * len(_JURISDICTIONS) + 1

# Map each measure to its own published reporting coverage.
_MEASURES = (
    ("inpatient_occupancy_pct", "pctinptbedsocc", "inpatient", "inpatient_occupancy_change_pp", "DECIMAL(12, 4)"),
    ("icu_occupancy_pct", "pcticubedsocc", "icu", "icu_occupancy_change_pp", "DECIMAL(12, 4)"),
    ("covid_admissions", "totalconfc19newadm", "covid", "covid_admissions_change", "BIGINT"),
    ("influenza_admissions", "totalconfflunewadm", "influenza", "influenza_admissions_change", "BIGINT"),
    ("rsv_admissions", "totalconfrsvnewadm", "rsv", "rsv_admissions_change", "BIGINT"),
)
_FIELDS = {
    "inpatient_beds": ("numinptbeds", "BIGINT"),
    "inpatient_beds_reporting_hospitals": ("numinptbedshosprep", "BIGINT"),
    "inpatient_beds_reporting_pct": ("numinptbedsperchosprep", "DECIMAL(6, 2)"),
    "icu_beds": ("numicubeds", "BIGINT"),
    "icu_beds_reporting_hospitals": ("numicubedshosprep", "BIGINT"),
    "icu_beds_reporting_pct": ("numicubedsperchosprep", "DECIMAL(6, 2)"),
}
for metric, cdc_field, group, _, sql_type in _MEASURES:
    _FIELDS[metric] = (cdc_field, sql_type)
    _FIELDS[f"{group}_reporting_hospitals"] = (f"{cdc_field}hosprep", "BIGINT")
    _FIELDS[f"{group}_reporting_pct"] = (f"{cdc_field}perchosprep", "DECIMAL(6, 2)")


def _number(value, field, sql_type):
    if value is None or value == "":
        return None
    if type(value) not in (str, int, float, Decimal) or len(str(value)) > 40:
        raise ValueError(f"CDC NHSN returned an invalid number for {field}")
    if isinstance(value, str) and not re.fullmatch(
            r"[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?", value):
        raise ValueError(f"CDC NHSN returned an invalid number for {field}")
    try:
        number = Decimal(str(value))
    except InvalidOperation as exc:
        raise ValueError(f"CDC NHSN returned an invalid number for {field}") from exc
    if not number.is_finite() or number < 0:
        raise ValueError(f"CDC NHSN returned an invalid number for {field}")
    if sql_type == "BIGINT":
        if number != number.to_integral_value() or number > 2**63 - 1:
            raise ValueError(f"CDC NHSN returned an invalid count for {field}")
        return int(number)
    precision, scale = map(int, re.fullmatch(r"DECIMAL\(([0-9]+), ([0-9]+)\)", sql_type).groups())
    limit = 10 ** (precision - scale)
    if number >= limit:
        raise ValueError(f"CDC NHSN returned an invalid percentage for {field}")
    rounded = number.quantize(Decimal(10) ** -scale, rounding=ROUND_HALF_UP)
    if rounded >= limit:
        raise ValueError(f"CDC NHSN returned an invalid percentage for {field}")
    return rounded


def _snapshot_value(value, field, sql_type):
    # Check occupancy and coverage before rounding. Otherwise an out-of-range
    # value just above 100 can become eligible for a weekly comparison.
    number = _number(value, field, sql_type)
    if field.endswith("_pct") and number is not None and Decimal(str(value)) > 100:
        return None
    return float(number) if isinstance(number, Decimal) else number


def verify_observations(rows):
    """Keep staged data within the exact reviewed projection before SQL casts."""
    expected = {"week_ending", "jurisdiction", *_FIELDS}
    for row in rows:
        if set(row) != expected:
            raise ValueError("Unexpected CDC observation fields")
        for field, (_, sql_type) in _FIELDS.items():
            value = row[field]
            if value is None:
                continue
            expected_type = int if sql_type == "BIGINT" else float
            try:
                valid = type(value) is expected_type and _snapshot_value(value, field, sql_type) == value
            except ValueError as error:
                raise ValueError("Invalid staged CDC observation") from error
            if not valid:
                raise ValueError("Invalid staged CDC observation")


def reporting_timestamp(value):
    """Parse CDC's local midnight values without accepting date-only shorthands."""
    if not isinstance(value, str) or not re.fullmatch(
            r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]{1,6})?", value):
        raise ValueError("CDC NHSN returned an invalid reporting date")
    return datetime.fromisoformat(value)


def feed(fetch, today):
    """Return at most eight completed CDC reporting weeks, including revisions."""
    earliest = max(today - timedelta(weeks=_WEEKS), _FIRST_COMPARABLE_WEEK)
    jurisdictions = ",".join(f"'{code}'" for code in _JURISDICTIONS)
    filters = (
        f"weekendingdate >= '{earliest.isoformat()}T00:00:00.000' "
        f"AND weekendingdate < '{today.isoformat()}T00:00:00.000' "
        f"AND jurisdiction IN ({jurisdictions})"
    )
    fields = ["weekendingdate", "jurisdiction", *(column for column, _ in _FIELDS.values())]
    query = urlencode({
        "$select": ",".join(fields),
        "$where": filters,
        "$order": "weekendingdate DESC, jurisdiction ASC",
        "$limit": _ROW_LIMIT,
    })
    payload = fetch(f"{_RESOURCE_URL}?{query}")
    if not isinstance(payload, list) or not payload or len(payload) >= _ROW_LIMIT:
        raise ValueError("CDC NHSN returned an empty, malformed, or oversized report")

    records = {}
    for row in payload:
        if not isinstance(row, dict):
            raise ValueError("CDC NHSN returned a malformed report row")
        jurisdiction = row.get("jurisdiction")
        if jurisdiction not in _JURISDICTIONS:
            raise ValueError("CDC NHSN returned an unexpected jurisdiction")
        try:
            timestamp = reporting_timestamp(row.get("weekendingdate"))
        except (TypeError, ValueError) as exc:
            raise ValueError("CDC NHSN returned an invalid reporting date") from exc
        week_ending = timestamp.date()
        if (timestamp.time() != time.min or timestamp.tzinfo is not None or
                week_ending.weekday() != 5 or not earliest <= week_ending < today):
            raise ValueError("CDC NHSN returned an out-of-window or invalid reporting date")

        key = (week_ending, jurisdiction)
        if key in records:
            raise ValueError("CDC NHSN returned duplicate week and jurisdiction keys")
        records[key] = {
            "week_ending": week_ending.isoformat(),
            "jurisdiction": jurisdiction,
            **{
                name: _snapshot_value(row.get(cdc_field), name, sql_type)
                for name, (cdc_field, sql_type) in _FIELDS.items()
            },
        }

    latest_week = max(week for week, _ in records)
    if (latest_week, "USA") not in records:
        raise ValueError("CDC NHSN returned no national row for the latest week")
    return [records[key] for key in sorted(records)]


def verify_window(rows, today):
    """Check coverage through the latest available Saturday, allowing publication lag."""
    first = max(today - timedelta(weeks=_WEEKS), _FIRST_COMPARABLE_WEEK)
    first += timedelta(days=(5 - first.weekday()) % 7)
    if not isinstance(rows, list) or not rows:
        raise ValueError("Incomplete or inconsistent CDC reporting window")
    keys = set()
    for row in rows:
        if (not isinstance(row, dict) or not isinstance(row.get("week_ending"), str)
                or not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", row["week_ending"])
                or not isinstance(row.get("jurisdiction"), str)
                or row["jurisdiction"] not in _JURISDICTIONS):
            raise ValueError("Incomplete or inconsistent CDC reporting window")
        try:
            week = date.fromisoformat(row["week_ending"])
        except ValueError as error:
            raise ValueError("Incomplete or inconsistent CDC reporting window") from error
        keys.add((week, row["jurisdiction"]))
    latest = max(week for week, _ in keys)
    expected = {(first + timedelta(weeks=n), code)
                for n in range(_WEEKS) if first + timedelta(weeks=n) <= latest
                for code in _JURISDICTIONS}
    if latest >= today or len(keys) != len(rows) or keys != expected:
        raise ValueError("Incomplete or inconsistent CDC reporting window")


_TYPED_FIELDS = ",\n       ".join(
    f"TRY_CAST(GET_JSON_OBJECT(record_json, '$.{column}') AS {sql_type}) AS {column}"
    for column, (_, sql_type) in _FIELDS.items()
)
SILVER_SQL = f"""
SELECT TRY_CAST(GET_JSON_OBJECT(b.record_json, '$.week_ending') AS DATE) AS week_ending,
       GET_JSON_OBJECT(b.record_json, '$.jurisdiction') AS jurisdiction,
       {_TYPED_FIELDS},
       b.observed_at, b.snapshot_id, b.source_name, b.source_url
FROM {{bronze}} b
"""

_CHANGES = []
for metric, _, group, change, sql_type in _MEASURES:
    valid_coverage = (
        f"curr.{group}_reporting_hospitals > 0\n"
        f"            AND curr.{group}_reporting_hospitals = prev.{group}_reporting_hospitals\n"
        f"            AND curr.{group}_reporting_pct > 0\n"
        f"            AND curr.{group}_reporting_pct = prev.{group}_reporting_pct"
    )
    if sql_type != "BIGINT":
        valid_coverage += (
            f"\n            AND curr.{metric} BETWEEN 0 AND 100"
            f"\n            AND prev.{metric} BETWEEN 0 AND 100"
        )
    _CHANGES.append(f"""CASE WHEN {valid_coverage}
            THEN curr.{metric} - prev.{metric} END AS {change}""")

_CHANGES_SQL = ",\n       ".join(_CHANGES)
_METRICS_SQL = ",\n       ".join(f"curr.{name}" for name in _FIELDS)
GOLD_SQL = f"""
WITH latest_week AS (
    SELECT MAX(week_ending) AS week_ending
    FROM {{silver}}
)
SELECT curr.jurisdiction,
       CASE WHEN curr.jurisdiction = 'USA' THEN 'national' ELSE 'state_or_territory' END AS jurisdiction_level,
       curr.week_ending,
       DATE_SUB(curr.week_ending, 3) AS occupancy_observation_date,
       prev.week_ending AS previous_week_ending,
       curr.observed_at,
       DATEDIFF(CURRENT_DATE(), curr.week_ending) AS data_lag_days,
       curr.source_name,
       curr.source_url,
       {_METRICS_SQL},
       {_CHANGES_SQL}
FROM {{silver}} curr
JOIN latest_week latest ON curr.week_ending = latest.week_ending
LEFT JOIN {{silver}} prev
  ON prev.jurisdiction = curr.jurisdiction
 AND prev.week_ending = DATE_SUB(curr.week_ending, 7)
"""

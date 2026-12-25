"""Validated configuration and bounded read-only SQL for the demo dashboard.

This module has no Flask or Databricks dependencies so it can be tested
offline. Only aggregate synthetic data is supported.
"""
from __future__ import annotations

from dataclasses import dataclass
import re
from typing import Mapping
from urllib.parse import urlsplit


_SAFE_TABLE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z_][A-Za-z0-9_]*){2}\Z")
_SAFE_WAREHOUSE = re.compile(r"[A-Za-z0-9_-]{1,128}\Z")


@dataclass(frozen=True)
class AppSettings:
    warehouse_id: str
    command_center_table: str
    patient_360_table: str
    alerts_table: str
    flow_table: str

    @classmethod
    def from_env(cls, env: Mapping[str, str]) -> "AppSettings":
        names = (
            "DATABRICKS_WAREHOUSE_ID",
            "COMMAND_CENTER_TABLE",
            "PATIENT_360_TABLE",
            "ALERTS_TABLE",
            "FLOW_TABLE",
        )
        missing = [name for name in names
                   if not isinstance(env.get(name), str) or not env[name].strip()]
        if missing:
            raise ValueError(f"Missing app resource bindings: {', '.join(missing)}")
        warehouse_id = env["DATABRICKS_WAREHOUSE_ID"].strip()
        if not _SAFE_WAREHOUSE.fullmatch(warehouse_id):
            raise ValueError("Invalid SQL warehouse ID")
        tables = [env[name].strip() for name in names[1:]]
        if not all(_SAFE_TABLE.fullmatch(table) for table in tables):
            raise ValueError("Expected safe three-part Unity Catalog table names")
        parts = [table.lower().split(".") for table in tables]
        expected = ("hospital_command_center", "patient_360", "live_alerts", "department_hourly")
        actual = tuple(part[2] for part in parts)
        if (len({tuple(part[:2]) for part in parts}) != 1
                or actual not in (expected, tuple("gold_" + name for name in expected))):
            raise ValueError("Expected one consistent CareFlow Gold resource set")
        return cls(warehouse_id, *tables)


def warehouse_hostname(host: str) -> str:
    """Derive the SQL hostname from a plain Databricks HTTPS workspace URL."""
    if not isinstance(host, str) or not host or any(ord(c) <= 32 or ord(c) == 127 for c in host):
        raise ValueError("Expected a plain HTTPS Databricks workspace URL")
    # SDK-compatible bare workspace names still use HTTPS exclusively.
    if re.fullmatch(r"[a-zA-Z0-9-]+\.cloud\.databricks\.com", host):
        host = "https://" + host
    parsed = urlsplit(host)
    try:
        port = parsed.port
    except ValueError as exc:
        raise ValueError("Invalid Databricks host") from exc
    if (
        parsed.scheme != "https"
        or not parsed.hostname
        or parsed.username is not None
        or parsed.password is not None
        or port not in (None, 443)
        or parsed.netloc.endswith(":")
        or parsed.path not in ("", "/")
        or "?" in host
        or "#" in host
    ):
        raise ValueError("Expected a plain HTTPS Databricks workspace URL")
    hostname = parsed.hostname
    # App service-principal credentials must never be forwarded to an arbitrary
    # HTTPS endpoint. Free Edition uses the Databricks cloud workspace domain.
    if not re.fullmatch(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.cloud\.databricks\.com", hostname):
        raise ValueError("Expected a Databricks Free Edition workspace hostname")
    return hostname


@dataclass(frozen=True)
class DashboardQueries:
    kpi: str
    census: str
    alerts: str
    flow: str


def build_queries(
    settings: AppSettings, *, lookback_days: int = 7, row_limit: int = 100
) -> DashboardQueries:
    """Return read-only aggregate SQL with bounded result sets/time windows."""
    # Direct dataclass construction must obey the same rules as environment bindings.
    settings = AppSettings.from_env({
        "DATABRICKS_WAREHOUSE_ID": settings.warehouse_id,
        "COMMAND_CENTER_TABLE": settings.command_center_table,
        "PATIENT_360_TABLE": settings.patient_360_table,
        "ALERTS_TABLE": settings.alerts_table,
        "FLOW_TABLE": settings.flow_table,
    })
    if type(lookback_days) is not int or not 1 <= lookback_days <= 30:
        raise ValueError("lookback_days must be an integer from 1 to 30")
    if type(row_limit) is not int or not 1 <= row_limit <= 500:
        raise ValueError("row_limit must be an integer from 1 to 500")

    # Spark TRIM removes ASCII spaces only. Reject rather than silently
    # admitting padded keys, and detect collisions across the full census.
    def clean(column):
        return rf"regexp_replace({column}, r'(?U)^[\s\x1c-\x1f]+|[\s\x1c-\x1f]+\z', '')"

    return DashboardQueries(
        kpi=f"""
            SELECT active_patients, ed_patients, icu_patients,
                   operational_alert_patients, snapshot_ts
            FROM {settings.command_center_table}
            WHERE snapshot_ts = (SELECT MAX(snapshot_ts) FROM {settings.command_center_table})
               OR snapshot_ts IS NULL
            LIMIT 2
        """,
        census=f"""
            WITH keyed AS (
                SELECT current_department, is_currently_admitted, patient_id,
                       COUNT(*) OVER (PARTITION BY {clean('patient_id')}) AS occurrences,
                       NULLIF({clean('patient_id')}, '') AS identity_key
                FROM {settings.patient_360_table}
            ), grouped AS (
                SELECT COALESCE(current_department, 'Unknown') AS department,
                       COUNT(*) AS patients,
                       MAX(CASE WHEN occurrences <> 1 OR identity_key IS NULL OR patient_id <> identity_key
                                THEN 1 ELSE 0 END) AS invalid
                FROM keyed
                WHERE is_currently_admitted = TRUE
                GROUP BY COALESCE(current_department, 'Unknown')
            )
            SELECT department, patients FROM (
                SELECT department, CASE WHEN invalid = 0 AND COUNT(*) OVER () <= {row_limit} THEN patients END AS patients, invalid
                FROM grouped
                UNION ALL
                SELECT NULL, NULL, 1 WHERE EXISTS (
                    SELECT 1 FROM keyed WHERE is_currently_admitted IS NULL
                )
            ) AS census
            ORDER BY invalid DESC, patients DESC, department ASC
            LIMIT {row_limit}
        """,
        alerts=f"""
            WITH keyed AS (
                SELECT event_ts, source, fall_detected, operational_alert_flag,
                       patient_id, encounter_id,
                       COUNT(*) OVER (PARTITION BY {clean('patient_id')}) AS copies
                FROM {settings.alerts_table}
                WHERE event_ts >= CURRENT_TIMESTAMP() - INTERVAL {lookback_days} DAYS
                  AND event_ts <= CURRENT_TIMESTAMP()
            )
            SELECT DATE_TRUNC('HOUR', event_ts) AS event_hour, source,
                   CASE WHEN MIN(CASE WHEN copies = 1 AND operational_alert_flag = TRUE
                                   AND patient_id = {clean('patient_id')} AND patient_id <> ''
                                   AND encounter_id = {clean('encounter_id')} AND encounter_id <> ''
                                   THEN 1 ELSE 0 END) = 1 THEN COUNT(*) END AS alert_records,
                   CASE WHEN COUNT(fall_detected) = COUNT(*)
                        THEN SUM(CASE WHEN fall_detected THEN 1 ELSE 0 END) END AS fall_records
            FROM keyed
            GROUP BY DATE_TRUNC('HOUR', event_ts), source
            ORDER BY event_hour DESC, source ASC
            LIMIT {row_limit}
        """,
        flow=f"""
            WITH department_flow AS (
                SELECT event_hour, event_type, department, COUNT(*) AS copies,
                       COUNT(event_count) AS count_present, MIN(event_count) AS event_count
                FROM {settings.flow_table}
                WHERE event_hour >= DATE_TRUNC('HOUR', CURRENT_TIMESTAMP() - INTERVAL {lookback_days} DAYS)
                  AND event_hour <= DATE_TRUNC('HOUR', CURRENT_TIMESTAMP())
                GROUP BY event_hour, event_type, department
            )
            SELECT event_hour, event_type,
                   CASE WHEN MAX(CASE WHEN copies <> 1 OR count_present <> 1 OR event_count <= 0
                              OR department IS NULL OR {clean('department')} = '' OR department <> {clean('department')}
                              OR event_type IS NULL OR event_type NOT IN ('A01_ADMIT', 'A02_TRANSFER', 'A03_DISCHARGE')
                              THEN 1 ELSE 0 END) = 0 THEN SUM(event_count) END AS events
            FROM department_flow
            GROUP BY event_hour, event_type
            ORDER BY event_hour DESC, event_type ASC
            LIMIT {row_limit}
        """,
    )

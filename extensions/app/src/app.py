"""Synthetic hospital operations command center for Databricks Apps.

Only warehouse-backed aggregate results are rendered. No patient-level records
are fetched; this demo is not clinical decision support.
"""

from __future__ import annotations

from datetime import datetime
from functools import lru_cache
import logging
from numbers import Number
import os
import re

import pandas as pd
from cachetools import TTLCache, cached
from flask import Flask, g, render_template, request, abort
from threading import RLock
from databricks import sql
from databricks.sdk.core import Config

from app_helpers import AppSettings, build_queries, warehouse_hostname


LOG = logging.getLogger(__name__)
CACHE_TTL_SECONDS = 120
LOOKBACK_DAYS = 7
ROW_LIMIT = 100

app = Flask(__name__)
# One synchronous worker owns this bounded, process-local cache.
cache = TTLCache(maxsize=32, ttl=CACHE_TTL_SECONDS)
cache_lock = RLock()

try:
    settings = AppSettings.from_env(os.environ)
    hostname = warehouse_hostname(os.environ.get("DATABRICKS_HOST", ""))
except Exception as exc:
    LOG.warning("CareFlow360 App configuration failed (%s)", type(exc).__name__)
    raise RuntimeError("App resource or authentication configuration failed") from None

queries = build_queries(settings, lookback_days=LOOKBACK_DAYS, row_limit=ROW_LIMIT)


@lru_cache(maxsize=1)
def workspace_config():
    """Discover OAuth endpoints on first use. Exceptions are never cached."""
    return Config(host=f"https://{hostname}", auth_type="oauth-m2m",
                  http_timeout_seconds=5, retry_timeout_seconds=5)


def bounded_result(cursor, limit):
    columns = [column[0] for column in (cursor.description or [])]
    if not columns or any(not isinstance(c, str) or not c.strip() for c in columns) or len(columns) != len({c.casefold() for c in columns}):
        raise RuntimeError("Unexpected dashboard result schema")
    rows = cursor.fetchmany(limit + 1)
    if len(rows) > limit or any(
            not isinstance(row, (tuple, list)) or len(row) != len(columns) for row in rows):
        raise RuntimeError("Dashboard result exceeded its bound or has an invalid row")
    # Preserve connector integers before nullable columns can force float inference.
    return pd.DataFrame([tuple(row) for row in rows], columns=columns, dtype=object)


@cached(cache, lock=cache_lock)
def query(statement: str, server_hostname: str, warehouse_id: str) -> pd.DataFrame:
    """Cache bounded result data, never SQL connections or authentication objects."""
    if g.get("auth_failed"):
        raise RuntimeError("Workspace authentication unavailable")
    try:
        cfg = workspace_config()
    except Exception:
        g.auth_failed = True
        raise
    with sql.connect(
        server_hostname=server_hostname,
        http_path=f"/sql/1.0/warehouses/{warehouse_id}",
        session_configuration={"timezone": "UTC"},
        credentials_provider=lambda: cfg.authenticate,
    ) as conn:
        with conn.cursor() as cursor:
            cursor.execute(statement)
            return bounded_result(cursor, ROW_LIMIT)


def load_section(name: str, statement: str) -> pd.DataFrame | None:
    expected = {
        "Operational snapshot": {"active_patients", "ed_patients", "icu_patients",
                                 "operational_alert_patients", "snapshot_ts"},
        "Department census": {"department", "patients"},
        "Alert activity": {"event_hour", "source", "alert_records", "fall_records"},
        "ADT patient flow": {"event_hour", "event_type", "events"},
    }
    try:
        key = (statement, hostname, settings.warehouse_id)
        frame = query(*key)
        if set(frame.columns) != expected[name]:
            # Evict only this section. Keep the other verified sections available.
            with cache_lock:
                cache.pop(query.cache_key(*key), None)
            raise RuntimeError("Unexpected aggregate dashboard schema")
        return frame
    except Exception as exc:
        LOG.warning("Failed to load dashboard section %s (%s)", name, type(exc).__name__)
        g.warnings.append(
            f"{name} is temporarily unavailable. "
            "Check the SQL warehouse and bound table permissions."
        )
        return None


def evict(*statements):
    """Retry invalid evidence on the next request, retaining independent sections."""
    with cache_lock:
        for statement in statements:
            cache.pop(query.cache_key(statement, hostname, settings.warehouse_id), None)


def patient_count(value: object) -> int | None:
    """Keep missing/invalid counts distinct from a genuine observed zero."""
    if pd.api.types.is_bool(value):
        return None
    if isinstance(value, str):
        if re.fullmatch(r"[0-9]{1,19}", value) is None:
            return None
    elif pd.api.types.is_float(value) and abs(value) >= 2**53:
        # A floating result may have silently rounded an adjacent integer.
        return None
    elif not isinstance(value, Number):
        return None
    try:
        number = int(value)
        if not isinstance(value, str) and number != value:
            return None
    except (TypeError, ValueError, OverflowError):
        return None
    return number if 0 <= number <= 2**63 - 1 else None


def count_label(value: object) -> str:
    count = patient_count(value)
    return f"{count:,}" if count is not None else "Unavailable"


def valid_chart_counts(values):
    """Unknown, negative or fractional event counts cannot become chart zeros."""
    return pd.Series(pd.array([patient_count(value) for value in values], dtype="Int64"),
                     index=values.index)


def aggregate_timestamp(value):
    """Accept datetimes and ISO timestamps; reject numeric epochs and date-only values."""
    if isinstance(value, str):
        iso_timestamp = (r"[0-9]{4}-[0-9]{2}-[0-9]{2}[T ][0-9]{2}:[0-9]{2}:[0-9]{2}"
                         r"(?:\.[0-9]{1,9})?(?:Z|[+-](?:[01][0-9]|2[0-3]):?[0-5][0-9])?")
        if re.fullmatch(iso_timestamp, value) is None:
            return pd.NaT
    elif not isinstance(value, datetime):
        return pd.NaT
    return pd.to_datetime(value, errors="coerce", utc=True)


def verified_hourly_data(data, group, count, now, subset_count=None):
    """Validate every returned row before displaying either its table or chart."""
    data = data.copy()
    hours = data["event_hour"].map(aggregate_timestamp)
    data["event_hour"] = hours
    data[count] = valid_chart_counts(data[count])
    if (hours.isna().any() or not hours.eq(hours.dt.floor("h")).all()
            or (hours > now.floor("h")).any() or (hours < now.floor("h") - pd.Timedelta(days=LOOKBACK_DAYS)).any()):
        return None
    if subset_count is not None:
        data[subset_count] = valid_chart_counts(data[subset_count])
        if data[subset_count].isna().any() or (data[subset_count] > data[count]).any():
            return None
    chart = hourly_chart_groups(data, group, count)
    return None if chart is None else (data, chart)


def verified_snapshot(data, now):
    """A current snapshot must be one unambiguous, nonfuture observation."""
    if len(data) != 1:
        raise ValueError("Expected one unambiguous operational snapshot.")
    latest = data.iloc[0]
    snapshot = aggregate_timestamp(latest.get("snapshot_ts"))
    if pd.isna(snapshot) or snapshot > now:
        raise ValueError("Operational snapshot timestamp is missing, invalid or in the future.")
    # ED and ICU are disjoint current departments. Patients with alerts can
    # belong to either, so compare alerts independently with active admissions.
    active = patient_count(latest.get("active_patients"))
    if active is not None:
        departments = [patient_count(latest.get(k)) for k in ("ed_patients", "icu_patients")]
        alerts = patient_count(latest.get("operational_alert_patients"))
        if (sum(n for n in departments if n is not None) > active
                or (alerts is not None and alerts > active)):
            raise ValueError("Operational snapshot has inconsistent patient counts. Refresh before comparing.")
    return latest, snapshot


def verified_census(data, latest):
    """Reject ambiguous patient counts and mismatched cached aggregates."""
    if (latest is None or not data["department"].map(
            lambda value: isinstance(value, str) and value.isprintable() and bool(value)
            and value == value.strip()).all() or data["department"].duplicated().any()):
        return None
    data = data.copy()
    data["patients"] = valid_chart_counts(data["patients"])
    if data["patients"].isna().any() or (data["patients"] <= 0).any():
        return None
    totals = {"active_patients": sum(map(int, data["patients"])),
              "ed_patients": sum(map(int, data.loc[data["department"] == "Emergency", "patients"])),
              "icu_patients": sum(map(int, data.loc[data["department"] == "ICU", "patients"]))}
    for name, total in totals.items():
        if patient_count(latest.get(name)) != total:
            return None
    return data


def hourly_chart_groups(data, group, count):
    keys = ["event_hour", group]
    if (data[[*keys, count]].isna().any().any()
            or not data[group].map(lambda value: isinstance(value, str) and value.isprintable()
                                   and bool(value) and value == value.strip()).all()
            or data.duplicated(keys).any()
            or (group == "event_type" and not data[group].isin(
                ("A01_ADMIT", "A02_TRANSFER", "A03_DISCHARGE")).all())):
        return None
    return data.pivot(index="event_hour", columns=group, values=count).sort_index()


def activity(name, statement, group, count, now, subset=None):
    frame = load_section(name, statement)
    if frame is None:
        return None
    if frame.empty:
        return []
    result = verified_hourly_data(frame, group, count, now, subset_count=subset)
    if result is None:
        evict(statement)
        g.warnings.append(f"{name} contains invalid or duplicate groups.")
        return None
    data, chart = result
    # Use actual elapsed hours. Never connect observations across missing hours.
    start, end = chart.index.min(), chart.index.max()
    span = max(1, (end - start).total_seconds() / 3600)
    peak = max(1, int(data[count].max()))
    series = []
    for label in chart:
        points = []
        for hour, value in chart[label].dropna().items():
            x = 10 + 480 * (hour - start).total_seconds() / 3600 / span
            y = 130 - 120 * int(value) / peak
            previous = points[-1] if points and hour - points[-1]["hour"] == pd.Timedelta(hours=1) else None
            points.append(dict(x=x, y=y, hour=hour, count=int(value), previous=previous))
        series.append((label, points))
    return dict(series=series, rows=data.itertuples(index=False, name=None),
                columns=data.columns, start=start, end=end, peak=peak)


@app.after_request
def protect(response):
    response.headers["Cache-Control"] = "no-store"
    response.headers["Content-Security-Policy"] = "default-src 'none'; style-src 'self'; form-action 'self'; base-uri 'none'"
    response.headers["X-Content-Type-Options"] = "nosniff"
    return response


@app.get("/healthz")
def liveness():
    return "OK"


@app.route("/", methods=["GET", "POST"])
def dashboard():
    if request.method == "HEAD":
        return "", 200
    if request.method == "POST":
        if request.headers.get("Sec-Fetch-Site") != "same-origin":
            abort(403)
        with cache_lock:
            cache.clear()
    g.warnings = []
    now = pd.Timestamp.now(tz="UTC")
    latest = None
    metrics = []
    snapshot = None
    kpi = load_section("Operational snapshot", queries.kpi)
    if kpi is not None and not kpi.empty:
        try:
            latest, snapshot = verified_snapshot(kpi, now)
        except ValueError as error:
            evict(queries.kpi)
            g.warnings.append(str(error))
        else:
            metrics = [(label, count_label(latest.get(key))) for key, label in (
                ("active_patients", "Active patients"), ("ed_patients", "ED patients"),
                ("icu_patients", "ICU patients"), ("operational_alert_patients", "Operational alert patients"))]
            if snapshot < now - pd.Timedelta(hours=30):
                g.warnings.append("KPI snapshot is over 30 hours old. Values may be stale.")
    elif kpi is not None:
        g.warnings.append("No operational snapshot available.")
    census = load_section("Department census", queries.census)
    if census is not None:
        census = verified_census(census, latest)
        if census is None:
            if latest is not None:
                evict(queries.kpi, queries.census)
            g.warnings.append("Department census is ambiguous or does not match the KPI snapshot.")
    alerts = activity("Alert activity", queries.alerts, "source", "alert_records", now, "fall_records")
    flow = activity("ADT patient flow", queries.flow, "event_type", "events", now)
    return render_template("dashboard.html", metrics=metrics, snapshot=snapshot, census=census,
                           alerts=alerts, flow=flow, days=LOOKBACK_DAYS, limit=ROW_LIMIT,
                           ttl=CACHE_TTL_SECONDS, refreshed=request.method == "POST")

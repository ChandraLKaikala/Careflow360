"""Synthetic hospital operations command center for Databricks Apps.

Only warehouse-backed aggregate results are rendered. No patient-level records
are fetched; this demo is not clinical decision support.
"""

from __future__ import annotations

import logging
import os

import pandas as pd
import streamlit as st
from databricks import sql
from databricks.sdk.core import Config

from app_helpers import AppSettings, build_queries, warehouse_hostname


LOG = logging.getLogger(__name__)
CACHE_TTL_SECONDS = 120
LOOKBACK_DAYS = 7
ROW_LIMIT = 100

st.set_page_config(
    page_title="CareFlow360 | Command Center",
    page_icon="🏥",
    layout="wide",
)
st.title("CareFlow360")
st.subheader("Hospital Operations Command Center")
st.caption(
    "Synthetic/public portfolio data only · Refreshed by a Databricks job, "
    "not continuous monitoring · Not clinical decision support"
)

try:
    settings = AppSettings.from_env(os.environ)
    hostname = warehouse_hostname(os.environ.get("DATABRICKS_HOST", ""))
    cfg = Config(host=f"https://{hostname}", auth_type="oauth-m2m")
except Exception as exc:
    LOG.warning("CareFlow360 App configuration failed (%s)", type(exc).__name__)
    st.error(
        "App resources or workspace authentication are not configured. "
        "Check the app bindings and service-principal permissions."
    )
    st.stop()

queries = build_queries(settings, lookback_days=LOOKBACK_DAYS, row_limit=ROW_LIMIT)


def bounded_result(cursor, limit):
    columns = [column[0] for column in (cursor.description or [])]
    if not columns or any(not isinstance(c, str) or not c.strip() for c in columns) or len(columns) != len({c.casefold() for c in columns}):
        raise RuntimeError("Unexpected dashboard result schema")
    rows = cursor.fetchmany(limit + 1)
    if len(rows) > limit or any(len(row) != len(columns) for row in rows):
        raise RuntimeError("Dashboard result exceeded its bound or has an invalid row")
    return pd.DataFrame.from_records(rows, columns=columns)


@st.cache_data(ttl=CACHE_TTL_SECONDS, max_entries=32, show_spinner=False)
def query(statement: str, server_hostname: str, warehouse_id: str) -> pd.DataFrame:
    """Cache bounded result data, never SQL connections or authentication objects."""
    with sql.connect(
        server_hostname=server_hostname,
        http_path=f"/sql/1.0/warehouses/{warehouse_id}",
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
        frame = query(statement, hostname, settings.warehouse_id)
        if set(frame.columns) != expected[name]:
            raise RuntimeError("Unexpected aggregate dashboard schema")
        return frame
    except Exception as exc:
        LOG.warning("Failed to load dashboard section %s (%s)", name, type(exc).__name__)
        st.warning(
            f"{name} is temporarily unavailable. "
            "Check the SQL warehouse and bound table permissions."
        )
        return None


def patient_count(value: object) -> int | None:
    """Keep missing/invalid counts distinct from a genuine observed zero."""
    if value is None or pd.api.types.is_bool(value):
        return None
    try:
        if pd.isna(value):
            return None
        number = int(value)
        if not isinstance(value, str) and number != value:
            return None
    except (TypeError, ValueError, OverflowError):
        return None
    return number if number >= 0 else None


def count_label(value: object) -> str:
    count = patient_count(value)
    return f"{count:,}" if count is not None else "Unavailable"


def valid_chart_counts(values):
    """Unknown, negative or fractional event counts cannot become chart zeros."""
    numeric = pd.to_numeric(values, errors="coerce")
    invalid = numeric.isna() | (numeric < 0) | (numeric % 1 != 0) | values.map(pd.api.types.is_bool)
    return numeric.mask(invalid)


top_left, top_right = st.columns([4, 1])
with top_left:
    st.caption(
        f"Recent event windows: {LOOKBACK_DAYS} days · "
        f"Up to {ROW_LIMIT} aggregated groups per section · "
        f"SQL query cache: {CACHE_TTL_SECONDS} seconds"
    )
with top_right:
    if st.button("Refresh dashboard", width="stretch"):
        query.clear()
        st.caption("Cached query results cleared.")

def verified_snapshot(data, now):
    """A current snapshot must be one unambiguous, nonfuture observation."""
    if len(data) != 1:
        raise ValueError("Expected one unambiguous operational snapshot.")
    latest = data.iloc[0]
    snapshot = pd.to_datetime(latest.get("snapshot_ts"), errors="coerce", utc=True)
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
    if latest is None or data["department"].duplicated().any() or not data["department"].map(
            lambda value: isinstance(value, str) and bool(value.strip())).all():
        return None
    data = data.copy()
    data["patients"] = valid_chart_counts(data["patients"])
    if data["patients"].isna().any() or (data["patients"] <= 0).any():
        return None
    totals = {"active_patients": data["patients"].sum(),
              "ed_patients": data.loc[data["department"] == "Emergency", "patients"].sum(),
              "icu_patients": data.loc[data["department"] == "ICU", "patients"].sum()}
    for name, total in totals.items():
        value = latest.get(name)
        if isinstance(value, str):
            if not value.isascii() or not value.isdigit() or len(value) > 19:
                return None
            value = int(value)
        if pd.api.types.is_bool(value) or pd.isna(value) or value != total:
            return None
    return data


st.subheader("Current operational snapshot")
latest = None
kpi = load_section("Operational snapshot", queries.kpi)
if kpi is not None and not kpi.empty:
    try:
        latest, snapshot = verified_snapshot(kpi, pd.Timestamp.now(tz="UTC"))
    except ValueError as error:
        st.warning(str(error))
    else:
        metrics = (
            ("active_patients", "Active patients"),
            ("ed_patients", "ED patients"),
            ("icu_patients", "ICU patients"),
            ("operational_alert_patients", "Operational alert patients"),
        )
        for col, (field, label) in zip(st.columns(4), metrics):
            with col:
                st.metric(label, count_label(latest.get(field)))
        age_hours = (pd.Timestamp.now(tz="UTC") - snapshot).total_seconds() / 3600
        st.caption(
            f"Snapshot updated: {snapshot:%Y-%m-%d %H:%M UTC} "
            f"({age_hours:.1f} hours ago)"
        )
        if age_hours > 30:
            st.warning("KPI snapshot is over 30 hours old; values may be stale.")
elif kpi is not None:
    st.info("No operational KPI snapshot has been created yet.")

st.subheader("Current department census")
census = load_section("Department census", queries.census)
if census is not None:
    census = verified_census(census, latest)
    if census is None:
        st.warning("Department census is ambiguous or does not match the KPI snapshot. Refresh before comparing.")
    elif census.empty:
        st.info("No currently admitted patients in the synthetic dataset.")
    else:
        st.bar_chart(census.set_index("department")["patients"])

def hourly_chart_groups(data, group, count):
    keys = ["event_hour", group]
    if (data[[*keys, count]].isna().any().any() or data.duplicated(keys).any()
            or not data[group].map(lambda value: isinstance(value, str) and bool(value.strip())).all()):
        return None
    return data.pivot(index="event_hour", columns=group, values=count).sort_index()


left, right = st.columns(2)
with left:
    st.subheader("Synthetic operational alerts")
    st.caption(f"Latest {ROW_LIMIT} hourly/source groups in the past {LOOKBACK_DAYS} days; gaps indicate unavailable observations.")
    alerts = load_section("Alert activity", queries.alerts)
    if alerts is not None:
        if alerts.empty:
            st.info("No synthetic alert records in the selected time window.")
        else:
            alerts = alerts.copy()
            alerts["event_hour"] = pd.to_datetime(
                alerts["event_hour"], errors="coerce", utc=True
            )
            alerts["alert_records"] = valid_chart_counts(alerts["alert_records"])
            # The query caps groups, not complete hours. Plot the returned
            # source groups separately rather than claiming complete totals.
            hourly = hourly_chart_groups(alerts, "source", "alert_records")
            if hourly is None:
                st.warning("Alert groups contain missing or duplicate values. The chart is unavailable.")
            elif not hourly.empty:
                st.line_chart(hourly)
            with st.expander("View aggregated alert records"):
                st.dataframe(alerts, width="stretch", hide_index=True)

with right:
    st.subheader("ADT patient flow")
    st.caption(f"Latest {ROW_LIMIT} hourly/event groups in the past {LOOKBACK_DAYS} days; gaps indicate unavailable observations.")
    flow = load_section("ADT patient flow", queries.flow)
    if flow is not None:
        if flow.empty:
            st.info("No ADT flow records in the selected time window.")
        else:
            flow = flow.copy()
            flow["event_hour"] = pd.to_datetime(
                flow["event_hour"], errors="coerce", utc=True
            )
            flow["events"] = valid_chart_counts(flow["events"])
            # Missing groups may have been truncated by the SQL limit.
            hourly_flow = hourly_chart_groups(flow, "event_type", "events")
            if hourly_flow is None:
                st.warning("Flow groups contain missing or duplicate values. The chart is unavailable.")
            elif not hourly_flow.empty:
                st.bar_chart(hourly_flow)
            with st.expander("View aggregated flow records"):
                st.dataframe(flow, width="stretch", hide_index=True)

st.divider()
st.caption(
    "Portfolio demonstration only. Trends reflect the latest returned aggregate "
    "groups, not an exhaustive clinical monitoring feed."
)

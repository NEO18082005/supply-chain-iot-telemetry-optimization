"""Streamlit viva dashboard for live telemetry and next-day fleet planning."""

from __future__ import annotations

import csv
import os
import sqlite3
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import streamlit as st
from streamlit_autorefresh import st_autorefresh

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

try:
    from cloud.forecast_optimizer import run_forecast_optimizer
    from cloud.mqtt_ingestor import DEFAULT_DB, init_database
except ImportError:
    from forecast_optimizer import run_forecast_optimizer
    from mqtt_ingestor import DEFAULT_DB, init_database

DB_PATH = Path(os.getenv("SUPPLYCHAIN_DB_PATH", str(DEFAULT_DB)))
DATA_DIR = DB_PATH.parent
PRIMARY_CSV = DATA_DIR / "primary_telemetry_logs.csv"
FAILURES_CSV = DATA_DIR / "validation_failures.csv"

st.set_page_config(page_title="Intelligent Supply Chain Infrastructure", page_icon="📦", layout="wide")
st.markdown(
    """<style>
    .block-container {padding-top: 1.5rem; padding-bottom: 2rem;}
    [data-testid="stMetric"] {background: rgba(128,128,128,.08); border: 1px solid rgba(128,128,128,.18); padding: .8rem 1rem; border-radius: .75rem;}
    </style>""",
    unsafe_allow_html=True,
)


def read_failure_count() -> int:
    if not FAILURES_CSV.exists():
        return 0
    try:
        with FAILURES_CSV.open(newline="", encoding="utf-8") as handle:
            return max(0, sum(1 for _ in csv.DictReader(handle)))
    except OSError:
        return 0


def telemetry_frame() -> pd.DataFrame:
    init_database(DB_PATH)
    with sqlite3.connect(DB_PATH) as connection:
        packets = pd.read_sql_query(
            """SELECT t.timestamp_utc, t.received_at_utc, t.ingestion_latency_ms,
                      z.zone_name AS zone, d.device_id, t.payload_kg,
                      t.capacity_utilization_pct, t.obstacle_cm, t.temp_c,
                      t.humidity_pct, t.speed_kmh, t.edge_alert, t.alert_reason,
                      t.edge_inference_us, t.is_outlier_flag
               FROM fact_telemetry t
               JOIN dim_zones z ON z.zone_id = t.zone_id
               JOIN dim_devices d ON d.device_id = t.device_id
               ORDER BY t.telemetry_id DESC LIMIT 500""",
            connection,
        )
    if not packets.empty or not PRIMARY_CSV.exists():
        return packets

    # A fresh hosted instance has no MQTT ingestor or persistent database yet.
    # Show the committed Wokwi sample so the hosted dashboard remains useful.
    snapshot = pd.read_csv(PRIMARY_CSV)
    if snapshot.empty:
        return snapshot
    return snapshot.tail(500).iloc[::-1].reset_index(drop=True)


def telemetry_summary() -> tuple[int, float | None, int, bool]:
    init_database(DB_PATH)
    five_minute_cutoff = (datetime.now(timezone.utc) - timedelta(minutes=5)).isoformat()
    with sqlite3.connect(DB_PATH) as connection:
        total = connection.execute("SELECT COUNT(*) FROM fact_telemetry").fetchone()[0]
        average = connection.execute(
            "SELECT AVG(ingestion_latency_ms) FROM fact_telemetry "
            "WHERE julianday(received_at_utc) >= julianday(?)",
            (five_minute_cutoff,),
        ).fetchone()[0]
        alerts = connection.execute(
            """SELECT COUNT(*) FROM fact_telemetry
               WHERE edge_alert = 1 AND julianday(received_at_utc) >= julianday(?)""",
            (five_minute_cutoff,),
        ).fetchone()[0]
    if total:
        return int(total), float(average) if average is not None else None, int(alerts), False

    if not PRIMARY_CSV.exists():
        return 0, None, 0, False

    snapshot = pd.read_csv(PRIMARY_CSV)
    if snapshot.empty:
        return 0, None, 0, False
    received_at = pd.to_datetime(snapshot["received_at_utc"], errors="coerce", utc=True)
    recent = snapshot.loc[received_at >= pd.Timestamp(five_minute_cutoff)]
    recent_latency = pd.to_numeric(recent["ingestion_latency_ms"], errors="coerce")
    recent_alerts = recent["edge_alert"].astype(str).str.lower().eq("true").sum()
    average_latency = float(recent_latency.mean()) if recent_latency.notna().any() else None
    return len(snapshot), average_latency, int(recent_alerts), True


@st.cache_data(ttl=30, show_spinner="Updating forecasts and fleet plan…")
def forecast_result(db_path_string: str) -> dict:
    return run_forecast_optimizer(Path(db_path_string))


st.title("📦 Intelligent Supply Chain Infrastructure")
st.caption("Embedded IoT telemetry · predictive demand · constrained fleet allocation")

auto_refresh = st.toggle("Auto-refresh every 5 seconds", value=False)
if auto_refresh:
    st_autorefresh(interval=5000, key="supply-chain-refresh")

try:
    packets = telemetry_frame()
    failures = read_failure_count()
    total_valid, avg_latency, alerts, snapshot_mode = telemetry_summary()
    total_attempted = total_valid + failures
    dq_rate = (100.0 * total_valid / total_attempted) if total_attempted else 100.0
    result = forecast_result(str(DB_PATH))
    fleet_cost = int(result["plan"]["total_cost"])
except Exception as exc:
    st.error(f"Dashboard data could not be loaded: {exc}")
    st.stop()

if snapshot_mode:
    st.info(
        "Showing the committed Wokwi telemetry snapshot. This hosted app does not run the MQTT ingestor; "
        "use the local cloud stack for live HiveMQ or Wokwi updates."
    )

kpis = st.columns(5)
kpis[0].metric("Wokwi snapshot records" if snapshot_mode else "Live telemetry packets", f"{total_valid:,}")
kpis[1].metric("Avg ingestion latency (5 min)", f"{avg_latency:,.1f} ms" if avg_latency is not None else "—")
kpis[2].metric("DQ pass rate", f"{dq_rate:.1f}%")
kpis[3].metric("Edge alerts (5 min)", f"{alerts}")
kpis[4].metric("Optimized daily fleet cost", f"{fleet_cost}")

live_tab, forecast_tab = st.tabs(["Live telemetry", "Forecasting & optimization"])

with live_tab:
    st.subheader("Wokwi telemetry snapshot" if snapshot_mode else "Live telemetry stream")
    if packets.empty:
        st.info("Waiting for telemetry. Start the Wokwi firmware or the mock publisher to populate this view.")
    else:
        zone_options = ["All zones", "Central", "East", "North", "West"]
        selected_zone = st.selectbox("Filter by zone", zone_options, key="live-zone-filter")
        filtered = packets if selected_zone == "All zones" else packets[packets["zone"] == selected_zone]
        plot_data = filtered.copy()
        plot_data["received_at_utc"] = pd.to_datetime(plot_data["received_at_utc"], errors="coerce", utc=True)
        plot_data = plot_data.dropna(subset=["received_at_utc"]).sort_values("received_at_utc").set_index("received_at_utc")
        chart_columns = st.columns(3)
        chart_columns[0].caption("Payload utilization (%)")
        chart_columns[0].line_chart(plot_data[["capacity_utilization_pct"]])
        chart_columns[1].caption("Cold-chain temperature (°C)")
        chart_columns[1].line_chart(plot_data[["temp_c"]])
        chart_columns[2].caption("Obstacle distance (cm)")
        chart_columns[2].line_chart(plot_data[["obstacle_cm"]])
        display_columns = ["timestamp_utc", "zone", "device_id", "payload_kg", "capacity_utilization_pct", "temp_c", "obstacle_cm", "edge_alert", "alert_reason", "is_outlier_flag"]
        st.dataframe(filtered[display_columns], width="stretch", hide_index=True)

    if PRIMARY_CSV.exists():
        st.download_button(
            "Download Primary Telemetry CSV",
            data=PRIMARY_CSV.read_bytes(),
            file_name="primary_telemetry_logs.csv",
            mime="text/csv",
        )

with forecast_tab:
    st.subheader("Chronological demand evaluation")
    st.caption(f"Synthetic 120-day zone history · 80/20 date split · test begins {result['cutoff_date'].date()}")
    metrics_table = pd.DataFrame(result["metrics"]).T.rename_axis("model").reset_index()
    st.dataframe(metrics_table, width="stretch", hide_index=True)

    evaluation = result["evaluation"].copy()
    eval_zones = sorted(evaluation["zone"].unique())
    selected_forecast_zone = st.selectbox("Forecast evaluation zone", eval_zones, key="forecast-zone-filter")
    selected_evaluation = evaluation[evaluation["zone"] == selected_forecast_zone].sort_values("date").set_index("date")
    st.caption(f"Actual vs Ridge forecast · {selected_forecast_zone}")
    st.line_chart(selected_evaluation[["demand_units", "ridge_forecast"]].rename(columns={"demand_units": "Actual", "ridge_forecast": "Ridge forecast"}))

    allocations = pd.DataFrame(result["plan"]["allocations"])
    st.subheader(f"Next-day optimized fleet · {result['next_day']['date'].iloc[0].date()}")
    st.dataframe(
        allocations[["zone", "forecast_units", "small_vans", "large_trucks", "allocated_capacity", "vehicles", "cost"]],
        width="stretch",
        hide_index=True,
    )
    st.bar_chart(allocations.set_index("zone")[["cost"]].rename(columns={"cost": "Fleet cost"}))
    st.metric("Vehicles dispatched", f"{result['plan']['total_vehicles']} / 5")

st.caption(
    "Latency uses event time when the device clock is within 30 seconds of arrival; otherwise the dashboard shows measured handler time. "
    "Recent latency and alert metrics use receiver timestamps. Outlier observations are retained and flagged; validation failures are recorded separately."
)


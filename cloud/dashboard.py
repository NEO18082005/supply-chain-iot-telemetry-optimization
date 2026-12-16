"""Streamlit viva dashboard for live telemetry and next-day fleet planning."""

from __future__ import annotations

import csv
import json
import os
import sqlite3
import sys
import threading
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

import paho.mqtt.client as mqtt

import pandas as pd
import streamlit as st
from streamlit_autorefresh import st_autorefresh

ROOT = Path(__file__).resolve().parents[1]
IS_STREAMLIT_CLOUD = os.getenv("STREAMLIT_CLOUD") == "1" or ROOT.as_posix().startswith("/mount/src/")
if IS_STREAMLIT_CLOUD:
    # Keep the hosted app's writable SQLite/CSV files out of the checked-out repo.
    os.environ.setdefault("SUPPLYCHAIN_DB_PATH", "/tmp/supply_chain_telemetry.db")

if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

try:
    from cloud.forecast_optimizer import run_forecast_optimizer
    from cloud.mqtt_ingestor import DEFAULT_DB, TOPIC, ingest_payload, init_database
except ImportError:
    from forecast_optimizer import run_forecast_optimizer
    from mqtt_ingestor import DEFAULT_DB, TOPIC, ingest_payload, init_database

DB_PATH = Path(os.getenv("SUPPLYCHAIN_DB_PATH", str(DEFAULT_DB)))
DATA_DIR = DB_PATH.parent
PRIMARY_CSV = DATA_DIR / "primary_telemetry_logs.csv"
SNAPSHOT_CSV = ROOT / "data" / "primary_telemetry_logs.csv"
FAILURES_CSV = DATA_DIR / "validation_failures.csv"
MQTT_ENABLED = os.getenv("STREAMLIT_MQTT_ENABLED", str(IS_STREAMLIT_CLOUD)).strip().lower() in {"1", "true", "yes", "on"}
MQTT_BROKER = os.getenv("MQTT_BROKER", "broker.hivemq.com")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
MQTT_USERNAME = os.getenv("MQTT_USERNAME")
MQTT_PASSWORD = os.getenv("MQTT_PASSWORD")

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
    if not packets.empty or not SNAPSHOT_CSV.exists():
        return packets

    # A fresh hosted instance may be waiting for its first live message.
    # Keep the committed Wokwi sample available while that happens.
    snapshot = pd.read_csv(SNAPSHOT_CSV)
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

    if not SNAPSHOT_CSV.exists():
        return 0, None, 0, False

    snapshot = pd.read_csv(SNAPSHOT_CSV)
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


@st.cache_resource(show_spinner=False)
def start_live_mqtt_subscriber(
    broker: str, port: int, topic: str, username: str | None, password: str | None
) -> dict:
    """Keep one MQTT subscriber per Streamlit server process."""
    state = {
        "status": "connecting",
        "error": None,
        "accepted": 0,
        "rejected": 0,
        "last_received": None,
        "lock": threading.Lock(),
    }

    def on_connect(client, userdata, flags, reason_code, properties):
        if reason_code == 0 or str(reason_code).lower() == "success":
            client.subscribe(topic, qos=0)
            with state["lock"]:
                state["status"] = "connected"
                state["error"] = None
        else:
            with state["lock"]:
                state["status"] = "disconnected"
                state["error"] = f"Broker rejected the connection: {reason_code}"

    def on_disconnect(client, userdata, disconnect_flags, reason_code, properties):
        with state["lock"]:
            state["status"] = "disconnected"
            if reason_code != 0 and str(reason_code).lower() != "success":
                state["error"] = f"Broker disconnected: {reason_code}"

    def on_connect_fail(client, userdata):
        with state["lock"]:
            state["status"] = "connecting"
            state["error"] = f"Could not reach {broker}:{port}"

    def on_message(client, userdata, message):
        raw = message.payload.decode("utf-8", errors="replace")
        try:
            record = json.loads(raw)
        except json.JSONDecodeError:
            record = None

        accepted, reason = ingest_payload(record, raw, db_path=DB_PATH)
        with state["lock"]:
            state["last_received"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
            if accepted:
                state["accepted"] += 1
            else:
                state["rejected"] += 1
                state["error"] = reason or "Message rejected by telemetry validation"

    try:
        client = mqtt.Client(
            mqtt.CallbackAPIVersion.VERSION2,
            client_id=f"sc-dashboard-{uuid.uuid4().hex[:16]}",
        )
        if username:
            client.username_pw_set(username, password)
        client.on_connect = on_connect
        client.on_disconnect = on_disconnect
        client.on_connect_fail = on_connect_fail
        client.on_message = on_message
        client.reconnect_delay_set(min_delay=1, max_delay=30)
        client.connect_async(broker, port, keepalive=60)
        client.loop_start()
        state["client"] = client
    except Exception as exc:
        state["status"] = "error"
        state["error"] = str(exc)

    return state


st.title("📦 Intelligent Supply Chain Infrastructure")
st.caption("Embedded IoT telemetry · predictive demand · constrained fleet allocation")

mqtt_state = None
if MQTT_ENABLED:
    mqtt_state = start_live_mqtt_subscriber(
        MQTT_BROKER, MQTT_PORT, TOPIC, MQTT_USERNAME, MQTT_PASSWORD
    )
    with mqtt_state["lock"]:
        mqtt_status = mqtt_state["status"]
        mqtt_error = mqtt_state["error"]
        accepted_messages = mqtt_state["accepted"]

    st.caption(f"MQTT topic: `{TOPIC}` · broker: `{MQTT_BROKER}:{MQTT_PORT}`")
    if mqtt_status == "connected":
        st.success(f"Connected to HiveMQ · {accepted_messages:,} valid messages received by this app")
    elif mqtt_error:
        st.warning(f"Live MQTT is not connected yet: {mqtt_error}. The saved Wokwi snapshot remains available.")
    else:
        st.info(f"Connecting to HiveMQ at {MQTT_BROKER}:{MQTT_PORT}…")
else:
    st.info("Hosted live MQTT subscription is disabled. The dashboard can still show the saved Wokwi snapshot.")

auto_refresh = st.toggle("Auto-refresh every 5 seconds", value=MQTT_ENABLED)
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
    if MQTT_ENABLED:
        st.info(
            "Showing the committed Wokwi snapshot while waiting for live MQTT packets. "
            "When a valid Wokwi message arrives, the live stream will replace this snapshot."
        )
    else:
        st.info("Showing the committed Wokwi telemetry snapshot.")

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

    csv_to_download = (
        PRIMARY_CSV if PRIMARY_CSV.exists() and PRIMARY_CSV.stat().st_size > 0 else SNAPSHOT_CSV
    )
    if csv_to_download.exists():
        st.download_button(
            "Download live telemetry CSV" if csv_to_download == PRIMARY_CSV else "Download Wokwi snapshot CSV",
            data=csv_to_download.read_bytes(),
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


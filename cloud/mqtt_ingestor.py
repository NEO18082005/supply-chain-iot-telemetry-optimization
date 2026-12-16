"""MQTT telemetry ingestion with validation, Tukey outlier flags, SQLite, and CSV logs."""

from __future__ import annotations

import argparse
import csv
import json
import logging
import math
import os
import sqlite3
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable

import paho.mqtt.client as mqtt

ROOT = Path(__file__).resolve().parents[1]
DATA_DIR = ROOT / "data"
DEFAULT_DB = Path(os.getenv("SUPPLYCHAIN_DB_PATH", str(DATA_DIR / "supply_chain_telemetry.db")))
SCHEMA_PATH = Path(__file__).with_name("db_schema.sql")
TOPIC = os.getenv("MQTT_TOPIC", "iiarp/supplychain/telemetry")
VALID_ZONES = {"Central", "East", "North", "West"}
REQUIRED_KEYS = {
    "timestamp_utc", "device_id", "zone", "payload_kg",
    "capacity_utilization_pct", "obstacle_cm", "temp_c", "humidity_pct",
    "speed_kmh", "edge_alert", "alert_reason", "edge_inference_us",
}
NUMERIC_RANGES = {
    "payload_kg": (0.0, math.inf),
    "capacity_utilization_pct": (0.0, math.inf),
    "obstacle_cm": (0.0, math.inf),
    "temp_c": (-40.0, 85.0),
    "humidity_pct": (0.0, 100.0),
    "speed_kmh": (0.0, math.inf),
    "edge_inference_us": (0.0, math.inf),
}
CSV_FIELDS = [
    "timestamp_utc", "received_at_utc", "ingestion_latency_ms", "latency_basis",
    "device_id", "zone", "payload_kg", "capacity_utilization_pct", "obstacle_cm",
    "temp_c", "humidity_pct", "speed_kmh", "edge_alert", "alert_reason",
    "edge_inference_us", "is_outlier_flag", "raw_json",
]
MAX_EVENT_AGE_MS = 30_000
MAX_EVENT_FUTURE_SKEW_MS = 2_000

logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"), format="%(asctime)s %(levelname)s %(message)s")
LOGGER = logging.getLogger("mqtt_ingestor")


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def init_database(db_path: Path | str = DEFAULT_DB) -> None:
    path = Path(db_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(path) as connection:
        connection.execute("PRAGMA foreign_keys = ON")
        connection.executescript(SCHEMA_PATH.read_text(encoding="utf-8"))
        connection.executemany(
            "INSERT OR IGNORE INTO dim_zones(zone_name) VALUES (?)",
            [(zone,) for zone in sorted(VALID_ZONES)],
        )
        connection.commit()


def validate_payload(record: Any) -> list[str]:
    """Return all schema and domain errors. Outliers remain valid observations."""
    if not isinstance(record, dict):
        return ["payload must be a JSON object"]
    errors = [f"missing required key: {key}" for key in sorted(REQUIRED_KEYS - record.keys())]
    if errors:
        return errors
    if not isinstance(record["timestamp_utc"], str) or not record["timestamp_utc"].strip():
        errors.append("timestamp_utc must be a non-empty string")
    if not isinstance(record["device_id"], str) or not record["device_id"].strip():
        errors.append("device_id must be a non-empty string")
    if record["zone"] not in VALID_ZONES:
        errors.append(f"zone must be one of {sorted(VALID_ZONES)}")
    for key, (minimum, maximum) in NUMERIC_RANGES.items():
        value = record.get(key)
        if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(float(value)):
            errors.append(f"{key} must be a finite number")
            continue
        below_minimum = value <= minimum if key == "obstacle_cm" else value < minimum
        if below_minimum or value > maximum:
            if key == "temp_c":
                errors.append("temp_c must be in [-40, 85]")
            elif key == "payload_kg":
                errors.append("payload_kg must be >= 0")
            elif key == "obstacle_cm":
                errors.append("obstacle_cm must be > 0")
            else:
                errors.append(f"{key} must be in [{minimum}, {maximum}]")
    if not isinstance(record["edge_alert"], bool):
        errors.append("edge_alert must be a boolean")
    if not isinstance(record["alert_reason"], str):
        errors.append("alert_reason must be a string")
    return errors


def _quantile(sorted_values: list[float], fraction: float) -> float:
    if len(sorted_values) == 1:
        return sorted_values[0]
    location = (len(sorted_values) - 1) * fraction
    lower = math.floor(location)
    upper = math.ceil(location)
    if lower == upper:
        return sorted_values[lower]
    return sorted_values[lower] + (sorted_values[upper] - sorted_values[lower]) * (location - lower)


def is_tukey_outlier(value: float, history: Iterable[float], min_history: int = 8) -> bool:
    """Flag values outside 1.5 IQR fences once a useful history exists."""
    values = sorted(float(item) for item in history if math.isfinite(float(item)))
    if len(values) < min_history:
        return False
    q1 = _quantile(values, 0.25)
    q3 = _quantile(values, 0.75)
    iqr = q3 - q1
    if iqr == 0:
        return value < q1 or value > q3
    return value < q1 - 1.5 * iqr or value > q3 + 1.5 * iqr


def is_record_outlier(record: dict[str, Any], history_by_metric: dict[str, list[float]]) -> bool:
    metrics = ("payload_kg", "capacity_utilization_pct", "obstacle_cm", "temp_c", "humidity_pct", "speed_kmh")
    return any(is_tukey_outlier(float(record[key]), history_by_metric.get(key, [])) for key in metrics)


def _recent_metric_history(connection: sqlite3.Connection, zone_id: int, limit: int = 200) -> dict[str, list[float]]:
    columns = ("payload_kg", "capacity_utilization_pct", "obstacle_cm", "temp_c", "humidity_pct", "speed_kmh")
    rows = connection.execute(
        "SELECT payload_kg, capacity_utilization_pct, obstacle_cm, temp_c, humidity_pct, speed_kmh "
        "FROM fact_telemetry WHERE zone_id = ? ORDER BY telemetry_id DESC LIMIT ?",
        (zone_id, limit),
    ).fetchall()
    return {column: [float(row[index]) for row in rows] for index, column in enumerate(columns)}


def _latency(timestamp_utc: str, received_at: datetime, handler_ms: float) -> tuple[float, str]:
    try:
        event_time = datetime.fromisoformat(timestamp_utc.replace("Z", "+00:00"))
        if event_time.tzinfo is None:
            event_time = event_time.replace(tzinfo=timezone.utc)
        event_age_ms = (received_at - event_time.astimezone(timezone.utc)).total_seconds() * 1000.0
        if -MAX_EVENT_FUTURE_SKEW_MS <= event_age_ms <= MAX_EVENT_AGE_MS:
            return max(0.0, event_age_ms), "event_time"
    except (ValueError, OverflowError):
        pass
    # Unsynchronized, stale, or skewed device clocks cannot measure event-to-receiver age.
    # Use measured local handler latency and label the basis instead of reporting a false network age.
    return max(0.0, handler_ms), "handler_time_fallback"


def _append_csv(path: Path, row: dict[str, Any], fields: list[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    exists = path.exists() and path.stat().st_size > 0
    with path.open("a", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields, extrasaction="ignore")
        if not exists:
            writer.writeheader()
        writer.writerow(row)


def ingest_payload(record: Any, raw_json: str, db_path: Path | str = DEFAULT_DB) -> tuple[bool, str | None]:
    """Validate and persist a message. Returns (accepted, rejection_reason)."""
    arrived_monotonic = time.perf_counter()
    received_dt = datetime.now(timezone.utc)
    received_at = received_dt.isoformat(timespec="milliseconds").replace("+00:00", "Z")
    path = Path(db_path)
    log_dir = path.parent
    errors = validate_payload(record)
    if errors:
        rejection = "; ".join(errors)
        failure_row = {"received_at_utc": received_at, "rejection_reasons": rejection, "raw_json": raw_json}
        _append_csv(log_dir / "validation_failures.csv", failure_row,
                    ["received_at_utc", "rejection_reasons", "raw_json"])
        return False, rejection

    init_database(path)
    with sqlite3.connect(path) as connection:
        connection.execute("PRAGMA foreign_keys = ON")
        zone_id = connection.execute("SELECT zone_id FROM dim_zones WHERE zone_name = ?", (record["zone"],)).fetchone()[0]
        connection.execute(
            "INSERT INTO dim_devices(device_id, first_seen_utc, last_seen_utc) VALUES (?, ?, ?) "
            "ON CONFLICT(device_id) DO UPDATE SET last_seen_utc = excluded.last_seen_utc",
            (record["device_id"], received_at, received_at),
        )
        history = _recent_metric_history(connection, zone_id)
        outlier = int(is_record_outlier(record, history))
        handler_ms = (time.perf_counter() - arrived_monotonic) * 1000.0
        latency_ms, latency_basis = _latency(record["timestamp_utc"], received_dt, handler_ms)
        connection.execute(
            """INSERT INTO fact_telemetry (
                timestamp_utc, received_at_utc, ingestion_latency_ms, latency_basis,
                zone_id, device_id, payload_kg, capacity_utilization_pct, obstacle_cm,
                temp_c, humidity_pct, speed_kmh, edge_alert, alert_reason,
                edge_inference_us, is_outlier_flag, raw_json
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (
                record["timestamp_utc"], received_at, latency_ms, latency_basis,
                zone_id, record["device_id"], float(record["payload_kg"]),
                float(record["capacity_utilization_pct"]), float(record["obstacle_cm"]),
                float(record["temp_c"]), float(record["humidity_pct"]), float(record["speed_kmh"]),
                int(record["edge_alert"]), record["alert_reason"], int(record["edge_inference_us"]),
                outlier, raw_json,
            ),
        )
        connection.commit()

    csv_row = {key: record.get(key) for key in REQUIRED_KEYS}
    csv_row.update({
        "received_at_utc": received_at,
        "ingestion_latency_ms": round(latency_ms, 3),
        "latency_basis": latency_basis,
        "is_outlier_flag": outlier,
        "raw_json": raw_json,
    })
    _append_csv(log_dir / "primary_telemetry_logs.csv", csv_row, CSV_FIELDS)
    LOGGER.info("accepted device=%s zone=%s outlier=%s latency_ms=%.2f", record["device_id"], record["zone"], outlier, latency_ms)
    return True, None


def on_connect(client: mqtt.Client, userdata: Any, flags: Any, reason_code: Any, properties: Any = None) -> None:
    if reason_code == 0 or str(reason_code).lower() == "success":
        client.subscribe(TOPIC, qos=0)
        LOGGER.info("subscribed to %s", TOPIC)
    else:
        LOGGER.error("broker connection failed: %s", reason_code)


def on_message(client: mqtt.Client, userdata: Any, message: mqtt.MQTTMessage) -> None:
    raw = message.payload.decode("utf-8", errors="replace")
    try:
        record = json.loads(raw)
    except json.JSONDecodeError as exc:
        ingest_payload(None, raw)
        LOGGER.warning("rejected non-JSON MQTT payload: %s", exc)
        return
    accepted, reason = ingest_payload(record, raw)
    if not accepted:
        LOGGER.warning("rejected MQTT record: %s", reason)


def run_ingestor(host: str, port: int, keepalive: int) -> None:
    init_database()
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="supplychain-ingestor")
    username = os.getenv("MQTT_USERNAME")
    password = os.getenv("MQTT_PASSWORD")
    if username:
        client.username_pw_set(username, password)
    client.on_connect = on_connect
    client.on_message = on_message
    LOGGER.info("connecting to mqtt://%s:%s topic=%s", host, port, TOPIC)
    client.connect(host, port, keepalive)
    client.loop_forever(retry_first_connection=True)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--broker", default=os.getenv("MQTT_BROKER", "broker.hivemq.com"))
    parser.add_argument("--port", type=int, default=int(os.getenv("MQTT_PORT", "1883")))
    parser.add_argument("--keepalive", type=int, default=60)
    args = parser.parse_args()
    run_ingestor(args.broker, args.port, args.keepalive)


if __name__ == "__main__":
    main()

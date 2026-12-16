"""Publish realistic synthetic telemetry to MQTT without a Wokwi device."""

from __future__ import annotations

import argparse
import json
import random
import time
import uuid
from datetime import datetime, timezone

import paho.mqtt.client as mqtt

TOPIC = "iiarp/supplychain/telemetry"
ZONES = ("Central", "East", "North", "West")


def sample_record(sequence: int, rng: random.Random, invalid: bool = False) -> dict[str, object]:
    payload = round(rng.uniform(8.0, 47.0), 2)
    temperature = round(rng.uniform(2.0, 12.0), 2)
    obstacle = round(rng.uniform(35.0, 300.0), 2)
    if sequence % 9 == 0:
        payload = 49.0
    if sequence % 13 == 0:
        temperature = 34.0
    if sequence % 17 == 0:
        obstacle = 18.0
    reasons = []
    if payload > 47.5:
        reasons.append("capacity_utilization_pct>95")
    if temperature > 30:
        reasons.append("temp_c>30")
    if obstacle < 25:
        reasons.append("obstacle_cm<25")
    record: dict[str, object] = {
        "timestamp_utc": datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
        "device_id": "mock-supplychain-01",
        "zone": ZONES[sequence % len(ZONES)],
        "payload_kg": payload,
        "capacity_utilization_pct": round(payload / 50.0 * 100.0, 2),
        "obstacle_cm": obstacle,
        "temp_c": temperature,
        "humidity_pct": round(rng.uniform(35.0, 85.0), 2),
        "speed_kmh": round(rng.uniform(0.0, 55.0), 2),
        "edge_alert": bool(reasons),
        "alert_reason": ",".join(reasons),
        "edge_inference_us": rng.randint(2, 18),
    }
    if invalid:
        record["zone"] = "Atlantis"
    return record


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--broker", default="localhost", help="Use localhost with a local Mosquitto broker, or select a public broker")
    parser.add_argument("--port", type=int, default=1883)
    parser.add_argument("--count", type=int, default=20)
    parser.add_argument("--interval", type=float, default=0.25)
    parser.add_argument("--include-invalid", action="store_true", help="Send one rejected zone record after the valid samples")
    parser.add_argument("--topic", default=TOPIC)
    args = parser.parse_args()
    if args.count < 1 or args.interval < 0:
        parser.error("--count must be positive and --interval cannot be negative")

    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=f"mock-supplychain-{uuid.uuid4().hex[:8]}")
    client.connect(args.broker, args.port, keepalive=30)
    client.loop_start()
    rng = random.Random(42)
    try:
        for sequence in range(args.count):
            record = sample_record(sequence, rng)
            result = client.publish(args.topic, json.dumps(record, separators=(",", ":")), qos=0)
            result.wait_for_publish(timeout=5)
            print(f"published {sequence + 1}/{args.count}: {record['zone']} alert={record['edge_alert']}")
            if args.interval:
                time.sleep(args.interval)
        if args.include_invalid:
            bad = sample_record(args.count, rng, invalid=True)
            client.publish(args.topic, json.dumps(bad, separators=(",", ":")), qos=0).wait_for_publish(timeout=5)
            print("published one intentional invalid zone record")
    finally:
        client.loop_stop()
        client.disconnect()


if __name__ == "__main__":
    main()

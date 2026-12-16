from __future__ import annotations

import json
import sqlite3
from datetime import date
from datetime import datetime, timezone

import numpy as np
import pandas as pd
import pytest

from cloud.forecast_optimizer import (
    FEATURES,
    engineer_features,
    make_synthetic_history,
    optimize_fleet,
    train_and_evaluate,
)
from cloud.mqtt_ingestor import (
    _latency,
    init_database,
    ingest_payload,
    is_tukey_outlier,
    validate_payload,
)


def valid_record(**overrides):
    record = {
        "timestamp_utc": "2026-12-16T12:00:00Z",
        "device_id": "test-device-1",
        "zone": "Central",
        "payload_kg": 20.0,
        "capacity_utilization_pct": 40.0,
        "obstacle_cm": 120.0,
        "temp_c": 6.0,
        "humidity_pct": 60.0,
        "speed_kmh": 24.0,
        "edge_alert": False,
        "alert_reason": "",
        "edge_inference_us": 5,
    }
    record.update(overrides)
    return record


def test_dq_validation_checks_required_domain_and_physical_ranges():
    assert validate_payload(valid_record()) == []
    assert "missing required key: zone" in validate_payload({"device_id": "missing"})
    assert any("zone must be one of" in error for error in validate_payload(valid_record(zone="South")))
    assert "payload_kg must be >= 0" in validate_payload(valid_record(payload_kg=-0.1))
    assert "obstacle_cm must be > 0" in validate_payload(valid_record(obstacle_cm=0))
    assert "temp_c must be in [-40, 85]" in validate_payload(valid_record(temp_c=90))
    assert any("finite number" in error for error in validate_payload(valid_record(speed_kmh=float("nan"))))


def test_latency_falls_back_for_invalid_or_stale_device_clock():
    received_at = datetime(2026, 12, 16, 12, 0, 0, tzinfo=timezone.utc)

    assert _latency("millis:3000", received_at, 8.5) == (8.5, "handler_time_fallback")
    assert _latency("2026-12-16T11:50:00Z", received_at, 8.5) == (8.5, "handler_time_fallback")
    assert _latency("2026-12-16T12:00:01Z", received_at, 8.5) == (0.0, "event_time")
    latency, basis = _latency("2026-12-16T11:59:59Z", received_at, 8.5)
    assert latency == 1_000.0
    assert basis == "event_time"


def test_tukey_iqr_flags_spikes_without_rejecting_them(tmp_path, monkeypatch):
    baseline = [10.0] * 12
    assert not is_tukey_outlier(10.0, baseline)
    assert is_tukey_outlier(80.0, baseline)

    data_dir = tmp_path / "data"
    monkeypatch.setattr("cloud.mqtt_ingestor.DATA_DIR", data_dir)
    db_path = tmp_path / "data" / "test.db"
    init_database(db_path)
    for index in range(12):
        record = valid_record(timestamp_utc=f"2026-12-16T12:{index:02d}:00Z", payload_kg=20.0)
        assert ingest_payload(record, json.dumps(record), db_path)[0]
    spike = valid_record(payload_kg=80.0, capacity_utilization_pct=160.0)
    accepted, rejection = ingest_payload(spike, json.dumps(spike), db_path)
    assert accepted and rejection is None
    with sqlite3.connect(db_path) as connection:
        outlier_flag = connection.execute(
            "SELECT is_outlier_flag FROM fact_telemetry ORDER BY telemetry_id DESC LIMIT 1"
        ).fetchone()[0]
    assert outlier_flag == 1
    assert not (data_dir / "validation_failures.csv").exists()


def test_forecasting_has_shifted_features_and_chronological_metrics(tmp_path):
    history = make_synthetic_history(seed=42, days=120, end_date=date(2026, 12, 16), db_path=tmp_path / "absent.db")
    featured = engineer_features(history)
    central = featured[featured["zone"] == "Central"].sort_values("date").reset_index(drop=True)
    assert pd.isna(central.loc[0, "lag_1"])
    assert central.loc[7, "lag_1"] == central.loc[6, "demand_units"]
    assert central.loc[7, "lag_7"] == central.loc[0, "demand_units"]
    assert central.loc[7, "rolling_7"] == pytest.approx(central.loc[0:6, "demand_units"].mean())

    trained = train_and_evaluate(history)
    assert len(trained["evaluation"]) > 0
    assert set(trained["metrics"]) == {"Ridge", "Seasonal Naive (lag_7)"}
    assert all(set(metric) == {"MAE", "RMSE", "R2"} for metric in trained["metrics"].values())
    assert trained["evaluation"]["date"].min() >= trained["cutoff_date"]
    assert len(FEATURES) == 12
    assert np.isfinite(trained["metrics"]["Ridge"]["MAE"])


def test_fleet_optimizer_respects_zone_capacity_and_global_vehicle_limit():
    forecasts = {"Central": 240, "East": 110, "North": 90, "West": 60}
    plan = optimize_fleet(forecasts)
    assert plan["total_vehicles"] <= 5
    assert plan["total_cost"] == sum(row["cost"] for row in plan["allocations"])
    assert len(plan["allocations"]) == 4
    for allocation in plan["allocations"]:
        assert allocation["allocated_capacity"] >= forecasts[allocation["zone"]]
        assert allocation["vehicles"] == allocation["small_vans"] + allocation["large_trucks"]
        assert allocation["cost"] == 85 * allocation["small_vans"] + 150 * allocation["large_trucks"]


def test_fleet_optimizer_rejects_infeasible_forecast():
    with pytest.raises(ValueError, match="cannot be served|no fleet allocation"):
        optimize_fleet({"Central": 500, "East": 500, "North": 500, "West": 500})


PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS dim_zones (
    zone_id INTEGER PRIMARY KEY,
    zone_name TEXT NOT NULL UNIQUE CHECK (zone_name IN ('Central', 'East', 'North', 'West'))
);

CREATE TABLE IF NOT EXISTS dim_devices (
    device_id TEXT PRIMARY KEY,
    first_seen_utc TEXT NOT NULL,
    last_seen_utc TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS fact_telemetry (
    telemetry_id INTEGER PRIMARY KEY AUTOINCREMENT,
    timestamp_utc TEXT NOT NULL,
    received_at_utc TEXT NOT NULL,
    ingestion_latency_ms REAL,
    latency_basis TEXT NOT NULL DEFAULT 'event_time',
    zone_id INTEGER NOT NULL,
    device_id TEXT NOT NULL,
    payload_kg REAL NOT NULL CHECK (payload_kg >= 0),
    capacity_utilization_pct REAL NOT NULL,
    obstacle_cm REAL NOT NULL CHECK (obstacle_cm > 0),
    temp_c REAL NOT NULL CHECK (temp_c BETWEEN -40 AND 85),
    humidity_pct REAL NOT NULL,
    speed_kmh REAL NOT NULL,
    edge_alert INTEGER NOT NULL CHECK (edge_alert IN (0, 1)),
    alert_reason TEXT NOT NULL DEFAULT '',
    edge_inference_us INTEGER NOT NULL CHECK (edge_inference_us >= 0),
    is_outlier_flag INTEGER NOT NULL DEFAULT 0 CHECK (is_outlier_flag IN (0, 1)),
    raw_json TEXT NOT NULL,
    FOREIGN KEY (zone_id) REFERENCES dim_zones(zone_id),
    FOREIGN KEY (device_id) REFERENCES dim_devices(device_id)
);

CREATE INDEX IF NOT EXISTS idx_fact_telemetry_time ON fact_telemetry(timestamp_utc);
CREATE INDEX IF NOT EXISTS idx_fact_telemetry_zone_time ON fact_telemetry(zone_id, timestamp_utc);

CREATE TABLE IF NOT EXISTS fact_dispatch_plans (
    plan_id TEXT NOT NULL,
    forecast_date TEXT NOT NULL,
    created_at_utc TEXT NOT NULL,
    zone_id INTEGER NOT NULL,
    forecast_units REAL NOT NULL CHECK (forecast_units >= 0),
    small_vans INTEGER NOT NULL CHECK (small_vans >= 0),
    large_trucks INTEGER NOT NULL CHECK (large_trucks >= 0),
    allocated_capacity INTEGER NOT NULL CHECK (allocated_capacity >= forecast_units),
    fleet_cost REAL NOT NULL CHECK (fleet_cost >= 0),
    total_vehicles INTEGER NOT NULL CHECK (total_vehicles >= 0 AND total_vehicles <= 5),
    PRIMARY KEY (plan_id, zone_id),
    FOREIGN KEY (zone_id) REFERENCES dim_zones(zone_id)
);

CREATE INDEX IF NOT EXISTS idx_dispatch_date ON fact_dispatch_plans(forecast_date, created_at_utc);


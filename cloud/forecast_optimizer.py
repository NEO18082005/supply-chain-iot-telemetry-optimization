"""Leakage-safe zone demand forecasting and capacity-constrained fleet planning."""

from __future__ import annotations

import argparse
import itertools
import math
import sqlite3
import uuid
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
from sklearn.linear_model import Ridge
from sklearn.metrics import mean_absolute_error, mean_squared_error, r2_score
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler

try:
    from .mqtt_ingestor import DEFAULT_DB, VALID_ZONES, init_database
except ImportError:  # Supports `python cloud/forecast_optimizer.py`.
    from mqtt_ingestor import DEFAULT_DB, VALID_ZONES, init_database

ROOT = Path(__file__).resolve().parents[1]
ZONES = ("Central", "East", "North", "West")
SMALL_CAPACITY = 100
SMALL_COST = 85
LARGE_CAPACITY = 220
LARGE_COST = 150
MAX_FLEET = 5
BASE_DEMAND = {"Central": 154.0, "East": 116.0, "North": 101.0, "West": 94.0}
ZONE_CAPACITY_FOR_LOAD = {"Central": 260.0, "East": 230.0, "North": 220.0, "West": 210.0}
FEATURES = [
    "lag_1", "lag_7", "rolling_7", "day_of_week", "promotion_flag", "weather_index",
    "zone_load_pct_lag1", "temp_disruption_index_lag1",
    "zone_Central", "zone_East", "zone_North", "zone_West",
]


def _db_live_signals(db_path: Path | str) -> pd.DataFrame:
    path = Path(db_path)
    if not path.exists():
        return pd.DataFrame(columns=["date", "zone", "zone_load_pct", "temp_disruption_index"])
    try:
        with sqlite3.connect(path) as connection:
            return pd.read_sql_query(
                """SELECT date(t.timestamp_utc) AS date, z.zone_name AS zone,
                          AVG(t.capacity_utilization_pct) AS zone_load_pct,
                          AVG(MAX(t.temp_c - 8.0, 0.0)) AS temp_disruption_index
                   FROM fact_telemetry AS t JOIN dim_zones AS z ON z.zone_id = t.zone_id
                   WHERE date(t.timestamp_utc) IS NOT NULL
                   GROUP BY date(t.timestamp_utc), z.zone_name""",
                connection,
                parse_dates=["date"],
            )
    except sqlite3.Error:
        return pd.DataFrame(columns=["date", "zone", "zone_load_pct", "temp_disruption_index"])


def make_synthetic_history(
    seed: int = 42,
    days: int = 120,
    end_date: date | None = None,
    db_path: Path | str | None = None,
) -> pd.DataFrame:
    """Return a reproducible 120-day zone-day history, optionally using real lagged telemetry."""
    if days < 16:
        raise ValueError("days must be at least 16 to support lag and chronological evaluation")
    end = end_date or datetime.now(timezone.utc).date()
    dates = pd.date_range(end=pd.Timestamp(end), periods=days, freq="D")
    rng = np.random.default_rng(seed)
    rows: list[dict[str, Any]] = []

    for zone_index, zone in enumerate(ZONES):
        previous_load_pct = 38.0 + zone_index * 3.0
        previous_temp_disruption = 0.0
        previous_demand = BASE_DEMAND[zone]
        for day_index, day in enumerate(dates):
            weekday = int(day.dayofweek)
            promotion = int(rng.random() < 0.12)
            weather_index = float(np.clip(rng.normal(0.50, 0.19), 0.0, 1.0))
            weekly_factor = 1.0 + 0.105 * math.sin((weekday - 1) * 2.0 * math.pi / 7.0)
            demand = (
                BASE_DEMAND[zone] * weekly_factor
                + BASE_DEMAND[zone] * day_index * 0.00065
                + 19.0 * promotion
                + 19.0 * (weather_index - 0.5)
                + 0.21 * previous_load_pct
                + 1.8 * previous_temp_disruption
                + float(rng.normal(0.0, 10.0 + zone_index))
            )
            demand = max(20.0, float(round(demand)))
            rows.append({
                "date": day,
                "zone": zone,
                "demand_units": demand,
                "promotion_flag": promotion,
                "weather_index": round(weather_index, 4),
                "zone_load_pct_lag1": previous_load_pct,
                "temp_disruption_index_lag1": previous_temp_disruption,
                "sim_load_pct": float(np.clip(20.0 + (demand / ZONE_CAPACITY_FOR_LOAD[zone]) * 52.0 + rng.normal(0.0, 4.0), 0.0, 100.0)),
                "sim_temp_disruption": float(max(0.0, rng.normal(2.0 + weather_index * 2.0, 1.5))),
            })
            previous_load_pct = rows[-1]["sim_load_pct"]
            previous_temp_disruption = rows[-1]["sim_temp_disruption"]
            previous_demand = demand

    frame = pd.DataFrame(rows).sort_values(["zone", "date"]).reset_index(drop=True)
    if db_path is not None:
        live = _db_live_signals(db_path)
        if not live.empty:
            live["date"] = pd.to_datetime(live["date"]).dt.normalize()
            live_lookup = {
                (row.zone, row.date.date()): (float(row.zone_load_pct), float(row.temp_disruption_index))
                for row in live.itertuples(index=False)
            }
            for index, row in frame.iterrows():
                previous_date = (pd.Timestamp(row["date"]) - pd.Timedelta(days=1)).date()
                actual = live_lookup.get((row["zone"], previous_date))
                if actual:
                    frame.at[index, "zone_load_pct_lag1"] = actual[0]
                    frame.at[index, "temp_disruption_index_lag1"] = actual[1]
    return frame


def engineer_features(history: pd.DataFrame) -> pd.DataFrame:
    """Create shifted demand and telemetry features; each rolling feature excludes its target day."""
    frame = history.sort_values(["zone", "date"]).copy()
    grouped = frame.groupby("zone", sort=False)["demand_units"]
    frame["lag_1"] = grouped.shift(1)
    frame["lag_7"] = grouped.shift(7)
    frame["rolling_7"] = grouped.transform(lambda values: values.shift(1).rolling(7, min_periods=7).mean())
    frame["day_of_week"] = pd.to_datetime(frame["date"]).dt.dayofweek.astype(int)
    for zone in ZONES:
        frame[f"zone_{zone}"] = (frame["zone"] == zone).astype(int)
    return frame


def train_and_evaluate(history: pd.DataFrame) -> dict[str, Any]:
    """Fit Ridge using an 80/20 chronological split and compare the lag-7 benchmark."""
    frame = engineer_features(history)
    frame["date"] = pd.to_datetime(frame["date"])
    frame = frame.dropna(subset=FEATURES + ["demand_units", "lag_7"]).copy()
    unique_dates = sorted(frame["date"].unique())
    split_index = max(1, min(len(unique_dates) - 1, int(len(unique_dates) * 0.8)))
    cutoff = unique_dates[split_index]
    train = frame[frame["date"] < cutoff]
    test = frame[frame["date"] >= cutoff]
    if train.empty or test.empty:
        raise ValueError("not enough date groups for chronological 80/20 split")

    model = make_pipeline(StandardScaler(), Ridge(alpha=10.0))
    model.fit(train[FEATURES].astype(float), train["demand_units"].astype(float))
    ridge_predictions = np.maximum(0.0, model.predict(test[FEATURES].astype(float)))
    naive_predictions = test["lag_7"].astype(float).to_numpy()
    actual = test["demand_units"].astype(float).to_numpy()

    def metrics(predictions: np.ndarray) -> dict[str, float]:
        return {
            "MAE": float(mean_absolute_error(actual, predictions)),
            "RMSE": float(math.sqrt(mean_squared_error(actual, predictions))),
            "R2": float(r2_score(actual, predictions)),
        }

    evaluation = test[["date", "zone", "demand_units"]].copy()
    evaluation["ridge_forecast"] = ridge_predictions
    evaluation["seasonal_naive"] = naive_predictions
    return {
        "model": model,
        "metrics": {"Ridge": metrics(ridge_predictions), "Seasonal Naive (lag_7)": metrics(naive_predictions)},
        "evaluation": evaluation.sort_values(["date", "zone"]).reset_index(drop=True),
        "history_features": frame.sort_values(["date", "zone"]).reset_index(drop=True),
        "features": FEATURES.copy(),
        "cutoff_date": pd.Timestamp(cutoff),
    }


def forecast_next_day(
    history: pd.DataFrame,
    trained: dict[str, Any],
    seed: int = 42,
    db_path: Path | str | None = None,
) -> pd.DataFrame:
    """Forecast tomorrow by zone using known calendar inputs and today's observed signals."""
    frame = history.sort_values(["zone", "date"]).copy()
    last_history_date = pd.Timestamp(frame["date"].max()).date()
    next_date = pd.Timestamp(last_history_date + timedelta(days=1))
    live = _db_live_signals(db_path) if db_path is not None else pd.DataFrame()
    live_lookup: dict[str, tuple[date, float, float]] = {}
    if not live.empty:
        live["date"] = pd.to_datetime(live["date"]).dt.normalize()
        for zone, rows in live.groupby("zone"):
            latest = rows.sort_values("date").iloc[-1]
            live_lookup[zone] = (pd.Timestamp(latest["date"]).date(), float(latest["zone_load_pct"]), float(latest["temp_disruption_index"]))

    forecast_rows = []
    for zone_index, zone in enumerate(ZONES):
        zone_rows = frame[frame["zone"] == zone].sort_values("date")
        demands = zone_rows["demand_units"].astype(float).to_list()
        if len(demands) < 8:
            raise ValueError(f"zone {zone} needs at least 8 history rows")
        latest = zone_rows.iloc[-1]
        signal_date = pd.Timestamp(latest["date"]).date()
        load_lag = float(latest["sim_load_pct"])
        temp_lag = float(latest["sim_temp_disruption"])
        if zone in live_lookup:
            observed_date, observed_load, observed_temp = live_lookup[zone]
            if observed_date <= signal_date and (signal_date - observed_date).days <= 3:
                load_lag, temp_lag = observed_load, observed_temp

        date_seed = int(next_date.strftime("%Y%m%d")) + seed + zone_index
        rng = np.random.default_rng(date_seed)
        forecast_row = {
            "date": next_date,
            "zone": zone,
            "lag_1": demands[-1],
            "lag_7": demands[-7],
            "rolling_7": float(np.mean(demands[-7:])),
            "day_of_week": int(next_date.dayofweek),
            "promotion_flag": int(rng.random() < 0.12),
            "weather_index": float(np.clip(rng.normal(0.5, 0.19), 0.0, 1.0)),
            "zone_load_pct_lag1": load_lag,
            "temp_disruption_index_lag1": temp_lag,
        }
        for known_zone in ZONES:
            forecast_row[f"zone_{known_zone}"] = int(zone == known_zone)
        forecast_rows.append(forecast_row)

    forecast_frame = pd.DataFrame(forecast_rows)
    predictions = np.maximum(0.0, trained["model"].predict(forecast_frame[FEATURES].astype(float)))
    forecast_frame["forecast_units"] = np.ceil(predictions).astype(int)
    return forecast_frame


def optimize_fleet(forecasts: dict[str, float], max_vehicles: int = MAX_FLEET) -> dict[str, Any]:
    """Find the minimum-cost integer van/truck allocation satisfying every zone's demand."""
    if set(forecasts) != set(ZONES):
        raise ValueError(f"forecasts must contain exactly these zones: {list(ZONES)}")
    if max_vehicles < 0:
        raise ValueError("max_vehicles must be non-negative")
    normalized = {zone: max(0, int(math.ceil(float(forecasts[zone])))) for zone in ZONES}
    if any(not math.isfinite(float(forecasts[zone])) or float(forecasts[zone]) < 0 for zone in ZONES):
        raise ValueError("forecasts must be finite and non-negative")

    options: dict[str, list[dict[str, int]]] = {}
    for zone, demand in normalized.items():
        valid = []
        for small_vans in range(max_vehicles + 1):
            for large_trucks in range(max_vehicles - small_vans + 1):
                vehicle_count = small_vans + large_trucks
                capacity = small_vans * SMALL_CAPACITY + large_trucks * LARGE_CAPACITY
                if capacity >= demand:
                    valid.append({
                        "small_vans": small_vans,
                        "large_trucks": large_trucks,
                        "allocated_capacity": capacity,
                        "vehicles": vehicle_count,
                        "cost": small_vans * SMALL_COST + large_trucks * LARGE_COST,
                    })
        if not valid:
            raise ValueError(f"zone {zone} forecast {demand} cannot be served within the fleet limit")
        options[zone] = valid

    best: tuple[int, int, tuple[dict[str, int], ...]] | None = None
    for combination in itertools.product(*(options[zone] for zone in ZONES)):
        count = sum(option["vehicles"] for option in combination)
        if count > max_vehicles:
            continue
        cost = sum(option["cost"] for option in combination)
        candidate = (cost, count, combination)
        if best is None or candidate[:2] < best[:2]:
            best = candidate
    if best is None:
        raise ValueError(f"no fleet allocation satisfies all zones with at most {max_vehicles} vehicles")

    allocations = []
    for zone, option in zip(ZONES, best[2]):
        allocations.append({
            "zone": zone,
            "forecast_units": normalized[zone],
            "small_vans": option["small_vans"],
            "large_trucks": option["large_trucks"],
            "allocated_capacity": option["allocated_capacity"],
            "vehicles": option["vehicles"],
            "cost": option["cost"],
        })
    return {"allocations": allocations, "total_vehicles": best[1], "total_cost": best[0]}


def save_dispatch_plan(
    db_path: Path | str,
    forecast_date: date | str,
    plan: dict[str, Any],
) -> str:
    path = Path(db_path)
    init_database(path)
    plan_id = str(uuid.uuid4())
    created_at = datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")
    forecast_date_text = str(forecast_date)
    with sqlite3.connect(path) as connection:
        connection.execute("PRAGMA foreign_keys = ON")
        zone_ids = dict(connection.execute("SELECT zone_name, zone_id FROM dim_zones").fetchall())
        for row in plan["allocations"]:
            connection.execute(
                """INSERT INTO fact_dispatch_plans (
                    plan_id, forecast_date, created_at_utc, zone_id, forecast_units,
                    small_vans, large_trucks, allocated_capacity, fleet_cost, total_vehicles
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (plan_id, forecast_date_text, created_at, zone_ids[row["zone"]], row["forecast_units"],
                 row["small_vans"], row["large_trucks"], row["allocated_capacity"], row["cost"], row["vehicles"]),
            )
        connection.commit()
    return plan_id


def run_forecast_optimizer(db_path: Path | str = DEFAULT_DB, seed: int = 42) -> dict[str, Any]:
    init_database(db_path)
    history = make_synthetic_history(seed=seed, days=120, db_path=db_path)
    trained = train_and_evaluate(history)
    next_day = forecast_next_day(history, trained, seed=seed, db_path=db_path)
    plan = optimize_fleet(dict(zip(next_day["zone"], next_day["forecast_units"])))
    plan_id = save_dispatch_plan(db_path, next_day["date"].iloc[0].date(), plan)
    return {
        "history": history,
        "evaluation": trained["evaluation"],
        "metrics": trained["metrics"],
        "next_day": next_day,
        "plan": plan,
        "plan_id": plan_id,
        "cutoff_date": trained["cutoff_date"],
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db-path", type=Path, default=DEFAULT_DB)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()
    result = run_forecast_optimizer(args.db_path, args.seed)
    print(f"Evaluation cutoff: {result['cutoff_date'].date()}")
    print(pd.DataFrame(result["metrics"]).T.to_string(float_format=lambda value: f"{value:.3f}"))
    print("\nNext-day forecast:")
    print(result["next_day"][["zone", "forecast_units"]].to_string(index=False))
    print(f"\nFleet cost: {result['plan']['total_cost']} | vehicles: {result['plan']['total_vehicles']} | plan: {result['plan_id']}")


if __name__ == "__main__":
    main()

import argparse
import json
import logging
import os
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import joblib
import pandas as pd
from sklearn.ensemble import IsolationForest

from app.config import DATA_DIR
from app.events import validate_event

logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))
logger = logging.getLogger(__name__)


def _read_bronze() -> list[dict[str, Any]]:
    events: list[dict[str, Any]] = []
    root = DATA_DIR / "bronze"
    if not root.exists():
        return events
    for path in sorted(root.glob("*/*/events.jsonl")):
        with path.open(encoding="utf-8") as handle:
            for line in handle:
                try:
                    event = json.loads(line)
                except json.JSONDecodeError:
                    logger.warning("Skipping malformed bronze row: %s", path)
                    continue
                event["_topic"] = path.parts[-3]
                events.append(event)
    return events


def _train_batch_model(meters: pd.DataFrame, model_dir: Path) -> dict[str, Any]:
    if len(meters) < 20:
        return {"trained": False, "reason": "at least 20 meter rows are required"}
    features = meters[["kwh", "voltage_v", "current_a", "power_factor"]].astype(float)
    model = IsolationForest(
        n_estimators=100,
        contamination=0.02,
        random_state=42,
        n_jobs=-1,
    )
    model.fit(features)
    version = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    model_dir.mkdir(parents=True, exist_ok=True)
    model_path = model_dir / f"power_theft_{version}.joblib"
    joblib.dump({"model": model, "features": list(features.columns), "version": version}, model_path)
    return {"trained": True, "version": version, "path": str(model_path), "training_rows": len(features)}


def run_batch() -> dict[str, Any]:
    events = _read_bronze()
    output = DATA_DIR
    bronze_dir = output / "bronze_parquet"
    silver_dir = output / "silver"
    gold_dir = output / "gold"
    bronze_dir.mkdir(parents=True, exist_ok=True)
    silver_dir.mkdir(parents=True, exist_ok=True)
    gold_dir.mkdir(parents=True, exist_ok=True)

    raw_frame = pd.DataFrame(events)
    if raw_frame.empty:
        result = {
            "created_at": datetime.now(timezone.utc).isoformat(),
            "bronze_rows": 0,
            "silver_rows": 0,
            "gold_rows": 0,
            "dq_checks": 0,
            "model": {"trained": False, "reason": "no bronze events found"},
        }
        (output / "batch_report.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
        logger.warning("No bronze data found; batch tables were not built")
        return result

    if "event_id" not in raw_frame.columns:
        raw_frame["event_id"] = None
    for column in ("timestamp", "kwh", "voltage_v", "current_a", "power_factor", "kw", "station_id", "session_id"):
        if column not in raw_frame.columns:
            raw_frame[column] = None
    if "_bronze_id" in raw_frame.columns:
        missing_id = raw_frame["event_id"].isna() | (raw_frame["event_id"].astype(str).str.len() == 0)
        raw_frame.loc[missing_id, "event_id"] = raw_frame.loc[missing_id, "_bronze_id"]
    raw_frame.to_parquet(bronze_dir / "events.parquet", index=False)
    frame = raw_frame.copy()
    duplicate_count = int(frame["event_id"].duplicated().sum())
    frame = frame.drop_duplicates("event_id", keep="first").copy()
    valid_flags = [
        validate_event(row, row["_topic"])[0]
        for row in frame.to_dict(orient="records")
    ]
    invalid_count = int(len(frame) - sum(valid_flags))
    frame = frame.loc[valid_flags].copy()
    frame["event_time"] = pd.to_datetime(frame["timestamp"], utc=True, errors="coerce")
    frame = frame.dropna(subset=["event_time"])
    frame["event_date"] = frame["event_time"].dt.strftime("%Y-%m-%d")
    frame.to_parquet(silver_dir / "events.parquet", index=False)

    meters = frame[frame["_topic"] == "meter_reading"].copy()
    chargers = frame[frame["_topic"] == "charger_event"].copy()
    if not meters.empty:
        meters["kwh"] = pd.to_numeric(meters["kwh"], errors="coerce")
        meters["voltage_v"] = pd.to_numeric(meters["voltage_v"], errors="coerce")
        meters["current_a"] = pd.to_numeric(meters["current_a"], errors="coerce")
        meters["power_factor"] = pd.to_numeric(meters["power_factor"], errors="coerce")
        meters = meters.dropna(subset=["kwh", "voltage_v", "current_a", "power_factor"])
        meters["hour"] = meters["event_time"].dt.floor("h")
        meters["tariff_per_kwh"] = meters["event_time"].dt.hour.map(
            lambda hour: 0.48 if 16 <= hour < 21 else 0.32
        )
        meters["estimated_cost"] = meters["kwh"] * meters["tariff_per_kwh"]
        meters["outage_flag"] = meters["voltage_v"] < 200
        gold_consumption = meters.groupby(["event_date", "feeder_id", "hour"], as_index=False).agg(
            consumption_kwh=("kwh", "sum"),
            peak_load_kw=("current_a", lambda values: float(values.max() * 0.23)),
            outage_minutes=("outage_flag", "sum"),
            meter_readings=("event_id", "count"),
            estimated_cost=("estimated_cost", "sum"),
        )
        gold_consumption.to_parquet(gold_dir / "feeder_hourly.parquet", index=False)
    else:
        gold_consumption = pd.DataFrame()
        meters = pd.DataFrame(columns=["kwh", "voltage_v", "current_a", "power_factor"])

    if not chargers.empty:
        chargers["kw"] = pd.to_numeric(chargers["kw"], errors="coerce").fillna(0)
        gold_chargers = chargers.groupby(["event_date", "station_id"], as_index=False).agg(
            charger_events=("event_id", "count"),
            average_kw=("kw", "mean"),
            active_sessions=("session_id", "nunique"),
        )
        gold_chargers.to_parquet(gold_dir / "charger_utilisation.parquet", index=False)
    else:
        gold_chargers = pd.DataFrame()

    dq_checks = [
        {
            "name": "unique_event_id",
            "passed": bool(frame["event_id"].is_unique),
            "duplicates_removed": duplicate_count,
        },
        {"name": "valid_event_schema", "passed": invalid_count == 0, "invalid_rows": invalid_count},
        {"name": "non_negative_kwh", "passed": bool(meters.empty or (meters["kwh"] >= 0).all())},
        {"name": "known_event_topic", "passed": bool(frame["_topic"].isin(["meter_reading", "charger_event"]).all())},
    ]
    model = _train_batch_model(meters, output / "models")
    result = {
        "created_at": datetime.now(timezone.utc).isoformat(),
        "bronze_rows": len(events),
        "silver_rows": len(frame),
        "gold_rows": len(gold_consumption) + len(gold_chargers),
        "dq_checks": len(dq_checks),
        "duplicate_rows_removed": duplicate_count,
        "invalid_rows_removed": invalid_count,
        "checks": dq_checks,
        "model": model,
    }
    (output / "batch_report.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
    logger.info(
        "Batch complete: bronze=%d silver=%d gold=%d dq_checks=%d model_trained=%s",
        result["bronze_rows"], result["silver_rows"], result["gold_rows"],
        result["dq_checks"], model["trained"],
    )
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description="Build GridSense Bronze/Silver/Gold tables")
    parser.add_argument("--schedule", action="store_true", help="Run once now, then at daily intervals")
    args = parser.parse_args()
    if not args.schedule:
        run_batch()
        return
    interval = max(60, int(os.getenv("BATCH_INTERVAL_SECONDS", "86400")))
    while True:
        run_batch()
        time.sleep(interval)


if __name__ == "__main__":
    main()


from datetime import datetime, timedelta, timezone
import math
from typing import Any
from uuid import uuid4


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def is_beyond_watermark(timestamp: datetime, maximum_seen: datetime, delay_seconds: int) -> bool:
    if maximum_seen <= datetime.min.replace(tzinfo=timezone.utc):
        return False
    return timestamp < maximum_seen - timedelta(seconds=delay_seconds)



def new_meter_reading(
    index: int, timestamp: datetime | None = None, peak_mode: bool = False
) -> dict[str, Any]:
    ts = timestamp or utc_now()

    meter_number = index % 20000 + 1
    transformer_number = (meter_number - 1) % 48 + 1
    feeder_number = (transformer_number - 1) % 12 + 1

    current_a = 4 + (index % 45) * 0.1
    if peak_mode or 18 <= ts.hour < 21:
        current_a *= 3.5 if transformer_number == 7 else 1.15

    return {
        "event_id": str(uuid4()),
        "event_type": "meter_reading",
        "meter_id": f"MTR-{meter_number:05d}",
        "feeder_id": f"FDR-{feeder_number:02d}",
        "transformer_id": f"TX-{transformer_number:03d}",
        "kwh": round(0.08 + (index % 30) * 0.003, 4),
        "voltage_v": round(226 + (index % 17) - 8, 2),
        "current_a": round(current_a, 2),
        "power_factor": round(0.88 + (index % 12) * 0.01, 2),
        "timestamp": ts.isoformat(),
    }


def new_charger_event(
    index: int, timestamp: datetime | None = None, session: dict[str, str] | None = None
) -> dict[str, Any]:
    ts = timestamp or utc_now()
    session = session or {}
    events = ("plug_in", "start", "stop", "fault", "unplug")
    feeder_number = index % 12 + 1
    transformer_number = index % 48 + 1
    return {
        "event_id": str(uuid4()),
        "event_type": "charger_event",
        "charger_id": f"CHG-{index % 500 + 1:04d}",
        "station_id": session.get("stationID", f"ST-{index % 41 + 1:03d}"),
        "feeder_id": f"FDR-{feeder_number:02d}",
        "transformer_id": f"TX-{transformer_number:03d}",
        "session_id": session.get("sessionID", f"SIM-{index // 5:08d}"),
        "event": events[index % len(events)],
        "kw": round(3.6 + (index % 8) * 1.2, 2),
        "soc_pct": (index * 7) % 101,
        "timestamp": ts.isoformat(),
    }


def validate_event(event: dict[str, Any], topic: str) -> tuple[bool, str | None]:
    required = {
        "meter_reading": (
            "event_id", "meter_id", "feeder_id", "transformer_id", "kwh",
            "voltage_v", "current_a", "power_factor", "timestamp",
        ),
        "charger_event": (
            "event_id", "charger_id", "station_id", "session_id", "event",
            "kw", "soc_pct", "timestamp",
        ),
    }
    if topic not in required:
        return False, "unknown_topic"
    if any(field not in event for field in required[topic]):
        return False, "missing_field"
    if not isinstance(event["event_id"], str) or not event["event_id"].strip():
        return False, "invalid_event_id"
    try:
        datetime.fromisoformat(str(event["timestamp"]))
    except (TypeError, ValueError):
        return False, "invalid_timestamp"
    numeric_fields = (
        ("kwh", "voltage_v", "current_a", "power_factor")
        if topic == "meter_reading"
        else ("kw", "soc_pct")
    )
    try:
        measurements = [float(event[name]) for name in numeric_fields]
        if any(not math.isfinite(value) for value in measurements):
            return False, "invalid_measurement"
        if any(value < 0 for value in measurements):
            return False, "negative_measurement"
    except (TypeError, ValueError):
        return False, "invalid_measurement"
    if topic == "meter_reading" and not 0 <= float(event["power_factor"]) <= 1:
        return False, "invalid_power_factor"
    if topic == "charger_event":
        if not 0 <= float(event["soc_pct"]) <= 100:
            return False, "invalid_soc"
        if event["event"] not in {"plug_in", "start", "stop", "fault", "unplug"}:
            return False, "invalid_charger_event"
    return True, None


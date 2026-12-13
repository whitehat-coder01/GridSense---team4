import asyncio
import json
import logging
import os
from collections import deque
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse
from pydantic import BaseModel, Field
from redis.asyncio import Redis
from redis.exceptions import RedisError
from urllib.error import URLError

from app.beacon import (
    build_beacon_payload,
    load_batch_report,
    parse_live_metrics,
    post_beacon,
)
from app.config import (
    DATA_DIR,
    REDIS_URL,
    SAARTHI_API_KEY,
    SAARTHI_BEACON_ENABLED,
    SAARTHI_BEACON_KEY,
)

logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))
logger = logging.getLogger(__name__)
WEB_DIR = Path(__file__).resolve().parent.parent / "web"
redis: Redis
websocket_clients = 0
e2e_latencies: deque[float] = deque(maxlen=2000)
e2e_event_ids: deque[str] = deque()
e2e_seen_event_ids: set[str] = set()


@asynccontextmanager
async def lifespan(_: FastAPI):
    if SAARTHI_BEACON_ENABLED and (not SAARTHI_BEACON_KEY or not SAARTHI_API_KEY):
        raise RuntimeError(
            "SAARTHI_BEACON_ENABLED requires SAARTHI_BEACON_KEY and SAARTHI_API_KEY"
        )
    global redis
    redis = Redis.from_url(REDIS_URL, decode_responses=True)
    reporter: asyncio.Task[None] | None = None
    if SAARTHI_BEACON_ENABLED:
        reporter = asyncio.create_task(_beacon_loop())
    try:
        yield
    finally:
        if reporter is not None:
            reporter.cancel()
            try:
                await reporter
            except asyncio.CancelledError:
                pass
        await redis.aclose()


app = FastAPI(title="GridSense", version="0.1.0", lifespan=lifespan)


class BookingRequest(BaseModel):
    meter_id: str = Field(default="MTR-00001", min_length=3, max_length=32)
    station_id: str = Field(min_length=2, max_length=32)
    slot: str = Field(min_length=1, max_length=64)


async def _load_json_hash(key: str) -> list[dict[str, Any]]:
    entries = await redis.hgetall(key)
    return [json.loads(value) for value in entries.values()]



async def _metrics() -> dict[str, Any]:
    values = parse_live_metrics(await redis.hgetall("grid:metrics"))

    worker_keys = await redis.smembers("grid:workers")
    workers = []

    for key in worker_keys:
        worker = await redis.hgetall(key)
        if worker:
            workers.append(worker)
        else:
            # Remove expired worker names from the registry.
            await redis.srem("grid:workers", key)

    for name in (
        "stream_eps",
        "hot_writes_ps",
        "ai_scored_ps",
        "consumer_lag",
        "partitions",
    ):
        total = sum(float(worker.get(name, 0)) for worker in workers)
        values[name] = (
            int(total)
            if name in ("consumer_lag", "partitions")
            else round(total, 2)
        )

    values["ai_p95_ms"] = max(
        (float(worker.get("ai_p95_ms", 0)) for worker in workers),
        default=0.0,
    )
    values["ws_clients"] = websocket_clients
    values["e2e_p95_ms"] = _p95(e2e_latencies)

    return values

async def _beacon_loop() -> None:
    while True:
        await asyncio.sleep(10)
        try:
            metrics = await _metrics()
            report = load_batch_report(DATA_DIR / "batch_report.json")
            payload = build_beacon_payload(metrics, report, SAARTHI_BEACON_KEY)
            await asyncio.to_thread(post_beacon, payload, SAARTHI_API_KEY)
        except (OSError, RuntimeError, TypeError, ValueError, RedisError, URLError):
            logger.exception("Saarthi beacon submission failed")


def _p95(values: deque[float]) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    return round(ordered[min(int(len(ordered) * 0.95), len(ordered) - 1)], 3)


def _record_push_latency(snapshot: dict[str, Any]) -> None:
    for event in snapshot["recent_events"]:
        event_id = event.get("event_id")
        if not event_id or event_id in e2e_seen_event_ids:
            continue
        ingested_at = event.get("ingested_at")
        if not ingested_at:
            continue
        if len(e2e_event_ids) == e2e_latencies.maxlen:
            e2e_seen_event_ids.remove(e2e_event_ids.popleft())
            e2e_latencies.popleft()
        e2e_event_ids.append(event_id)
        e2e_seen_event_ids.add(event_id)
        event_time = datetime.fromisoformat(ingested_at)
        if event_time.tzinfo is None:
            event_time = event_time.replace(tzinfo=timezone.utc)
        e2e_latencies.append(max(
            0.0,
            (datetime.now(timezone.utc) - event_time).total_seconds() * 1000,
        ))
    snapshot["metrics"]["e2e_p95_ms"] = _p95(e2e_latencies)


async def _snapshot() -> dict[str, Any]:
    transformers, feeders, alerts, recent = await asyncio.gather(
        _load_json_hash("grid:transformers"),
        _load_json_hash("grid:feeders"),
        redis.lrange("grid:alerts", 0, 19),
        redis.lrange("grid:recent_events", 0, 49),
    )
    return {
        "metrics": await _metrics(),
        "transformers": sorted(transformers, key=lambda item: item["transformer_id"]),
        "feeders": sorted(feeders, key=lambda item: item["feeder_id"]),
        "alerts": [json.loads(item) for item in alerts],
        "recent_events": [json.loads(item) for item in recent],
    }


@app.get("/health")
async def health() -> dict[str, str]:
    await redis.ping()
    return {"status": "ok"}


@app.get("/")
async def home():
    return FileResponse(WEB_DIR / "ops.html")


@app.get("/consumer")
async def consumer_page():
    return FileResponse(WEB_DIR / "consumer.html")


@app.get("/ops")
async def ops_page():
    return FileResponse(WEB_DIR / "ops.html")


@app.get("/assets.css")
async def dashboard_styles():
    return FileResponse(WEB_DIR / "assets.css", media_type="text/css")


@app.get("/dashboard.js")
async def dashboard_script():
    return FileResponse(WEB_DIR / "dashboard.js", media_type="application/javascript")


@app.get("/api/ops")
async def get_ops() -> dict[str, Any]:
    return await _snapshot()


@app.get("/api/consumer")
async def get_consumer(meter_id: str = "MTR-00001") -> dict[str, Any]:
    recent = await redis.lrange("grid:recent_events", 0, 999)
    events = [json.loads(item) for item in recent]
    meter_events = [
        item for item in events
        if item.get("event_type") == "meter_reading" and item.get("meter_id") == meter_id
    ]
    kwh = sum(float(item.get("kwh", 0)) for item in meter_events)
    latest = meter_events[0] if meter_events else {}
    transformers = await _load_json_hash("grid:transformers")
    tariff = 0.48 if any(item.get("throttled") for item in transformers) else 0.32
    return {
        "meter_id": meter_id,
        "kwh_today": round(kwh, 3),
        "estimated_bill": round(kwh * tariff, 2),
        "tariff_per_kwh": tariff,
        "latest": latest,
        "charger_status": "charging slowed" if any(item.get("throttled") for item in transformers) else "normal",
        "bookings": [json.loads(item) for item in await redis.lrange(f"grid:bookings:{meter_id}", 0, 9)],
    }


@app.post("/api/bookings", status_code=201)
async def create_booking(request: BookingRequest) -> dict[str, Any]:
    booking = {
        "meter_id": request.meter_id,
        "station_id": request.station_id,
        "slot": request.slot,
        "status": "confirmed",
    }
    await redis.lpush(f"grid:bookings:{request.meter_id}", json.dumps(booking))
    await redis.ltrim(f"grid:bookings:{request.meter_id}", 0, 9)
    await redis.publish("grid:updates", json.dumps({"type": "booking", "meter_id": request.meter_id}))
    return booking


@app.websocket("/ws/live")
async def live_updates(websocket: WebSocket) -> None:
    global websocket_clients
    await websocket.accept()
    websocket_clients += 1
    pubsub = redis.pubsub()
    try:
        await pubsub.subscribe("grid:updates")
        snapshot = await _snapshot()
        _record_push_latency(snapshot)
        await websocket.send_json({"type": "connected", "snapshot": snapshot})
        while True:
            message = await pubsub.get_message(ignore_subscribe_messages=True, timeout=1.0)
            if message and message["type"] == "message":
                snapshot = await _snapshot()
                _record_push_latency(snapshot)
                await websocket.send_json({"type": "update", "snapshot": snapshot})
            else:
                await asyncio.sleep(0.1)
    except WebSocketDisconnect:
        logger.info("Live dashboard disconnected")
    finally:
        websocket_clients -= 1
        await pubsub.aclose()


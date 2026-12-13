import json
import logging
import os
import socket
import time
from collections import defaultdict, deque
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from uuid import uuid4

from kafka import ConsumerRebalanceListener, KafkaConsumer
from kafka.errors import KafkaError
from kafka.structs import OffsetAndMetadata, TopicPartition
from redis import Redis

from app.config import (
    CHARGER_TOPIC,
    DATA_DIR,
    KAFKA_BOOTSTRAP_SERVERS,
    METER_TOPIC,
    REDIS_URL,
    TOPICS,
    WATERMARK_DELAY_SECONDS,
)
from app.events import is_beyond_watermark, validate_event
from app.kafka_utils import ensure_topics

logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))
logger = logging.getLogger(__name__)


def _offset_metadata(offset: int) -> OffsetAndMetadata:
    # kafka-python 2.1+ added a third field, leader_epoch.
    if "leader_epoch" in OffsetAndMetadata._fields:
        return OffsetAndMetadata(offset, "", -1)
    return OffsetAndMetadata(offset, "")


class _CommitOnRevoke(ConsumerRebalanceListener):
    """Commit finished work before partitions move to another consumer."""

    def __init__(self, processor: "StreamProcessor") -> None:
        self.processor = processor

    def on_partitions_revoked(self, revoked: Any) -> None:
        self.processor._commit_pending_offsets()
        for partition in revoked:
            self.processor.pending_offsets.pop(partition, None)

    def on_partitions_assigned(self, assigned: Any) -> None:
        # Another worker may have updated this state since we last saw it.
        self.processor._reload_state()


class StreamProcessor:
    def __init__(self) -> None:
        self.redis = Redis.from_url(REDIS_URL, decode_responses=True)
        self.consumer: KafkaConsumer | None = None
        self.meter_kw: dict[str, float] = {}
        self.meter_time: dict[str, datetime] = {}
        self.transformer_kw: dict[str, float] = {}
        self.transformer_throttled: dict[str, bool] = {}
        self.transformer_history: dict[str, deque[tuple[datetime, float]]] = defaultdict(
            lambda: deque(maxlen=15)
        )
        self.window_load: dict[tuple[str, datetime], float] = defaultdict(float)
        self.window_count: dict[tuple[str, datetime], int] = defaultdict(int)
        self.max_event_time = datetime.min.replace(tzinfo=timezone.utc)
        self.files: dict[tuple[str, str], Any] = {}
        self.totals = {"processed_total": 0, "valid_total": 0, "duplicates": 0, "invalid": 0}
        self.ai_latencies: deque[float] = deque(maxlen=2000)
        self.ai_score_times: deque[float] = deque()
        self.last_flush = time.monotonic()
        self.last_publish = time.monotonic()
        self.last_metrics = time.monotonic()
        self.last_lag_check = 0.0
        self.last_valid_count = 0
        self.last_processed_count = 0
        self.batch_id = 0
        self.pending_offsets: dict[TopicPartition, int] = {}
        self.batches_since_commit = 0
        self.commit_interval_batches = 10
        self.worker_key = f"grid:worker:{socket.gethostname()}"
        self.sent_totals = dict(self.totals)
        self.consumer_lag = 0
        self.feeder_update_lock = "grid:feeders:update_lock"


    def _commit_pending_offsets(self) -> float:
        if self.consumer is None or not self.pending_offsets:
            return 0.0

        offsets = {
            partition: _offset_metadata(offset)
            for partition, offset in self.pending_offsets.items()
        }

        started = time.monotonic()
        try:
            self.consumer.commit(offsets=offsets)
        except KafkaError:
            # Keep the offsets and retry later; Redis dedup covers any redelivery.
            logger.warning("Offset commit failed", exc_info=True)
            return (time.monotonic() - started) * 1000
        commit_ms = (time.monotonic() - started) * 1000

        self.pending_offsets.clear()
        self.batches_since_commit = 0
        return commit_ms

    
    def _restore_state(self) -> None:
        metrics = self.redis.hgetall("grid:metrics")
        for key in self.totals:
            if key in metrics:
                self.totals[key] = int(metrics[key])
        self.last_valid_count = self.totals["valid_total"]
        self.last_processed_count = self.totals["processed_total"]
        self.sent_totals = dict(self.totals)
        self._reload_state()

    def _reload_state(self) -> None:
        self.meter_kw.clear()
        self.meter_time.clear()
        self.transformer_kw.clear()
        self.transformer_throttled.clear()
        state = self.redis.hgetall("grid:transformers")
        for transformer_id, raw in state.items():
            transformer = json.loads(raw)
            self.transformer_kw[transformer_id] = float(transformer.get("load_kw", 0))
            self.transformer_throttled[transformer_id] = bool(transformer.get("throttled", False))

    def _meter_load(self, event: dict[str, Any]) -> float:
        meter_id = event["meter_id"]
        previous = self.meter_kw.get(meter_id)
        if previous is None:
            stored = self.redis.hget("grid:meter_loads", meter_id)
            previous = float(stored) if stored is not None else 0.0
        current = float(event["voltage_v"]) * float(event["current_a"]) * float(
            event["power_factor"]
        ) / 1000
        self.meter_kw[meter_id] = current
        return current - previous

    def _meter_timestamp(self, meter_id: str) -> datetime | None:
        cached = self.meter_time.get(meter_id)
        if cached is not None:
            return cached
        stored = self.redis.hget("grid:meter_load_times", meter_id)
        if stored is None:
            return None
        timestamp = datetime.fromisoformat(stored)
        if timestamp.tzinfo is None:
            timestamp = timestamp.replace(tzinfo=timezone.utc)
        self.meter_time[meter_id] = timestamp
        return timestamp

    def _append_bronze(self, topic: str, event: dict[str, Any]) -> None:
        try:
            event_date = datetime.fromisoformat(str(event.get("timestamp", ""))).date().isoformat()
        except ValueError:
            event_date = datetime.now(timezone.utc).date().isoformat()
        key = (topic, event_date)
        handle = self.files.get(key)
        if handle is None:
            path = DATA_DIR / "bronze" / topic / f"date={event_date}" / "events.jsonl"
            path.parent.mkdir(parents=True, exist_ok=True)
            handle = path.open("a", encoding="utf-8", buffering=1024 * 1024)
            self.files[key] = handle
        raw_event = dict(event)
        raw_event["_bronze_id"] = str(uuid4())
        handle.write(json.dumps(raw_event, separators=(",", ":")) + "\n")

    def _window_update(self, feeder_id: str, timestamp: datetime, load_kw: float) -> None:
        window_start = timestamp.replace(second=0, microsecond=0)
        key = (feeder_id, window_start)
        self.window_load[key] += load_kw
        self.window_count[key] += 1

    def _close_windows(self, watermark: datetime) -> list[dict[str, Any]]:
        closed = []
        for (feeder_id, window_start), load_sum in list(self.window_load.items()):
            window_end = window_start + timedelta(minutes=1)
            if window_end > watermark:
                continue
            count = self.window_count.pop((feeder_id, window_start))
            average_kw = load_sum / max(count, 1)
            closed.append({
                "feeder_id": feeder_id,
                "window_start": window_start.isoformat(),
                "window_end": window_end.isoformat(),
                "average_kw": round(average_kw, 3),
                "reading_count": count,
            })
            del self.window_load[(feeder_id, window_start)]
        return closed

    def _score_forecast(
        self, transformer_id: str, load_kw: float, capacity_kw: float
    ) -> tuple[float, float]:
        started = time.perf_counter()
        history = self.transformer_history[transformer_id]
        now = datetime.now(timezone.utc)
        if history and (now - history[-1][0]).total_seconds() < 60:
            history[-1] = (history[-1][0], load_kw)
        else:
            history.append((now, load_kw))
        if len(history) > 1:
            elapsed_minutes = max(
                (history[-1][0] - history[0][0]).total_seconds() / 60, 1
            )
            trend = (history[-1][1] - history[0][1]) / elapsed_minutes
        else:
            trend = 0.0
        forecast = min(capacity_kw * 1.25, max(0.0, load_kw + trend * 15))
        return forecast, (time.perf_counter() - started) * 1000

    def _accept_event_time(self, event: dict[str, Any], pipeline: Any) -> bool:
        timestamp = datetime.fromisoformat(event["timestamp"])
        if timestamp.tzinfo is None:
            timestamp = timestamp.replace(tzinfo=timezone.utc)
        previous_max = self.max_event_time
        if timestamp < previous_max:
            pipeline.hincrby("grid:metrics", "late_events_total", 1)
        if is_beyond_watermark(timestamp, previous_max, WATERMARK_DELAY_SECONDS):
            pipeline.hincrby("grid:metrics", "late_dropped_total", 1)
            return False
        self.max_event_time = max(previous_max, timestamp)
        event["_event_timestamp"] = timestamp.isoformat()
        return True

    def _process_meter(self, event: dict[str, Any], pipeline: Any) -> None:
        if not self._accept_event_time(event, pipeline):
            return
        timestamp = datetime.fromisoformat(event["_event_timestamp"])

        meter_id = event["meter_id"]
        previous_meter_time = self._meter_timestamp(meter_id)
        if previous_meter_time is not None and timestamp < previous_meter_time:
            self._window_update(
                event["feeder_id"],
                timestamp,
                self.transformer_kw.get(event["transformer_id"], 0.0),
            )
            pipeline.hincrby("grid:metrics", "late_stale_meter_total", 1)
            return

        delta = self._meter_load(event)
        transformer_id = event["transformer_id"]
        feeder_id = event["feeder_id"]
        self.meter_time[meter_id] = timestamp
        load_kw = max(0.0, self.transformer_kw.get(transformer_id, 0.0) + delta)
        self.transformer_kw[transformer_id] = load_kw

        capacity_kw = 850.0 + (int(transformer_id.rsplit("-", 1)[-1]) % 5) * 100
        forecast_kw, inference_ms = self._score_forecast(transformer_id, load_kw, capacity_kw)
        self.ai_latencies.append(inference_ms)
        self.ai_score_times.append(time.monotonic())
        transformer_state = {
            "transformer_id": transformer_id,
            "feeder_id": feeder_id,
            "load_kw": round(load_kw, 3),
            "capacity_kw": capacity_kw,
            "load_pct": round(load_kw / capacity_kw * 100, 2),
            "forecast_15m_kw": round(forecast_kw, 3),
            "overloaded": load_kw >= capacity_kw,
            "throttled": load_kw >= capacity_kw * 0.9,
            "timestamp": timestamp.isoformat(),
        }
        transformer_state["driver_message"] = (
            "Charging slowed to protect local transformer"
            if transformer_state["throttled"]
            else "Charging normally"
        )
        if self.transformer_throttled.get(transformer_id) != transformer_state["throttled"]:
            pipeline.hset("grid:charger_controls", transformer_id, json.dumps({
                "transformer_id": transformer_id,
                "charging_limit_pct": 50 if transformer_state["throttled"] else 100,
                "driver_message": transformer_state["driver_message"],
                "timestamp": timestamp.isoformat(),
            }))
            self.transformer_throttled[transformer_id] = transformer_state["throttled"]
        pipeline.hset("grid:meter_loads", event["meter_id"], self.meter_kw[event["meter_id"]])
        pipeline.hset("grid:meter_load_times", event["meter_id"], timestamp.isoformat())
        pipeline.hset("grid:transformers", transformer_id, json.dumps(transformer_state))
        pipeline.set(f"grid:meter:{event['meter_id']}", json.dumps(event), ex=86400)
        self._window_update(feeder_id, timestamp, load_kw)

        if float(event["kwh"]) == 0:
            pipeline.lpush("grid:alerts", json.dumps({
                "type": "possible_tamper",
                "severity": "warning",
                "message": f"{event['meter_id']} reported zero while feeder remains energized",
                "feeder_id": feeder_id,
                "timestamp": timestamp.isoformat(),
            }))
            pipeline.ltrim("grid:alerts", 0, 199)
        if transformer_state["throttled"]:
            pipeline.hincrby("grid:metrics", "throttle_events", 1)
        if transformer_state["overloaded"]:
            pipeline.lpush("grid:alerts", json.dumps({
                "type": "transformer_overload",
                "severity": "critical",
                "message": f"{transformer_id} exceeded rated capacity",
                "feeder_id": feeder_id,
                "timestamp": timestamp.isoformat(),
            }))
            pipeline.ltrim("grid:alerts", 0, 199)

    def _process_charger(self, event: dict[str, Any], pipeline: Any) -> None:
        if not self._accept_event_time(event, pipeline):
            return
        transformer_id = event.get("transformer_id")
        throttled = self.transformer_throttled.get(transformer_id, False)
        enriched = {
            **event,
            "charging_limit_pct": 50 if throttled else 100,
            "driver_message": (
                "Charging slowed to protect local transformer"
                if throttled
                else "Charging normally"
            ),
        }
        pipeline.set(f"grid:charger:{event['charger_id']}", json.dumps(enriched), ex=86400)
        pipeline.hincrby("grid:charger_events", event["event"], 1)

    def _update_feeders(self, pipeline: Any) -> None:
        feeder_totals: dict[str, float] = defaultdict(float)
        # Read from Redis so that every worker's transformers are included.
        for transformer_id, raw in self.redis.hgetall("grid:transformers").items():
            load = float(json.loads(raw).get("load_kw", 0))
            feeder_id = f"FDR-{(int(transformer_id.rsplit('-', 1)[-1]) - 1) % 12 + 1:02d}"
            feeder_totals[feeder_id] += load
        for feeder_id, load in feeder_totals.items():
            capacity = 2400 + (int(feeder_id.rsplit("-", 1)[-1]) % 4) * 250
            pipeline.hset("grid:feeders", feeder_id, json.dumps({
                "feeder_id": feeder_id,
                "load_kw": round(load, 3),
                "capacity_kw": capacity,
                "load_pct": round(load / capacity * 100, 2),
                "overloaded": load >= capacity,
            }))

    def run(self) -> None:
        ensure_topics()
        self._restore_state()
        self.consumer = KafkaConsumer(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            group_id=os.getenv("KAFKA_GROUP_ID", "gridsense-stream-v1"),
            fetch_max_bytes=50 * 1024 * 1024,
            max_partition_fetch_bytes=10 * 1024 * 1024,
            receive_message_max_bytes=60 * 1024 * 1024,
            enable_auto_commit=False,
            auto_offset_reset="earliest",
            max_poll_records=1000,
            value_deserializer=lambda raw: raw,
            session_timeout_ms=10000,
            heartbeat_interval_ms=3000,
            consumer_timeout_ms=0,
        )
        self.consumer.subscribe(list(TOPICS), listener=_CommitOnRevoke(self))
        logger.info("Stream processor subscribed to %s", TOPICS)
        try:
            while True:
                batch_started = time.monotonic()
                poll_started = time.monotonic()
                records = self.consumer.poll(timeout_ms=1000, max_records=1000)
                batch = [record for partition_records in records.values() for record in partition_records]
                poll_ms = (time.monotonic() - poll_started) * 1000
                if not batch:
                    self._flush_files()
                    self._commit_pending_offsets()
                    continue
                events = []
                for record in batch:
                    try:
                        event = json.loads(record.value.decode("utf-8"))
                        events.append(event if isinstance(event, dict) else {})
                    except (AttributeError, UnicodeDecodeError, json.JSONDecodeError):
                        events.append({})
                dedup_keys = [
                    event.get("event_id") or f"{record.topic}:{record.partition}:{record.offset}"
                    for record, event in zip(batch, events)
                ]
                dedup_started = time.monotonic()
                dedup_redis_keys = [f"grid:dedup:{key}" for key in dedup_keys]
                stored_duplicates = self.redis.mget(dedup_redis_keys)
                dedup_ms = (time.monotonic() - dedup_started) * 1000
                processing_started = time.monotonic()
                seen_in_batch: set[str] = set()
                is_duplicate = []
                for key, stored in zip(dedup_keys, stored_duplicates):
                    is_duplicate.append(bool(stored) or key in seen_in_batch)
                    seen_in_batch.add(key)
                write_pipe = self.redis.pipeline(transaction=True)
                for record, event, dedup_key, duplicate in zip(batch, events, dedup_keys, is_duplicate):
                    if duplicate:
                        self.totals["duplicates"] += 1
                        continue
                    topic = record.topic
                    self.totals["processed_total"] += 1
                    write_pipe.set(f"grid:dedup:{dedup_key}", "1", ex=86400)
                    self._append_bronze(topic, event)
                    event.setdefault("ingested_at", datetime.now(timezone.utc).isoformat())
                    valid, reason = validate_event(event, topic)
                    if not valid:
                        self.totals["valid_total"] += 1
                        event["processed_at"] = datetime.now(timezone.utc).isoformat()
                        write_pipe.lpush("grid:recent_events", json.dumps(event))
                        continue
                    self.totals["valid_total"] += 1
                    write_pipe.lpush("grid:recent_events", json.dumps(event))
                    write_pipe.ltrim("grid:recent_events", 0, 999)
                    if topic == METER_TOPIC:
                        self._process_meter(event, write_pipe)
                    elif topic == CHARGER_TOPIC:
                        self._process_charger(event, write_pipe)

                processing_ms = (time.monotonic() - processing_started) * 1000
                self.batch_id += 1
                # Add this worker's share instead of overwriting the other workers'.
                for name, value in self.totals.items():
                    write_pipe.hincrby("grid:metrics", name, value - self.sent_totals[name])
                self.sent_totals = dict(self.totals)
                write_pipe.hset("grid:metrics", "last_event_at", datetime.now(timezone.utc).isoformat())
                elapsed = max(time.monotonic() - self.last_metrics, 0.001)
                now = time.monotonic()
                while self.ai_score_times and self.ai_score_times[0] < now - 10:
                    self.ai_score_times.popleft()
                assignments = self.consumer.assignment() if self.consumer is not None else set()
                if time.monotonic() - self.last_lag_check >= 10 and assignments:
                    offsets = self.consumer.end_offsets(assignments)
                    self.consumer_lag = sum(
                        max(0, end_offset - (self.consumer.position(partition) or 0))
                        for partition, end_offset in offsets.items()
                    )
                    self.last_lag_check = time.monotonic()
                write_pipe.hset(self.worker_key, mapping={
                    "ai_p95_ms": self._p95(self.ai_latencies),
                    "consumer_lag": self.consumer_lag,
                    "stream_eps": round((self.totals["valid_total"] - self.last_valid_count) / elapsed, 2),
                    "hot_writes_ps": round(
                        (self.totals["valid_total"] - self.last_valid_count) / elapsed, 2
                    ),
                    "ai_scored_ps": round(len(self.ai_score_times) / 10, 2),
                    "partitions": len(assignments),
                })
                write_pipe.expire(self.worker_key, 15)
                write_pipe.sadd("grid:workers", self.worker_key)
                self.last_valid_count = self.totals["valid_total"]
                self.last_processed_count = self.totals["processed_total"]
                self.last_metrics = time.monotonic()
                # No window exists until an event is accepted, and subtracting
                # from datetime.min would raise OverflowError.
                closed_windows = []
                if self.window_load:
                    watermark = self.max_event_time - timedelta(seconds=WATERMARK_DELAY_SECONDS)
                    closed_windows = self._close_windows(watermark)
                for window in closed_windows:
                    write_pipe.lpush("grid:windows", json.dumps(window))
                write_pipe.ltrim("grid:windows", 0, 9999)

                now = time.monotonic()
                if now - self.last_publish >= 0.2 or self.batch_id % 100 == 0:
                    update = {"type": "grid_update", "timestamp": datetime.now(timezone.utc).isoformat()}
                    write_pipe.publish("grid:updates", json.dumps(update))
                    self.last_publish = now
                flush_started = time.monotonic()
                self._flush_files(force=True)
                flush_ms = (time.monotonic() - flush_started) * 1000

                redis_started = time.monotonic()
                write_pipe.execute()
                redis_ms = (time.monotonic() - redis_started) * 1000

                if self.redis.set(
                    self.feeder_update_lock,
                    self.worker_key,
                    nx=True,
                    ex=10,
                ):
                    feeder_pipe = self.redis.pipeline(transaction=False)
                    self._update_feeders(feeder_pipe)
                    feeder_pipe.execute()

                # Only mark records done after Redis has accepted the batch.
                for partition, partition_records in records.items():
                    self.pending_offsets[partition] = partition_records[-1].offset + 1
                self.batches_since_commit += 1
                commit_ms = 0.0
                if self.batches_since_commit >= self.commit_interval_batches:
                    commit_ms = self._commit_pending_offsets()

                if self.batch_id % 100 == 0:
                    total_ms = (time.monotonic() - batch_started) * 1000
                    logger.info(
                        "PERF batch=%s records=%s poll_ms=%.2f "
                        "dedup_ms=%.2f processing_ms=%.2f flush_ms=%.2f "
                        "redis_ms=%.2f commit_ms=%.2f total_ms=%.2f",
                        self.batch_id, len(batch), poll_ms, dedup_ms,
                        processing_ms, flush_ms, redis_ms, commit_ms, total_ms,
                    )

                self._flush_files()
        finally:
            if self.consumer is not None:
                self._commit_pending_offsets()
                self.consumer.close()
            self.redis.close()
            for handle in self.files.values():
                handle.close()

    def _flush_files(self, force: bool = False) -> None:
        if not force and time.monotonic() - self.last_flush < 1:
            return
        for handle in self.files.values():
            handle.flush()
        self.last_flush = time.monotonic()

    @staticmethod
    def _p95(values: deque[float]) -> float:
        if not values:
            return 0.0
        ordered = sorted(values)
        return round(ordered[min(int(len(ordered) * 0.95), len(ordered) - 1)], 3)


if __name__ == "__main__":
    StreamProcessor().run()


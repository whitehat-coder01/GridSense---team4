
import json
import logging
import os
import random
import time
from datetime import timedelta
from pathlib import Path

from kafka import KafkaProducer
from kafka.errors import KafkaError
from redis import Redis

from app.config import CHARGER_TOPIC, KAFKA_BOOTSTRAP_SERVERS, METER_TOPIC, REDIS_URL
from app.events import new_charger_event, new_meter_reading, utc_now
from app.kafka_utils import ensure_topics

logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))
logger = logging.getLogger(__name__)


def load_sessions() -> list[dict[str, str]]:
    path = Path(__file__).resolve().parent.parent / "caltech_ev_sessions.csv"
    if not path.exists():
        return []
    import csv
    with path.open(newline="", encoding="utf-8") as handle:
        return list(csv.DictReader(handle))


def main() -> None:
    target_eps = max(1, int(os.getenv("SIMULATOR_EPS", "20")))
    duplicate_rate = float(os.getenv("SIMULATOR_DUPLICATE_RATE", "0.01"))
    late_rate = float(os.getenv("SIMULATOR_LATE_RATE", "0.02"))
    noise_rate = float(os.getenv("SIMULATOR_NOISE_RATE", "0.03"))
    peak_mode = os.getenv("SIMULATOR_PEAK_MODE", "false").strip().lower() in {
        "1", "true", "yes", "on"
    }

    for name, rate in (
        ("SIMULATOR_DUPLICATE_RATE", duplicate_rate),
        ("SIMULATOR_LATE_RATE", late_rate),
        ("SIMULATOR_NOISE_RATE", noise_rate),
    ):
        if not 0 <= rate <= 1:
            raise ValueError(f"{name} must be between 0 and 1")

    ensure_topics()

    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        acks="all",
        retries=10,
        linger_ms=10,
        batch_size=65536,
        compression_type="lz4",
        value_serializer=lambda value: json.dumps(
            value, separators=(",", ":")
        ).encode(),
        key_serializer=lambda value: value.encode(),
    )

    metrics_store = Redis.from_url(REDIS_URL, decode_responses=True)
    sessions = load_sessions()

    logger.info("Simulator running at target %s events/s", target_eps)

    sequence = 0
    emitted = 0
    produced_total = int(
        metrics_store.hget("grid:metrics", "produced_total") or 0
    )
    delivered = [0]

    def on_delivery(_metadata):
        delivered[0] += 1

    def on_delivery_failure(error):
        logger.error("Kafka delivery failed: %s", error)

    def publish(topic: str, key: str, value: dict) -> None:
        nonlocal emitted, produced_total

        future = producer.send(topic, key=key, value=value)
        future.add_callback(on_delivery)
        future.add_errback(on_delivery_failure)

        emitted += 1
        produced_total += 1

    batch_size = 100
    batch_interval = batch_size / target_eps

    last_report = time.monotonic()
    next_batch = last_report

    try:
        while True:
            batch_start = time.monotonic()

            for _ in range(batch_size):
                event_time = utc_now()
                ingested_at = event_time.isoformat()

                if random.random() < late_rate:
                    event_time -= timedelta(seconds=random.randint(130, 900))

                if sequence % 2 == 0:
                    event = new_meter_reading(
                        sequence // 2, event_time, peak_mode
                    )
                    topic = METER_TOPIC

                    if random.random() < noise_rate:
                        event["voltage_v"] = round(
                            random.uniform(185, 265), 2
                        )
                else:
                    session = random.choice(sessions) if sessions else None
                    event = new_charger_event(
                        sequence // 2, event_time, session
                    )
                    topic = CHARGER_TOPIC

                    if random.random() < noise_rate:
                        event["soc_pct"] = random.randint(0, 100)

                event["ingested_at"] = ingested_at
                key = (
                    event.get("transformer_id")
                    or event.get("meter_id", event.get("charger_id"))
                )

                try:
                    publish(topic, key, event)

                    if random.random() < duplicate_rate:
                        publish(topic, key, event.copy())

                except KafkaError:
                    logger.exception("Kafka publish failed")
                    time.sleep(1)

                sequence += 1

            now = time.monotonic()

            if now - last_report >= 10:
                producer.flush(timeout=5)

                elapsed = now - last_report
                simulator_rate = emitted / elapsed

                metrics_store.hset("grid:metrics", mapping={
                    "sim_eps": round(simulator_rate, 2),
                    "kafka_eps": round(delivered[0] / elapsed, 2),
                    "produced_total": produced_total,
                })

                logger.info(
                    "sim_eps=%.1f produced_total=%d",
                    simulator_rate,
                    produced_total,
                )

                emitted = 0
                delivered[0] = 0
                last_report = now

            next_batch += batch_interval
            wait = next_batch - time.monotonic()

            if wait > 0:
                time.sleep(wait)
            elif wait < -1:
                next_batch = time.monotonic()

    finally:
        producer.flush(timeout=10)
        producer.close()
        metrics_store.close()


if __name__ == "__main__":
    main()

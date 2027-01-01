import os
from pathlib import Path


KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "localhost:19092,localhost:29092,localhost:39092",
)
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
DATA_DIR = Path(os.getenv("DATA_DIR", "data"))
SAARTHI_BEACON_ENABLED = os.getenv("SAARTHI_BEACON_ENABLED", "false").lower() == "true"
SAARTHI_BEACON_KEY = os.getenv("SAARTHI_BEACON_KEY", "")
SAARTHI_API_KEY = os.getenv("SAARTHI_API_KEY", "")
METER_TOPIC = "meter_reading"
CHARGER_TOPIC = "charger_event"
TOPICS = (METER_TOPIC, CHARGER_TOPIC)
PARTITIONS = int(os.getenv("KAFKA_PARTITIONS", "3"))

if PARTITIONS < 1:
    raise ValueError("KAFKA_PARTITIONS must be at least 1")
REPLICATION_FACTOR = int(os.getenv("KAFKA_REPLICATION_FACTOR", "3"))
WATERMARK_DELAY_SECONDS = 120

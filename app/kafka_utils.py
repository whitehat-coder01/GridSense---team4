import logging
import time

from kafka import KafkaAdminClient, KafkaConsumer
from kafka.admin import NewTopic
from kafka.errors import TopicAlreadyExistsError

from app.config import (
    KAFKA_BOOTSTRAP_SERVERS,
    PARTITIONS,
    REPLICATION_FACTOR,
    TOPICS,
)

logger = logging.getLogger(__name__)


def ensure_topics(timeout_seconds: int = 120) -> None:
    deadline = time.monotonic() + timeout_seconds
    last_error = None

    while time.monotonic() < deadline:
        try:
            topic_reader = KafkaConsumer(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                request_timeout_ms=5000,
                api_version_auto_timeout_ms=5000,
            )

            try:
                existing = topic_reader.topics()
            finally:
                topic_reader.close()

            admin = KafkaAdminClient(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                client_id="gridsense-topic-admin",
                request_timeout_ms=5000,
            )

            try:
                missing = [
                    NewTopic(
                        name,
                        num_partitions=PARTITIONS,
                        replication_factor=REPLICATION_FACTOR,
                        topic_configs={
                            "min.insync.replicas": "2"
                        },
                    )
                    for name in TOPICS
                    if name not in existing
                ]

                if missing:
                    try:
                        admin.create_topics(
                            missing,
                            validate_only=False,
                        )
                    except TopicAlreadyExistsError:
                        pass

                # Read actual topic metadata from Kafka.
                metadata = admin.describe_topics(list(TOPICS))

                actual_partitions = {
                    topic["topic"]: len(topic["partitions"])
                    for topic in metadata
                    if topic["error_code"] == 0
                    and topic["partitions"]
                }

                if any(
                    topic not in actual_partitions
                    for topic in TOPICS
                ):
                    raise RuntimeError(
                        "Kafka topic metadata is not ready"
                    )

                # Preserve existing topics and report differences.
                for topic in TOPICS:
                    actual = actual_partitions[topic]

                    if actual != PARTITIONS:
                        logger.warning(
                            "Topic %s has %s partitions; "
                            "configured count for new topics is %s. "
                            "Existing partitions are preserved.",
                            topic,
                            actual,
                            PARTITIONS,
                        )

                logger.info(
                    "Kafka topics ready: %s",
                    actual_partitions,
                )

                return

            finally:
                admin.close()

        except Exception as exc:
            last_error = exc
            time.sleep(2)

    raise RuntimeError(
        f"Kafka did not become ready: {last_error}"
    ) from last_error

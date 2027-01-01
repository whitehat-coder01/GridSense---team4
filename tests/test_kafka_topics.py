import unittest
from unittest.mock import patch

from app import kafka_utils


class TestKafkaTopics(unittest.TestCase):

    def metadata(self, partitions):
        return [
            {
                "topic": topic,
                "error_code": 0,
                "partitions": [
                    {"partition": index}
                    for index in range(partitions)
                ],
            }
            for topic in kafka_utils.TOPICS
        ]

    @patch("app.kafka_utils.KafkaAdminClient")
    @patch("app.kafka_utils.KafkaConsumer")
    def test_create_missing_topics(self, consumer, admin):
        consumer.return_value.topics.return_value = set()

        admin.return_value.describe_topics.return_value = (
            self.metadata(3)
        )

        with patch.object(kafka_utils, "PARTITIONS", 3):
            kafka_utils.ensure_topics()

        admin.return_value.create_topics.assert_called_once()

        topics = (
            admin.return_value.create_topics.call_args.args[0]
        )

        self.assertEqual(len(topics), 2)

        for topic in topics:
            self.assertEqual(topic.num_partitions, 3)
            self.assertEqual(
                topic.replication_factor,
                kafka_utils.REPLICATION_FACTOR,
            )

    @patch("app.kafka_utils.KafkaAdminClient")
    @patch("app.kafka_utils.KafkaConsumer")
    def test_existing_topics_are_preserved(
        self, consumer, admin
    ):
        consumer.return_value.topics.return_value = set(
            kafka_utils.TOPICS
        )

        admin.return_value.describe_topics.return_value = (
            self.metadata(3)
        )

        with patch.object(kafka_utils, "PARTITIONS", 3):
            kafka_utils.ensure_topics()

        admin.return_value.create_topics.assert_not_called()

    @patch("app.kafka_utils.KafkaAdminClient")
    @patch("app.kafka_utils.KafkaConsumer")
    def test_partition_mismatch_warns_without_changes(
        self, consumer, admin
    ):
        consumer.return_value.topics.return_value = set(
            kafka_utils.TOPICS
        )

        admin.return_value.describe_topics.return_value = (
            self.metadata(6)
        )

        with patch.object(kafka_utils, "PARTITIONS", 3):
            with self.assertLogs(
                "app.kafka_utils",
                level="WARNING",
            ) as logs:
                kafka_utils.ensure_topics()

        admin.return_value.create_topics.assert_not_called()

        self.assertIn(
            "Existing partitions are preserved",
            "\n".join(logs.output),
        )


if __name__ == "__main__":
    unittest.main()

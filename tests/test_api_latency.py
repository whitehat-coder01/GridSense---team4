import unittest
from datetime import datetime, timedelta, timezone

from app import api


class ApiLatencyTests(unittest.TestCase):
    def setUp(self):
        api.e2e_latencies.clear()
        api.e2e_event_ids.clear()
        api.e2e_seen_event_ids.clear()

    def tearDown(self):
        api.e2e_latencies.clear()
        api.e2e_event_ids.clear()
        api.e2e_seen_event_ids.clear()

    def test_latency_uses_ingestion_time_and_skips_missing_ingestion_time(self):
        now = datetime.now(timezone.utc)
        snapshot = {
            "recent_events": [
                {
                    "event_id": "fresh",
                    "timestamp": (now - timedelta(hours=1)).isoformat(),
                    "ingested_at": now.isoformat(),
                },
                {
                    "event_id": "missing",
                    "timestamp": now.isoformat(),
                },
                {
                    "event_id": "naive",
                    "timestamp": now.isoformat(),
                    "ingested_at": (now - timedelta(seconds=3)).replace(
                        tzinfo=None
                    ).isoformat(),
                },
            ],
            "metrics": {},
        }

        api._record_push_latency(snapshot)

        self.assertEqual(list(api.e2e_event_ids), ["fresh", "naive"])
        self.assertLess(api.e2e_latencies[0], 5000)
        self.assertGreaterEqual(api.e2e_latencies[1], 2000)
        self.assertLess(api.e2e_latencies[1], 6000)


if __name__ == "__main__":
    unittest.main()

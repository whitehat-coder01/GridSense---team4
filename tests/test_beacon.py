import json
import tempfile
import unittest
from pathlib import Path

from app.beacon import build_beacon_payload, load_batch_report, parse_live_metrics


class BeaconTests(unittest.TestCase):
    def test_payload_maps_live_metrics_and_batch_report(self):
        payload = build_beacon_payload(
            {
                "sim_eps": 100.5,
                "kafka_eps": 99.25,
                "partitions": 3,
                "stream_eps": 98.75,
                "consumer_lag": 12,
                "hot_writes_ps": 55.5,
                "ai_scored_ps": 44.25,
                "ai_p95_ms": 8.5,
                "e2e_p95_ms": 105.75,
                "ws_clients": 2,
                "produced_total": 1000,
                "processed_total": 980,
            },
            {"gold_rows": 65, "dq_checks": 4},
            "local-test-key",
        )

        self.assertEqual(payload["action"], "hack_beacon")
        self.assertEqual(payload["hack"], 1)
        self.assertEqual(payload["team"], 4)
        self.assertEqual(payload["key"], "local-test-key")
        self.assertEqual(payload["m"], {
            "sim_eps": 100.5,
            "kafka_eps": 99.25,
            "partitions": 3,
            "stream_eps": 98.75,
            "lag": 12,
            "hot_writes_ps": 55.5,
            "ai_scored_ps": 44.25,
            "ai_p95_ms": 8.5,
            "e2e_p95_ms": 105.75,
            "ws_clients": 2,
            "gold_rows": 65,
            "dq_checks": 4,
            "produced_total": 1000,
            "processed_total": 980,
        })

    def test_batch_report_is_loaded_from_json(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "batch_report.json"
            path.write_text(json.dumps({"gold_rows": 5, "dq_checks": 4}), encoding="utf-8")

            self.assertEqual(load_batch_report(path), {"gold_rows": 5, "dq_checks": 4})

    def test_missing_batch_report_has_no_reported_rows(self):
        with tempfile.TemporaryDirectory() as directory:
            self.assertEqual(load_batch_report(Path(directory) / "missing.json"), {})

    def test_live_metric_parser_preserves_fractional_rates(self):
        metrics = parse_live_metrics({
            "sim_eps": "20.25",
            "kafka_eps": "19.75",
            "stream_eps": "18.5",
            "hot_writes_ps": "10.5",
            "ai_scored_ps": "9.25",
            "ai_p95_ms": "0.068",
            "partitions": "3",
            "consumer_lag": "2",
        })
        self.assertEqual(metrics["sim_eps"], 20.25)
        self.assertEqual(metrics["kafka_eps"], 19.75)
        self.assertEqual(metrics["stream_eps"], 18.5)
        self.assertEqual(metrics["partitions"], 3)


if __name__ == "__main__":
    unittest.main()

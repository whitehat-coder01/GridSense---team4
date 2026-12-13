import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import Mock

from app.events import new_meter_reading
from app.processor import StreamProcessor


class ProcessorWatermarkTests(unittest.TestCase):
    def test_simulator_late_meter_event_is_dropped_after_charger_progression(self):
        processor = StreamProcessor.__new__(StreamProcessor)
        processor.max_event_time = datetime(2026, 1, 1, tzinfo=timezone.utc)
        processor.transformer_throttled = {}
        pipeline = Mock()

        for index in range(49):
            event_time = processor.max_event_time + timedelta(milliseconds=50)
            processor._process_charger({
                "timestamp": event_time.isoformat(),
                "charger_id": f"CHG-{index:04d}",
                "transformer_id": "TX-001",
                "event": "start",
            }, pipeline)

        latest_time = processor.max_event_time
        late_event = new_meter_reading(1, latest_time - timedelta(seconds=130))
        processor._process_meter(late_event, pipeline)

        self.assertEqual(processor.max_event_time, latest_time)
        self.assertEqual(pipeline.set.call_count, 49)
        pipeline.hincrby.assert_any_call("grid:metrics", "late_events_total", 1)
        pipeline.hincrby.assert_any_call("grid:metrics", "late_dropped_total", 1)
        self.assertNotIn("_event_timestamp", late_event)


if __name__ == "__main__":
    unittest.main()

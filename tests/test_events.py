import unittest
from datetime import datetime, timedelta

from app.events import (
    is_beyond_watermark,
    new_charger_event,
    new_meter_reading,
    utc_now,
    validate_event,
)
from app.config import CHARGER_TOPIC, METER_TOPIC


class EventTests(unittest.TestCase):
    def test_meter_event_matches_stream_contract(self):
        event = new_meter_reading(41)
        valid, reason = validate_event(event, METER_TOPIC)
        self.assertTrue(valid, reason)
        self.assertEqual(event["event_type"], METER_TOPIC)
        self.assertTrue(event["meter_id"].startswith("MTR-"))

    def test_charger_event_matches_stream_contract(self):
        event = new_charger_event(3, session={"stationID": "CA-512"})
        valid, reason = validate_event(event, CHARGER_TOPIC)
        self.assertTrue(valid, reason)
        self.assertEqual(event["station_id"], "CA-512")

    def test_invalid_power_factor_is_rejected(self):
        event = new_meter_reading(1)
        event["power_factor"] = 1.4
        valid, reason = validate_event(event, METER_TOPIC)
        self.assertFalse(valid)
        self.assertEqual(reason, "invalid_power_factor")

    def test_non_finite_measurement_is_rejected(self):
        event = new_meter_reading(1)
        event["current_a"] = float("nan")
        valid, reason = validate_event(event, METER_TOPIC)
        self.assertFalse(valid)
        self.assertEqual(reason, "invalid_measurement")

    def test_state_of_charge_must_be_percentage(self):
        event = new_charger_event(1)
        event["soc_pct"] = 101
        valid, reason = validate_event(event, CHARGER_TOPIC)
        self.assertFalse(valid)
        self.assertEqual(reason, "invalid_soc")

    def test_peak_mode_targets_one_transformer(self):
        midday = datetime(2026, 1, 1, 12, 0, 0, tzinfo=utc_now().tzinfo)
        base_hotspot = new_meter_reading(6, midday)
        peak_hotspot = new_meter_reading(6, midday, peak_mode=True)
        base_neighbor = new_meter_reading(5, midday)
        peak_neighbor = new_meter_reading(5, midday, peak_mode=True)
        self.assertAlmostEqual(peak_hotspot["current_a"] / base_hotspot["current_a"], 3.5)
        self.assertAlmostEqual(
            peak_neighbor["current_a"] / base_neighbor["current_a"], 1.15, delta=0.002
        )

    def test_late_event_timestamp_is_preserved(self):
        late_time = utc_now() - timedelta(minutes=5)
        event = new_charger_event(2, late_time)
        self.assertEqual(event["timestamp"], late_time.isoformat())
        self.assertTrue(validate_event(event, CHARGER_TOPIC)[0])

    def test_watermark_handles_first_event_and_drops_too_late_event(self):
        first_timestamp = utc_now()
        self.assertFalse(is_beyond_watermark(
            first_timestamp,
            datetime.min.replace(tzinfo=first_timestamp.tzinfo),
            120,
        ))
        self.assertTrue(is_beyond_watermark(
            first_timestamp - timedelta(minutes=5),
            first_timestamp,
            120,
        ))


if __name__ == "__main__":
    unittest.main()

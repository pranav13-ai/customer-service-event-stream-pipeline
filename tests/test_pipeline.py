"""Unit and end-to-end tests. Run: python3 -m unittest discover -s tests -v"""

import json
import tempfile
import unittest
from pathlib import Path

from main import run
from pipeline.aggregate import build_alerts, compute_kpis
from pipeline.generator import generate_events
from pipeline.processor import StreamProcessor
from pipeline.validation import mask_email, mask_phone, mask_pii, validate_event


def make_event(**overrides):
    event = {
        "event_id": "evt-00000001",
        "customer_id": "cust-00042",
        "event_type": "ticket_created",
        "channel": "email",
        "priority": "high",
        "timestamp": "2026-01-05T09:00:00+00:00",
        "agent_id": "agent-007",
        "resolution_minutes": None,
        "satisfaction_score": None,
        "customer_email": "customer42@example.com",
        "customer_phone": "555-0142",
    }
    event.update(overrides)
    return event


class TestGenerator(unittest.TestCase):
    def test_deterministic_with_fixed_seed(self):
        self.assertEqual(generate_events(200, seed=7),
                         generate_events(200, seed=7))

    def test_clean_mode_produces_only_valid_events(self):
        events = generate_events(200, seed=1, duplicate_rate=0,
                                 late_rate=0, invalid_rate=0)
        self.assertEqual(len(events), 200)
        for event in events:
            self.assertEqual(validate_event(event), [])


class TestValidation(unittest.TestCase):
    def test_valid_event_passes(self):
        self.assertEqual(validate_event(make_event()), [])

    def test_missing_field_rejected(self):
        event = make_event()
        del event["customer_id"]
        self.assertTrue(any("customer_id" in e for e in validate_event(event)))

    def test_bad_values_rejected(self):
        cases = [
            make_event(channel="carrier_pigeon"),
            make_event(timestamp="not-a-timestamp"),
            make_event(customer_email="not-an-email"),
            make_event(event_type="ticket_resolved", resolution_minutes=-1),
            make_event(event_type="ticket_resolved", resolution_minutes=None),
            make_event(event_type="survey_submitted", satisfaction_score=9),
        ]
        for event in cases:
            self.assertTrue(validate_event(event), event)


class TestMasking(unittest.TestCase):
    def test_mask_email_and_phone(self):
        self.assertEqual(mask_email("customer42@example.com"),
                         "c***@example.com")
        self.assertEqual(mask_phone("555-0142"), "***-***-42")

    def test_mask_pii_hides_raw_values_but_keeps_join_key_stable(self):
        masked = mask_pii(make_event())
        self.assertNotIn("customer42", masked["customer_email"])
        self.assertNotIn("555-01", masked["customer_phone"])
        self.assertTrue(masked["customer_id"].startswith("cust_hash_"))
        self.assertEqual(masked["customer_id"],
                         mask_pii(make_event())["customer_id"])


class TestProcessor(unittest.TestCase):
    def test_duplicate_event_id_dropped(self):
        processor = StreamProcessor()
        self.assertEqual(processor.process(make_event()), "clean")
        self.assertEqual(processor.process(make_event()), "duplicate")
        self.assertEqual(processor.result.duplicate_count, 1)
        self.assertEqual(processor.result.accepted_count, 1)

    def test_invalid_goes_to_dead_letter_masked(self):
        processor = StreamProcessor()
        outcome = processor.process(make_event(channel="smoke_signal"))
        self.assertEqual(outcome, "dead_letter")
        dead = processor.result.dead_letters[0]
        self.assertTrue(dead["errors"])
        self.assertNotIn("customer42", dead["record"]["customer_email"])

    def test_late_event_flagged_but_kept(self):
        processor = StreamProcessor()
        processor.process(make_event(
            event_id="evt-a", timestamp="2026-01-05T12:00:00+00:00"))
        outcome = processor.process(make_event(
            event_id="evt-b", timestamp="2026-01-05T09:00:00+00:00"))
        self.assertEqual(outcome, "late")
        self.assertEqual(processor.result.late_count, 1)
        self.assertTrue(processor.result.clean_events[-1]["is_late"])


class TestKpisAndAlerts(unittest.TestCase):
    def test_kpi_aggregation(self):
        processor = StreamProcessor()
        processor.process_all([
            make_event(event_id="evt-1", event_type="ticket_resolved",
                       resolution_minutes=30.0, priority="critical"),
            make_event(event_id="evt-2", event_type="ticket_resolved",
                       resolution_minutes=600.0, priority="critical"),
            make_event(event_id="evt-3", event_type="survey_submitted",
                       satisfaction_score=4),
        ])
        kpis = compute_kpis(processor.result)
        self.assertEqual(kpis["accepted"], 3)
        self.assertEqual(kpis["resolved_tickets"], 2)
        self.assertEqual(kpis["avg_resolution_minutes"], 315.0)
        self.assertEqual(kpis["sla_breaches"], 1)  # 600 > 60 min critical SLA
        self.assertEqual(kpis["avg_satisfaction_score"], 4.0)

    def test_alerts_fire_over_thresholds(self):
        kpis = {"invalid_rate": 0.20, "duplicate_rate": 0.0, "late_rate": 0.0,
                "sla_breach_rate": 0.0, "avg_satisfaction_score": 4.5}
        alerts = build_alerts(kpis)
        self.assertEqual(len(alerts), 1)
        self.assertIn("invalid_rate", alerts[0])


class TestEndToEnd(unittest.TestCase):
    def test_run_writes_outputs_and_accounts_for_every_event(self):
        with tempfile.TemporaryDirectory() as tmp:
            summary = run(event_count=1000, seed=42, output_dir=tmp)
            kpis = summary["kpis"]
            accounted = (kpis["accepted"] + kpis["invalid_dead_lettered"]
                         + kpis["duplicates_dropped"])
            self.assertEqual(accounted, kpis["total_received"])
            self.assertGreater(kpis["invalid_dead_lettered"], 0)
            self.assertGreater(kpis["duplicates_dropped"], 0)
            self.assertGreater(kpis["late_events"], 0)

            clean_lines = Path(tmp, "clean_events.jsonl").read_text().splitlines()
            self.assertEqual(len(clean_lines), kpis["accepted"])
            first = json.loads(clean_lines[0])
            self.assertIn("***", first["customer_email"])
            self.assertTrue(Path(tmp, "dead_letter.jsonl").exists())
            self.assertTrue(Path(tmp, "kpi_summary.json").exists())


if __name__ == "__main__":
    unittest.main()

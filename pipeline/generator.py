"""Synthetic customer-service event generator.

All data is simulated with a fixed seed by default, so runs are reproducible.
No real customers, emails, or phone numbers are used: emails are on the
reserved ``example.com`` domain and phone numbers use the fictional
``555-01xx`` range.

The generator deliberately injects the mess a real stream contains:
duplicate deliveries, late / out-of-order events, and malformed records.
That lets the downstream stages prove they handle them.
"""

from __future__ import annotations

import random
from datetime import datetime, timedelta, timezone

EVENT_TYPES = [
    "ticket_created",
    "ticket_updated",
    "ticket_resolved",
    "chat_started",
    "call_ended",
    "survey_submitted",
]
CHANNELS = ["email", "chat", "phone", "social"]
PRIORITIES = ["low", "medium", "high", "critical"]
PRIORITY_WEIGHTS = [0.40, 0.35, 0.18, 0.07]


# Plausible resolution ranges (minutes) per priority; a minority breach SLA.
RESOLUTION_RANGES = {
    "critical": (5, 75),
    "high": (10, 300),
    "medium": (30, 1600),
    "low": (60, 4800),
}


def _make_event(rng: random.Random, index: int, event_time: datetime) -> dict:
    event_type = rng.choice(EVENT_TYPES)
    customer_num = rng.randint(1, 2000)

    event = {
        "event_id": f"evt-{index:08d}",
        "customer_id": f"cust-{customer_num:05d}",
        "event_type": event_type,
        "channel": rng.choice(CHANNELS),
        "priority": rng.choices(PRIORITIES, weights=PRIORITY_WEIGHTS, k=1)[0],
        "timestamp": event_time.isoformat(),
        "agent_id": f"agent-{rng.randint(1, 60):03d}",
        "resolution_minutes": None,
        "satisfaction_score": None,
        # Synthetic PII, present so the masking stage has real work to do.
        "customer_email": f"customer{customer_num}@example.com",
        "customer_phone": f"555-01{rng.randint(0, 99):02d}",
    }
    if event_type == "ticket_resolved":
        low, high = RESOLUTION_RANGES[event["priority"]]
        event["resolution_minutes"] = round(rng.uniform(low, high), 1)
    if event_type == "survey_submitted":
        # Skewed positive, like real CSAT: most customers are satisfied.
        event["satisfaction_score"] = rng.choices(
            [1, 2, 3, 4, 5], weights=[0.05, 0.10, 0.20, 0.35, 0.30], k=1
        )[0]
    return event


def _corrupt(rng: random.Random, event: dict) -> dict:
    """Return a malformed copy of an event (one of several failure modes)."""
    bad = dict(event)
    mode = rng.choice(
        ["missing_field", "bad_timestamp", "bad_channel", "negative_resolution",
         "bad_satisfaction", "bad_email"]
    )
    if mode == "missing_field":
        bad.pop("customer_id", None)
    elif mode == "bad_timestamp":
        bad["timestamp"] = "not-a-timestamp"
    elif mode == "bad_channel":
        bad["channel"] = "carrier_pigeon"
    elif mode == "negative_resolution":
        bad["event_type"] = "ticket_resolved"
        bad["resolution_minutes"] = -42.0
    elif mode == "bad_satisfaction":
        bad["event_type"] = "survey_submitted"
        bad["satisfaction_score"] = 9
    elif mode == "bad_email":
        bad["customer_email"] = "not-an-email"
    return bad


def generate_events(
    count: int = 5000,
    seed: int = 42,
    duplicate_rate: float = 0.02,
    late_rate: float = 0.03,
    invalid_rate: float = 0.02,
) -> list[dict]:
    """Generate ``count`` synthetic events in arrival order.

    A fraction are re-delivered duplicates (same ``event_id``), a fraction
    arrive late (timestamp hours behind the stream), and a fraction are
    malformed. Rates are parameters so tests can turn the mess off.
    """
    rng = random.Random(seed)
    # Stream clock advances a few seconds per event, so arrival order and
    # event time mostly agree (except for the injected late events).
    clock = datetime(2026, 1, 5, 9, 0, tzinfo=timezone.utc)
    events: list[dict] = []

    for index in range(count):
        clock += timedelta(seconds=rng.randint(1, 5))
        event = _make_event(rng, index, clock)
        roll = rng.random()
        if roll < invalid_rate:
            events.append(_corrupt(rng, event))
        elif roll < invalid_rate + late_rate:
            late = dict(event)
            late["timestamp"] = (
                clock - timedelta(hours=rng.randint(2, 8))
            ).isoformat()
            events.append(late)
        else:
            events.append(event)

        # At-least-once delivery: occasionally the same event arrives again.
        if events and rng.random() < duplicate_rate:
            events.append(dict(events[-1]))

    return events

"""Schema / data-quality validation and PII masking.

Validation never raises on a bad record: it returns the list of problems so
the caller can route the record to the dead-letter output with its reasons.
Masking runs before anything is written to disk, including dead letters, so
raw PII never lands in an output file.
"""

from __future__ import annotations

import hashlib
import re
from datetime import datetime

from .generator import CHANNELS, EVENT_TYPES, PRIORITIES

REQUIRED_FIELDS = [
    "event_id",
    "customer_id",
    "event_type",
    "channel",
    "priority",
    "timestamp",
    "agent_id",
    "customer_email",
    "customer_phone",
]

_EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")


def parse_timestamp(value) -> datetime | None:
    """Parse an ISO-8601 timestamp, returning None if it is unusable."""
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed


def validate_event(event: dict) -> list[str]:
    """Return a list of validation errors; an empty list means valid."""
    if not isinstance(event, dict):
        return ["record is not an object"]

    errors: list[str] = []
    for field in REQUIRED_FIELDS:
        if event.get(field) in (None, ""):
            errors.append(f"missing required field: {field}")
    if errors:
        # Further checks would mostly repeat the same problem.
        return errors

    if event["event_type"] not in EVENT_TYPES:
        errors.append(f"unknown event_type: {event['event_type']!r}")
    if event["channel"] not in CHANNELS:
        errors.append(f"unknown channel: {event['channel']!r}")
    if event["priority"] not in PRIORITIES:
        errors.append(f"unknown priority: {event['priority']!r}")
    if parse_timestamp(event["timestamp"]) is None:
        errors.append(f"unparseable timestamp: {event['timestamp']!r}")
    if not _EMAIL_RE.match(str(event["customer_email"])):
        errors.append("malformed customer_email")

    resolution = event.get("resolution_minutes")
    if resolution is not None and (
        not isinstance(resolution, (int, float)) or resolution < 0
    ):
        errors.append("resolution_minutes must be a non-negative number")
    if event["event_type"] == "ticket_resolved" and resolution is None:
        errors.append("ticket_resolved requires resolution_minutes")

    score = event.get("satisfaction_score")
    if score is not None and score not in (1, 2, 3, 4, 5):
        errors.append("satisfaction_score must be between 1 and 5")
    if event["event_type"] == "survey_submitted" and score is None:
        errors.append("survey_submitted requires satisfaction_score")

    return errors


def mask_email(email: str) -> str:
    """``customer42@example.com`` -> ``c***@example.com``."""
    local, _, domain = str(email).partition("@")
    if not domain:
        return "***"
    return f"{local[:1]}***@{domain}"


def mask_phone(phone: str) -> str:
    """Keep only the last two digits: ``555-0142`` -> ``***-***-42``."""
    digits = re.sub(r"\D", "", str(phone))
    return f"***-***-{digits[-2:]}" if len(digits) >= 2 else "***"


def hash_customer_id(customer_id: str) -> str:
    """Stable pseudonym so events still join per customer without the raw ID."""
    digest = hashlib.sha256(str(customer_id).encode("utf-8")).hexdigest()
    return f"cust_hash_{digest[:12]}"


def mask_pii(event: dict) -> dict:
    """Return a copy of the event with PII masked / pseudonymised."""
    masked = dict(event)
    if masked.get("customer_email"):
        masked["customer_email"] = mask_email(masked["customer_email"])
    if masked.get("customer_phone"):
        masked["customer_phone"] = mask_phone(masked["customer_phone"])
    if masked.get("customer_id"):
        masked["customer_id"] = hash_customer_id(masked["customer_id"])
    return masked

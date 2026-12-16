"""Stream processing stage: validate -> mask -> deduplicate -> watermark.

Records are handled one at a time, in arrival order, the way a streaming
consumer would see them. Each record ends up in exactly one bucket:

- ``clean``       valid, first delivery, on time
- ``late``        valid and kept, but arrived behind the watermark
- ``duplicate``   event_id already seen (at-least-once redelivery)
- ``dead_letter`` failed validation, kept with its error reasons
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timedelta

from .validation import mask_pii, parse_timestamp, validate_event

# Events may arrive a little out of order. Anything older than
# (newest timestamp seen - allowed lateness) is flagged as late.
ALLOWED_LATENESS = timedelta(minutes=15)


@dataclass
class ProcessResult:
    clean_events: list[dict] = field(default_factory=list)
    dead_letters: list[dict] = field(default_factory=list)
    total_received: int = 0
    duplicate_count: int = 0
    late_count: int = 0

    @property
    def invalid_count(self) -> int:
        return len(self.dead_letters)

    @property
    def accepted_count(self) -> int:
        return len(self.clean_events)


class StreamProcessor:
    """Stateful processor: seen IDs for dedup, watermark for lateness."""

    def __init__(self, allowed_lateness: timedelta = ALLOWED_LATENESS):
        self.allowed_lateness = allowed_lateness
        self._seen_ids: set[str] = set()
        self._max_event_time: datetime | None = None
        self.result = ProcessResult()

    @property
    def watermark(self) -> datetime | None:
        if self._max_event_time is None:
            return None
        return self._max_event_time - self.allowed_lateness

    def process(self, event: dict) -> str:
        """Process one event; return which bucket it landed in."""
        self.result.total_received += 1

        errors = validate_event(event)
        if errors:
            # Mask before storing: dead letters must not leak raw PII either.
            self.result.dead_letters.append(
                {"record": mask_pii(event), "errors": errors}
            )
            return "dead_letter"

        if event["event_id"] in self._seen_ids:
            self.result.duplicate_count += 1
            return "duplicate"
        self._seen_ids.add(event["event_id"])

        event_time = parse_timestamp(event["timestamp"])
        is_late = self.watermark is not None and event_time < self.watermark
        if self._max_event_time is None or event_time > self._max_event_time:
            self._max_event_time = event_time

        clean = mask_pii(event)
        clean["is_late"] = is_late
        self.result.clean_events.append(clean)
        if is_late:
            self.result.late_count += 1
            return "late"
        return "clean"

    def process_all(self, events) -> ProcessResult:
        for event in events:
            self.process(event)
        return self.result

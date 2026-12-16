"""KPI aggregation and monitoring / alert summary over clean events."""

from __future__ import annotations

from collections import Counter

from .processor import ProcessResult
from .validation import parse_timestamp

# Resolution-time SLA per priority, in minutes.
SLA_MINUTES = {"critical": 60, "high": 240, "medium": 1440, "low": 4320}

# Alert thresholds for the monitoring summary.
THRESHOLDS = {
    "invalid_rate": 0.05,
    "duplicate_rate": 0.05,
    "late_rate": 0.10,
    "sla_breach_rate": 0.20,
    "min_avg_satisfaction": 3.5,
}


def _rate(numerator: int, denominator: int) -> float:
    return round(numerator / denominator, 4) if denominator else 0.0


def compute_kpis(result: ProcessResult) -> dict:
    """Aggregate business KPIs plus pipeline-health rates."""
    events = result.clean_events
    resolved = [e for e in events if e["event_type"] == "ticket_resolved"]
    surveys = [e for e in events if e["satisfaction_score"] is not None]
    breaches = [
        e for e in resolved
        if e["resolution_minutes"] > SLA_MINUTES[e["priority"]]
    ]
    hourly = Counter(
        parse_timestamp(e["timestamp"]).strftime("%Y-%m-%dT%H:00")
        for e in events
    )

    return {
        "total_received": result.total_received,
        "accepted": result.accepted_count,
        "invalid_dead_lettered": result.invalid_count,
        "duplicates_dropped": result.duplicate_count,
        "late_events": result.late_count,
        "invalid_rate": _rate(result.invalid_count, result.total_received),
        "duplicate_rate": _rate(result.duplicate_count, result.total_received),
        "late_rate": _rate(result.late_count, result.accepted_count),
        "events_by_type": dict(sorted(Counter(
            e["event_type"] for e in events).items())),
        "events_by_channel": dict(sorted(Counter(
            e["channel"] for e in events).items())),
        "events_by_priority": dict(sorted(Counter(
            e["priority"] for e in events).items())),
        "resolved_tickets": len(resolved),
        "avg_resolution_minutes": (
            round(sum(e["resolution_minutes"] for e in resolved) / len(resolved), 1)
            if resolved else None
        ),
        "sla_breaches": len(breaches),
        "sla_breach_rate": _rate(len(breaches), len(resolved)),
        "surveys": len(surveys),
        "avg_satisfaction_score": (
            round(sum(e["satisfaction_score"] for e in surveys) / len(surveys), 2)
            if surveys else None
        ),
        "hourly_volume": dict(sorted(hourly.items())),
    }


def build_alerts(kpis: dict) -> list[str]:
    """Turn KPI rates into human-readable alerts (empty list = healthy)."""
    alerts = []
    if kpis["invalid_rate"] > THRESHOLDS["invalid_rate"]:
        alerts.append(
            f"ALERT invalid_rate {kpis['invalid_rate']:.1%} exceeds "
            f"{THRESHOLDS['invalid_rate']:.0%} threshold"
        )
    if kpis["duplicate_rate"] > THRESHOLDS["duplicate_rate"]:
        alerts.append(
            f"ALERT duplicate_rate {kpis['duplicate_rate']:.1%} exceeds "
            f"{THRESHOLDS['duplicate_rate']:.0%} threshold"
        )
    if kpis["late_rate"] > THRESHOLDS["late_rate"]:
        alerts.append(
            f"ALERT late_rate {kpis['late_rate']:.1%} exceeds "
            f"{THRESHOLDS['late_rate']:.0%} threshold"
        )
    if kpis["sla_breach_rate"] > THRESHOLDS["sla_breach_rate"]:
        alerts.append(
            f"ALERT sla_breach_rate {kpis['sla_breach_rate']:.1%} exceeds "
            f"{THRESHOLDS['sla_breach_rate']:.0%} threshold"
        )
    avg_sat = kpis["avg_satisfaction_score"]
    if avg_sat is not None and avg_sat < THRESHOLDS["min_avg_satisfaction"]:
        alerts.append(
            f"ALERT avg_satisfaction {avg_sat} below "
            f"{THRESHOLDS['min_avg_satisfaction']} threshold"
        )
    return alerts

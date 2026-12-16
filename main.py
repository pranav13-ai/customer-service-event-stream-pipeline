#!/usr/bin/env python3
"""Run the customer service event stream pipeline end to end.

Generates synthetic events, streams them through validation, PII masking,
deduplication and late-event handling, then writes:

- ``output/clean_events.jsonl``  accepted, masked events (one JSON per line)
- ``output/dead_letter.jsonl``   rejected records with their error reasons
- ``output/kpi_summary.json``    KPI aggregation + monitoring alerts

Locally these are files; in a production version the same stages would land
clean events in AWS S3 (partitioned by date/hour) with the dead-letter file
as an S3 dead-letter prefix. Nothing here is deployed anywhere.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from pipeline.aggregate import build_alerts, compute_kpis
from pipeline.generator import generate_events
from pipeline.processor import StreamProcessor


def _write_jsonl(path: Path, records) -> None:
    with path.open("w", encoding="utf-8") as handle:
        for record in records:
            handle.write(json.dumps(record) + "\n")


def run(event_count: int = 5000, seed: int = 42,
        output_dir: str | Path = "output") -> dict:
    """Run the full pipeline and return the KPI summary dict."""
    events = generate_events(count=event_count, seed=seed)
    result = StreamProcessor().process_all(events)
    kpis = compute_kpis(result)
    alerts = build_alerts(kpis)
    summary = {"kpis": kpis, "alerts": alerts}

    out = Path(output_dir)
    out.mkdir(parents=True, exist_ok=True)
    _write_jsonl(out / "clean_events.jsonl", result.clean_events)
    _write_jsonl(out / "dead_letter.jsonl", result.dead_letters)
    (out / "kpi_summary.json").write_text(
        json.dumps(summary, indent=2) + "\n", encoding="utf-8"
    )
    return summary


def print_summary(summary: dict, output_dir: str) -> None:
    kpis = summary["kpis"]
    print("Customer Service Event Stream Pipeline (synthetic data)")
    print("-" * 56)
    print(f"Events received:      {kpis['total_received']}")
    print(f"Accepted (clean):     {kpis['accepted']}")
    print(f"Dead-lettered:        {kpis['invalid_dead_lettered']} "
          f"({kpis['invalid_rate']:.1%})")
    print(f"Duplicates dropped:   {kpis['duplicates_dropped']} "
          f"({kpis['duplicate_rate']:.1%})")
    print(f"Late events (kept):   {kpis['late_events']} "
          f"({kpis['late_rate']:.1%})")
    print(f"Resolved tickets:     {kpis['resolved_tickets']} "
          f"(avg {kpis['avg_resolution_minutes']} min, "
          f"SLA breaches {kpis['sla_breaches']} / "
          f"{kpis['sla_breach_rate']:.1%})")
    print(f"Avg satisfaction:     {kpis['avg_satisfaction_score']} "
          f"from {kpis['surveys']} surveys")
    print(f"Events by channel:    {kpis['events_by_channel']}")
    print(f"Events by type:       {kpis['events_by_type']}")
    if summary["alerts"]:
        print("Monitoring alerts:")
        for alert in summary["alerts"]:
            print(f"  {alert}")
    else:
        print("Monitoring alerts:    none (all rates within thresholds)")
    print(f"Outputs written to:   {output_dir}/ "
          "(clean_events.jsonl, dead_letter.jsonl, kpi_summary.json)")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--events", type=int, default=5000,
                        help="number of synthetic events (default 5000)")
    parser.add_argument("--seed", type=int, default=42,
                        help="random seed for reproducible data (default 42)")
    parser.add_argument("--output-dir", default="output",
                        help="directory for output files (default output/)")
    args = parser.parse_args()
    summary = run(args.events, args.seed, args.output_dir)
    print_summary(summary, args.output_dir)


if __name__ == "__main__":
    main()

# Customer Service Event Stream Pipeline

Real-time-style ETL with data-quality and compliance controls, built with the
Python standard library only. It simulates a customer-service event stream
(tickets, chats, calls, surveys), validates every record, masks PII,
deduplicates redeliveries, flags late events against a watermark,
dead-letters bad records with their error reasons, and aggregates KPIs with
a monitoring/alert summary.

**Role this proves:** Data Engineer — streaming ETL design, schema and
data-quality validation, PII/compliance handling, deduplication and
late-data handling, KPI aggregation, and pipeline monitoring.

> **Honest scope note:** all data is synthetic and generated locally with a
> fixed seed. Nothing here is deployed, and no real customer data is used.
> The local file outputs stand in for the production target: clean events
> landing in AWS S3 (partitioned by date/hour) with a dead-letter prefix.
> The design mirrors the resume project of the same name; this repository is
> the runnable, local implementation of that design.

## Problem

Customer-service platforms emit events continuously, and the stream is messy:
producers retry (duplicates), mobile clients sync hours later (late data),
schemas drift (malformed records), and payloads carry PII that must not land
in analytics storage in raw form. Downstream dashboards still need
trustworthy KPIs — resolution time, SLA breaches, satisfaction — so the
pipeline has to clean, account for, and monitor every record rather than
silently dropping the inconvenient ones.

## Architecture

```mermaid
flowchart LR
    A[Synthetic event generator<br/>fixed seed, injected faults] --> B[Validate<br/>schema + data-quality rules]
    B -->|invalid| DL[Dead-letter output<br/>masked record + error reasons]
    B -->|valid| C[Mask PII<br/>email / phone / customer ID hash]
    C --> D[Deduplicate<br/>by event_id]
    D -->|redelivery| X[Dropped + counted]
    D --> E[Watermark check<br/>15-min allowed lateness]
    E --> F[Clean events<br/>JSONL, is_late flagged]
    F --> G[KPI aggregation<br/>volume, resolution, SLA, CSAT]
    G --> H[Monitoring summary<br/>threshold alerts]
```

Every received record lands in exactly one bucket — clean, late-but-kept,
duplicate, or dead-letter — and the counts reconcile:
`accepted + dead-lettered + duplicates = received`. A test asserts this.

## Tech stack

- Python 3.11+ standard library only (`argparse`, `dataclasses`, `hashlib`,
  `json`, `random`, `re`, `collections`) — zero dependencies to install
- `unittest` for tests, GitHub Actions CI on Python 3.11 and 3.12
- Production target (design only, not deployed): AWS S3 landing zone with
  date/hour partitioning and a dead-letter prefix

## Features

- **Synthetic generator** (`pipeline/generator.py`): reproducible events
  (seed 42) with deliberately injected duplicates (~2%), late events (~3%),
  and malformed records (~2%: missing fields, bad timestamps, unknown
  channels, negative resolution times, out-of-range satisfaction, bad
  emails). Emails use `example.com`, phones use the fictional `555-01xx`
  range.
- **Validation** (`pipeline/validation.py`): required fields, enum checks,
  ISO-8601 timestamps, and cross-field rules (a `ticket_resolved` must carry
  `resolution_minutes`; a survey must carry a 1–5 score). Returns error
  lists instead of raising, so bad records are routed, not crashed on.
- **PII masking**: email → `c***@example.com`, phone → `***-***-42`,
  customer ID → stable SHA-256 pseudonym (`cust_hash_…`) so per-customer
  joins still work. Masking runs before *any* write, including dead letters.
- **Deduplication**: first delivery of an `event_id` wins; redeliveries are
  dropped and counted (at-least-once semantics).
- **Late-event handling**: watermark = newest event time seen − 15 minutes.
  Events behind it are flagged `is_late`, kept, and counted, so KPIs can be
  restated instead of silently wrong.
- **KPI aggregation** (`pipeline/aggregate.py`): volume by type / channel /
  priority / hour, average resolution time, SLA breaches against
  per-priority targets (critical 60 min … low 72 h), average satisfaction.
- **Monitoring/alerts**: threshold checks on invalid, duplicate, late, and
  SLA-breach rates plus minimum satisfaction; alerts print in the summary
  and are stored in `kpi_summary.json`.

## Quick start

No installation needed — standard library only.

```bash
# Run the pipeline (5,000 synthetic events, seed 42)
python3 main.py

# Scale it up to the 500K-event run
python3 main.py --events 500000

# Options
python3 main.py --events 20000 --seed 7 --output-dir output

# Run the tests
python3 -m unittest discover -s tests -v
```

Outputs land in `output/`: `clean_events.jsonl`, `dead_letter.jsonl`, and
`kpi_summary.json`.

## Sample output (actual run, default settings)

```text
$ python3 main.py
Customer Service Event Stream Pipeline (synthetic data)
--------------------------------------------------------
Events received:      5096
Accepted (clean):     4917
Dead-lettered:        83 (1.6%)
Duplicates dropped:   96 (1.9%)
Late events (kept):   141 (2.9%)
Resolved tickets:     831 (avg 1283.4 min, SLA breaches 104 / 12.5%)
Avg satisfaction:     3.77 from 811 surveys
Events by channel:    {'chat': 1222, 'email': 1186, 'phone': 1220, 'social': 1289}
Events by type:       {'call_ended': 834, 'chat_started': 833, 'survey_submitted': 811, 'ticket_created': 834, 'ticket_resolved': 831, 'ticket_updated': 774}
Monitoring alerts:    none (all rates within thresholds)
Outputs written to:   output/ (clean_events.jsonl, dead_letter.jsonl, kpi_summary.json)
```

The 500K run (`python3 main.py --events 500000`) processed 510,014 received
events (including injected duplicates) in ~17 seconds locally: 490,035
accepted, 10,179 dead-lettered (2.0%), 9,800 duplicates dropped (1.9%),
15,150 late (3.1%), 12.7% SLA breach rate, 3.75 average satisfaction, no
alerts. A clean record looks like:

```json
{"event_id": "evt-00000000", "customer_id": "cust_hash_c0479abe4622", "event_type": "ticket_created", "channel": "phone", "priority": "low", "timestamp": "2026-01-05T09:00:01+00:00", "agent_id": "agent-009", "resolution_minutes": null, "satisfaction_score": null, "customer_email": "c***@example.com", "customer_phone": "***-***-94", "is_late": false}
```

## Project structure

```text
.
├── main.py                     # CLI entrypoint, writes outputs, prints summary
├── pipeline/
│   ├── generator.py            # synthetic events + injected faults (fixed seed)
│   ├── validation.py           # schema/data-quality rules + PII masking
│   ├── processor.py            # dedup, watermark/late handling, dead-letter routing
│   └── aggregate.py            # KPI aggregation + monitoring alerts
├── tests/
│   └── test_pipeline.py        # 13 unittest cases, incl. end-to-end reconciliation
└── .github/workflows/ci.yml    # tests + smoke run on push/PR
```

## Design decisions and tradeoffs

- **Dead-letter, never crash or silently drop.** Bad records are preserved
  (masked) with machine-readable error reasons, so producers can fix and
  replay them. Tradeoff: extra storage and a replay process to own.
- **Mask before persistence, everywhere.** Even the dead-letter file is
  masked, because a compliance leak through the error path is still a leak.
  Hashing the customer ID (rather than dropping it) keeps per-customer
  analysis possible; tradeoff: the hash is a stable pseudonym, so it is
  treated as sensitive and would be salted/keyed in production.
- **Keep late events, flag them.** Dropping late data makes real-time KPIs
  look clean but wrong; keeping them with `is_late` lets dashboards show
  provisional numbers and restate later. The 15-minute allowed lateness is
  a tunable tradeoff between freshness and completeness.
- **In-memory dedup set.** Simple and exact for a single process; it grows
  with distinct event IDs, so production would use a TTL'd store (e.g.
  Redis/DynamoDB) keyed by `event_id` with a retention window.
- **Standard library only.** No Spark/Kafka locally: the point is the
  pipeline logic (validation, watermarking, accounting) in readable code.
  The same stages map onto Kinesis/Kafka → Lambda/Flink → S3 in production,
  with partitioning and exactly-once sink semantics added there.
- **Reconciliation as an invariant.** Accepted + dead-lettered + duplicates
  must equal received; the end-to-end test enforces it so no record can
  vanish unaccounted.

## How to explain this in an interview

"I built a streaming-style ETL for customer-service events. A generator
produces synthetic events with the faults real streams have — duplicates,
late arrivals, malformed records. Each record is validated against schema
and cross-field rules; failures go to a dead-letter file with reasons
instead of crashing the job. PII is masked before anything is written,
including dead letters, and the customer ID is hashed so joins still work.
I deduplicate on event ID for at-least-once delivery, and use a watermark
with 15 minutes of allowed lateness to flag late events rather than drop
them. On top I aggregate KPIs — resolution time, SLA breaches by priority,
satisfaction — and emit threshold alerts. It runs 500K events locally in
about 17 seconds; in production the same stages would sit behind
Kinesis/Kafka and land partitioned files in S3."

## License

MIT — see [LICENSE](LICENSE).

# FlightPulse

**Event-driven airline operations and disruption monitoring**

FlightPulse is a backend engineering portfolio project that simulates an airline operations event stream, maintains current flight state and produces disruption alerts. It is not connected to any airline or live aviation feed.

**Stack:** Go · Python · Apache Kafka · Redis · PostgreSQL · Docker Compose

## Architecture

```mermaid
flowchart LR
    S[Simulator or API client] -->|POST /events| G[Go HTTP API]
    G -->|Keyed by flight ID| K[Kafka: flight-events]
    K --> W[Python consumer group]
    W --> M[Synthetic logistic risk model]
    M --> W
    W -->|Transactional upsert + alerts| P[(PostgreSQL)]
    W -->|Latest snapshot, 30s TTL| R[(Redis)]
    G -->|Read-through fallback| P
    G -->|Cached reads| R
    G --> C[Client: flight status and alerts]
```

- **Go API:** validates JSON payloads, acknowledges events only after Kafka accepts them, and provides flight and alert queries.
- **Kafka:** partitions events by flight ID to maintain per-flight partition ordering; three partitions support multiple consumer instances.
- **Python consumer:** calculates delay risk, stores events and flight state transactionally, and commits Kafka offsets after successful processing.
- **PostgreSQL:** uses unique event IDs for deduplication and sequence-guarded upserts to prevent late events overwriting newer flight state.
- **Redis:** caches latest flight snapshots for 30 seconds. PostgreSQL is the durable source of truth. Cache updates are best-effort and sequence guarded while the key exists.
- **Prediction:** logistic regression is trained deterministically on fictional labels representing additional delay of at least 15 minutes. This demonstrates an ML workflow, not calibrated real-world predictive accuracy.

## Quick start

Requirements: Docker Desktop with Compose v2, Python 3.10+, and an internet connection to pull images and dependencies. From the repository root (PowerShell, macOS, or Linux):

```sh
docker compose up -d --build
python scripts/smoke.py
python scripts/simulate.py --flights 5 --rounds 4
```

The simulator prints unique fictional flight IDs. Copy one into the query below. In Windows PowerShell use `curl.exe` instead of `curl`.

```sh
curl http://localhost:8080/healthz
curl http://localhost:8080/alerts
curl http://localhost:8080/flights/FP-REPLACE-WITH-ID
```

Inspect processing and stop the services:

```sh
docker compose logs -f worker
docker compose down
```

To reset demo data, `docker compose down -v` deletes the local Kafka and PostgreSQL volumes. Do not use this command for persistent data you want to keep.

## HTTP API

| Method | Path | Description |
|---|---|---|
| GET | `/healthz` | API liveness |
| GET | `/readyz` | PostgreSQL readiness (not a full broker check) |
| POST | `/events` | Validate and publish a flight update; 202 means broker accepted, not processed |
| GET | `/flights/{id}` | Current snapshot, including delay risk; 404 if not processed yet |
| GET | `/alerts` | Latest 100 disruption alerts |

Example event body:

```json
{
  "event_id": "DEMO-001-1",
  "flight_id": "DEMO-001",
  "sequence": 1,
  "origin": "ORD",
  "destination": "LGA",
  "gate": "B12",
  "status": "delayed",
  "delay_minutes": 45,
  "inbound_delay_minutes": 60,
  "weather_severity": 0.7,
  "turnaround_minutes": 35,
  "occurred_at": "2026-12-08T12:00:00Z"
}
```

Send the same event ID if retrying a failed publish. Assign an increasing sequence number to subsequent events for the same flight. Valid statuses: `scheduled`, `boarding`, `delayed`, `departed`, `cancelled`. IDs must be uppercase alphanumeric with optional underscores/hyphens. Airport codes are three uppercase letters; weather severity ranges from 0 to 1.

## Reliability and tradeoffs

The design uses **at-least-once consumption with idempotent database effects**, not exactly-once delivery. A crash after the database commits but before offset commit causes replay, which is safe for identical event IDs. Reusing an ID for a different payload is a producer contract violation. A lower sequence cannot replace the latest state. Invalid messages are logged and committed rather than blocking their partition. Durable failure retries are bounded; repeated failures exit without committing the offset, allowing restart/replay. Cache failures are nonfatal; reads may remain stale until the 30-second TTL expires. A single local broker demonstrates partitioning but does not provide production replication or high availability.

## Tests and CI

```sh
go test -mod=mod ./...
python -m unittest discover -s worker -v
# With all services running:
python scripts/smoke.py
```

GitHub Actions defines unit and Docker integration jobs. The smoke test sends a duplicated event, a stale update and a later update, then checks final flight state and alert deduplication. `go.sum` will be generated when Go dependencies are resolved; commit it after running `go mod tidy` locally for reproducible dependency verification.

**Initial verification:** Go standard-library event validation tests and Python model tests passed; Python modules compiled. Full Go API compilation, dependency resolution and the Docker integration suite still need to run in an internet-enabled Docker environment. No throughput or real-world prediction benchmark has been measured.

## Next steps

- Add real historical flight data (subject to provider licensing) and time-split model evaluation, including calibration and precision/recall.
- Add a dashboard, consumer lag metrics, dead-letter topic and load tests with measured p50/p95/p99 latency.
- Add authentication, TLS, secrets management, schema evolution, replicated Kafka and database migrations for production deployment.

This is a local demo; the API is bound to localhost, and database credentials are demo-only. Do not expose the stack to the public internet without additional controls.

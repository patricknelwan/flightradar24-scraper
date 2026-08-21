# fr24 pipeline

Scrapes the Flightradar24 **LiveFeed** endpoint (gRPC-Web + Protocol Buffers),
publishes each aircraft position to a Kafka topic `live.fr24`, and fans that
topic out to a **date-partitioned Postgres** time-series and a **live SSE REST
API**.

## Architecture

```
FR24 LiveFeed ──(poll bboxes every N s)──▶ [producer] ──▶ Kafka "live.fr24"
                                                            │
                                        ┌───────────────────┴────────────────┐
                                 group "fr24-db"                     group "fr24-sse"
                                        ▼                                   ▼
                                 [db-consumer]                     [sse-api]
                                 Postgres live_flights              in-memory latest
                                 (daily partitions)                state + /stream SSE
```

The two consumers use **separate Kafka consumer groups** so each receives every
message. Messages are JSON, one per aircraft, keyed by `flightid`.

A second enrichment pipeline calls the `FlightDetails` RPC for live flights and
writes the result to a `flight_details` table via a separate `flight.details`
topic:

```
live.fr24 ─▶ [details-producer] ──FlightDetails RPC──▶ flight.details ─▶ [details-db-consumer] ─▶ flight_details
```

## Components

| Component               | Console command           | Notes                                                        |
|-------------------------|---------------------------|--------------------------------------------------------------|
| Producer                | `fr24-producer`           | Polls LiveFeed per bounding box, publishes one JSON msg/flight. |
| DB consumer             | `fr24-db-consumer`        | Batches into `live_flights`, partitioned by day (UTC).       |
| SSE API                 | `fr24-sse-api`            | `GET /stream` SSE, `GET /state` latest snapshot.             |
| Partitions              | `fr24-partitions`         | One-off: ensure daily partitions exist.                      |
| Details producer        | `fr24-details-producer`   | Watches live flights, calls `FlightDetails`, publishes `flight.details`. |
| Details DB consumer     | `fr24-details-db-consumer`| Upserts `flight.details` into the `flight_details` table.    |

## Endpoints on the SSE API

- `GET /health` — liveness + current flight count.
- `GET /state` — JSON snapshot of the latest position per `flightid`.
- `GET /stream` — Server-Sent-Events stream of flight updates.

## Setup (local)

```sh
python -m venv .venv && . .venv/bin/activate
pip install -e ".[dev]"
python scripts/compile_proto.py
cp .env.example .env
```

Point `.env` at your existing Kafka/Postgres (defaults in `.env.example`), then
run each component in its own terminal:

```sh
fr24-producer
fr24-db-consumer
fr24-sse-api
```

> [!IMPORTANT]
> The pipeline uses whatever Kafka and PostgreSQL you already have running — it
> does not start its own. Create the `live_flights` table in your database once:

> ```sh
> psql "$POSTGRES_DSN" -f migrations/001_init.sql
> psql "$POSTGRES_DSN" -f migrations/002_flight_details.sql
> ```
>
> Daily partitions are then created automatically by the DB consumer.

Or run all three components in containers with Docker (uses your existing
Kafka/Postgres via `network_mode: host`):

```sh
docker compose up --build
```

## Database

The `live_flights` table is `PARTITION BY RANGE (ts)` with one partition per
UTC day. `partitions.py` creates today's partition plus `N` days ahead
(`PARTITION_LOOKAHEAD_DAYS`, default 3) at startup, hourly in the DB consumer,
and a `live_flights_default` partition catches any out-of-range rows.

Rows are appended as an immutable time series; `ON CONFLICT (flightid, ts) DO
NOTHING` makes re-delivered Kafka messages idempotent.

## Notes on the FR24 feed

- Endpoint: `POST https://data-feed.flightradar24.com/fr24.feed.api.v1.Feed/LiveFeed`
- gRPC-Web framing: `0x00` + 4-byte big-endian length + serialized protobuf.
- HTTP/2 is required (HTTP/1.1 returns `464`).
- Anonymous access returns at most **4** requested fields and **1500** flights
  per bounding box. Authentication unlocks more fields (`squawk`, `vspeed`,
  `age`, ...) and **2000** flights.
- FR24 uses Cloudflare bot protection. If `httpx` requests are blocked, set
  `FR24_IMPERSONATE=1` to use `curl_cffi` with a Chrome TLS fingerprint.

## Authentication

Precedence:

1. `FR24_TOKEN` (+ optional `FR24_SUBSCRIPTION_KEY`) — used as-is.
2. `FR24_USERNAME` / `FR24_PASSWORD` — auto-login via the FR24 `user/login`
   endpoint; the token is refreshed automatically before it expires.
3. Otherwise — anonymous.

The `FlightDetails` RPC is what provides `icao_address`, `squawk`, `vspeed`
and full schedules; it is not subject to the LiveFeed 4-field mask. The
`flight_details` table is a per-flight snapshot (PK `flightid`), upserted on
each refresh.

The vendored `proto/v1.proto` is wire-compatible with the FR24 schema
(same field numbers/types) and is compiled into
`src/fr24_pipeline/pb/` by `scripts/compile_proto.py`.

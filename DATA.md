# FR24 Data Reference & REST API Design

This document describes the two Postgres tables written by the fr24 pipeline
(`live_flights` and `flight_details`), the meaning of each field, and the kinds
of REST APIs you can build on top of them.

---

## 1. Data model overview

| Table | Model | Key | Volume |
|---|---|---|---|
| `live_flights` | Append-only **time series** of aircraft positions, partitioned by UTC day | `(flightid, ts)` | every flight, every poll (up to 2000/bbox) |
| `flight_details` | **Snapshot** of the latest full detail per aircraft, upserted on each refresh | `flightid` (PK) | one row per currently-tracked live flight |

- Positions are captured continuously; details are refreshed every
  `DETAILS_REFRESH_SECONDS` (default 120s) while a flight is live.
- `live_flights` holds raw observation history; `flight_details` holds the
  "current best" schedule/aircraft/plan info.

---

## 2. `live_flights` — position time series (partitioned by day)

Partitioned by `RANGE (ts)` with one partition per UTC day, plus a
`live_flights_default` catch-all. Idempotent writes via
`ON CONFLICT (flightid, ts) DO NOTHING`.

| Column | Type | Meaning |
|---|---|---|
| `ts` | timestamptz | Observation time (from `timestamp_ms`), UTC |
| `ingested_at` | timestamptz | Time the row was written by the DB consumer |
| `flightid` | bigint | FR24 flight ID (decimal; hex is used in URLs) |
| `lat` / `lon` | double | Position, degrees (WGS84) |
| `track` | int | True heading, degrees clockwise from North |
| `alt` | int | Barometric altitude, feet |
| `speed` | int | Ground speed, knots |
| `icon` | smallint | Aircraft icon enum: `B738=0, FGTR=1, ASW20=2, C206=3, C303=4, LJ60=5, Q300=6, B736=7, FOKKER100=8, RJ85=9, A320=10, B757=11, B767=12, A3ST=13, MD11=14, A330=15, A343=16, A346=17, B777=18, B747=19, A380=20, A225=21, SI2=22, EC=23, BALL=24, GRND=25, SLEI=26, DRON=27, SAT=28, ISS=29, CONC=30` |
| `status` | smallint | `NORMAL=0, BACKGROUND=1, EMERGENCY=2, NOT_AVAILABLE=3, LIVE=4` |
| `on_ground` | bool | True if on the ground |
| `callsign` | text | e.g. `GIA873` (ADSB callsign) |
| `source` | smallint | Data source enum: `ADSB=0, MLAT=1, FLARM=2, FAA=3, ESTIMATED=4, SATELLITE=5, OTHER=6, UAT=7, SPIDERTRACKS=8, AUS=9, AIERON=10` |
| `flight_number` | text | IATA flight number, e.g. `GA873` |
| `reg` | text | Aircraft registration, e.g. `PK-GNG` |
| `origin` / `destination` | text | IATA airport codes, e.g. `CGK` |
| `diverted_to` | text | IATA code of diversion airport, if any |
| `type` | text | Aircraft type code, e.g. `A332` |
| `squawk` | int | Mode-A squawk (decimal of octal code) — **only when authenticated** |
| `vspeed` | int | Vertical speed, ft/min — **only when authenticated** |
| `age` | text | Aircraft age string, e.g. `"12 years"` — **only when authenticated** |
| `icao_address` | bigint | ICAO 24-bit address (decimal) — usually empty in the live feed; see `flight_details` |
| `eta` | int | Estimated arrival, unix seconds — usually empty in the live feed; see `flight_details` |
| `position_buffer` | jsonb | Recent positions `[{delta_lat, delta_lon, delta_ms}]` (1e5-degree deltas) |
| `server_time_ms` | bigint | FR24 server time of the snapshot, unix ms |

### Useful indexes
- `live_flights_flightid_ts_uidx` (unique `(flightid, ts)`) — idempotent writes
- `live_flights_ts_idx` — day/time range scans
- `live_flights_flightid_idx` — per-flight lookups

---

## 3. `flight_details` — aircraft snapshot (PK `flightid`)

One row per flight, overwritten on every refresh (`ON CONFLICT (flightid) DO UPDATE`).
Not partitioned (snapshot table). Populated by the `FlightDetails` RPC — this is
the source of `icao_address`, `squawk`, `vspeed`, and full schedules.

| Column | Type | Meaning |
|---|---|---|
| `flightid` | bigint (PK) | FR24 flight ID |
| `icao_address` | bigint | ICAO 24-bit aircraft address (decimal) |
| `reg` | text | Aircraft registration |
| `typecode` | text | Aircraft type code, e.g. `A332` |
| `full_description` | text | e.g. `"Airbus A330-243"` |
| `flight_number` | text | e.g. `GA873` |
| `origin_id` / `destination_id` | int | FR24 airport IDs |
| `diverted_to_id` | int | FR24 ID of diversion airport |
| `scheduled_departure` / `scheduled_arrival` | int | Scheduled times, unix seconds |
| `actual_departure` / `actual_arrival` | int | Actual times, unix seconds |
| `arr_terminal` / `arr_gate` / `baggage_belt` | text | Arrival infrastructure info |
| `traversed_distance` | int | Distance flown, metres |
| `remaining_distance` | int | Distance remaining, metres |
| `elapsed_time` | int | Elapsed flight time, seconds |
| `remaining_time` | int | Remaining flight time, seconds |
| `eta` | int | Estimated arrival, unix seconds |
| `great_circle_distance` | int | Total route great-circle distance, metres |
| `mean_flight_time` | int | Average route flight time, seconds |
| `timestamp_ms` | bigint | Last position update, unix ms |
| `lat` / `lon` | double | Current position, degrees |
| `track` | int | Heading, degrees |
| `alt` | int | Altitude, feet |
| `speed` | int | Ground speed, knots |
| `vspeed` | int | Vertical speed, ft/min |
| `on_ground` | bool | On the ground |
| `callsign` | text | e.g. `GIA873` |
| `squawk` | int | Squawk code |
| `source` | int | Data source enum (see live_feed) |
| `status` | int | Status enum (see live_feed) |
| `ems` | jsonb | Enhanced Mode-S `{qnh, amcp, afms, oat, ias, tas, mach, agps, agpsdiff, apflags, wind_dir, wind_speed, rs}` |
| `flight_trail` | jsonb | Trail `[{snapshot_id, lat, lon, altitude, spd, heading, vspd, source}]` |
| `position_buffer` | jsonb | Recent position deltas (same shape as live_feed) |
| `ingested_at` | timestamptz | Last upsert time |

### Why two tables
- `live_flights` answers **"where has this aircraft been, over time"** (history,
  analytics, replay).
- `flight_details` answers **"what is this aircraft/flight, right now"** (current
  schedule, aircraft identity, status).

---

## 4. Example queries

Latest position of every live flight:

```sql
SELECT DISTINCT ON (flightid) flightid, ts, lat, lon, alt, speed, track, callsign
FROM live_flights
WHERE ts > now() - interval '5 minutes'
ORDER BY flightid, ts DESC;
```

Track of one flight over the last 30 minutes:

```sql
SELECT ts, lat, lon, alt, speed, track
FROM live_flights
WHERE flightid = 1095250506
  AND ts > now() - interval '30 minutes'
ORDER BY ts;
```

Current airborne flights with aircraft + schedule joined:

```sql
SELECT d.flightid, d.flight_number, d.reg, d.typecode, d.callsign,
       l.lat, l.lon, l.alt, l.speed,
       to_timestamp(d.scheduled_departure) AS std,
       to_timestamp(d.eta) AS eta
FROM flight_details d
JOIN LATERAL (
    SELECT lat, lon, alt, speed
    FROM live_flights
    WHERE flightid = d.flightid AND ts > now() - interval '2 minutes'
    ORDER BY ts DESC LIMIT 1
) l ON true
WHERE d.on_ground = false;
```

Hourly position density (heatmap) for yesterday:

```sql
SELECT date_trunc('hour', ts) AS hour,
       round(lat / 5) * 5 AS lat_bin,
       round(lon / 5) * 5 AS lon_bin,
       count(*) AS points
FROM live_flights
WHERE ts >= date_trunc('day', now()) - interval '1 day'
  AND ts < date_trunc('day', now())
GROUP BY 1, 2, 3;
```

---

## 5. REST APIs you can build

A single FastAPI service can serve all of these. Suggested endpoints and the
SQL that powers them:

### 5.1 Current live traffic

| Endpoint | Description | SQL basis |
|---|---|---|
| `GET /flights` | All currently-live flights (latest position) | `DISTINCT ON (flightid) ... ts > now() - 5min` |
| `GET /flights?region=bbox&minlat&maxlat&minlon&maxlon` | Bounding-box filter | add `lat BETWEEN ... AND lon BETWEEN ...` |
| `GET /flights/{flightid}` | Latest state of one flight (join with `flight_details`) | latest `live_flights` row + `flight_details` |
| `GET /flights?airline=GA` | Filter by callsign prefix | `callsign LIKE 'GA%'` |
| `GET /flights/airborne` / `/flights/ground` | Filter by `on_ground` | `WHERE on_ground = false/true` |

Response shape example:

```json
{
  "flightid": 1095250506,
  "callsign": "GIA873",
  "flight_number": "GA873",
  "reg": "PK-GNG",
  "typecode": "A332",
  "lat": -6.1256, "lon": 106.6556,
  "alt": 36000, "speed": 480, "track": 310,
  "on_ground": false,
  "origin": "CGK", "destination": "DPS",
  "eta": 1741439000,
  "ts": 1741438800000
}
```

### 5.2 Per-flight history / replay

| Endpoint | Description |
|---|---|
| `GET /flights/{flightid}/track` | Full trail: `?since=` / `?until=` / `?limit=` |
| `GET /flights/{flightid}/positions` | Paginated raw positions |
| `GET /flights/{flightid}/trail.csv` | CSV export of the track |

### 5.3 Analytics / aggregates

| Endpoint | Description |
|---|---|
| `GET /analytics/counts` | Counts by status: `on_ground`, airborne, emergency |
| `GET /analytics/counts?by=airline` | Flights per airline (`substring(callsign,1,2)`) |
| `GET /analytics/counts?by=type` | Flights per aircraft type |
| `GET /analytics/density?interval=1h&bbox=...` | Heatmap bins (query in §4) |
| `GET /analytics/routes/top?days=7` | Most frequent origin→destination pairs |
| `GET /analytics/altitudes?from&to` | Time-series of avg/max altitude over a window |

### 5.4 Schedule / aircraft reference

| Endpoint | Description |
|---|---|
| `GET /aircraft/{icao_address}` | Aircraft identity + current/last flight (`flight_details`) |
| `GET /aircraft/reg/{reg}` | Lookup by registration |
| `GET /schedules/{flightid}` | Full schedule fields from `flight_details` |
| `GET /airports/{iata}/arrivals` | Live arrivals for an airport (latest positions where destination matches) |
| `GET /airports/{iata}/departures` | Live departures |

### 5.5 Real-time

The pipeline already ships an SSE service (`fr24-sse-api`):
- `GET /stream` — server-sent events of every position update
- `GET /state` — snapshot of the latest position per flight
- `GET /health`

---

## 6. Notes & conventions

- **Timestamps**: `ts`, `timestamp_ms`, `server_time_ms` are unix **milliseconds**
  (converted to `timestamptz` in the `ts` column); `eta`, `scheduled_*`,
  `actual_*`, `mean_flight_time`, `elapsed_time`, `remaining_time` are unix
  **seconds** or durations in seconds.
- **Coordinates**: WGS84 degrees; `position_buffer` deltas are in 1e-5 degrees.
- **Distance**: metres; **speed**: knots; **altitude**: feet.
- **Nulls**: fields the feed doesn't supply for a given flight (restricted
  aircraft, unauthenticated fields, unavailable ETA) are stored as NULL.
- **Partitioning**: `live_flights` must have a daily partition created before
  inserts for that day — the DB consumer auto-creates today + N days ahead.
- **Authentication**: `squawk`, `vspeed`, `age` in `live_flights` and
  `squawk`/`icao_address`/`vspeed` in `flight_details` are populated by the
  `FlightDetails` RPC / authenticated feed; a free FR24 account is rejected by
  the feed, so these are typically NULL unless you have a paid subscription.

CREATE TABLE IF NOT EXISTS live_flights (
    ts timestamptz NOT NULL,
    ingested_at timestamptz NOT NULL DEFAULT now(),
    flightid bigint NOT NULL,
    lat double precision,
    lon double precision,
    track integer,
    alt integer,
    speed integer,
    icon smallint,
    status smallint,
    on_ground boolean,
    callsign text,
    source smallint,
    flight_number text,
    reg text,
    origin text,
    destination text,
    diverted_to text,
    type text,
    squawk integer,
    vspeed integer,
    age text,
    icao_address bigint,
    eta integer,
    position_buffer jsonb,
    server_time_ms bigint
) PARTITION BY RANGE (ts);

CREATE UNIQUE INDEX IF NOT EXISTS live_flights_flightid_ts_uidx
    ON live_flights (flightid, ts);

CREATE INDEX IF NOT EXISTS live_flights_ts_idx ON live_flights (ts);

CREATE INDEX IF NOT EXISTS live_flights_flightid_idx ON live_flights (flightid);

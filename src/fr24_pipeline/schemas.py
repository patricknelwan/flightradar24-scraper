from __future__ import annotations

from datetime import datetime

from pydantic import BaseModel, ConfigDict


class RecentPosition(BaseModel):
    delta_lat: int
    delta_lon: int
    delta_ms: int


class ExtraFlightInfo(BaseModel):
    flight: str | None = None
    reg: str | None = None
    origin: str | None = None
    destination: str | None = None
    diverted_to: str | None = None
    type: str | None = None
    squawk: int | None = None
    vspeed: int | None = None
    age: str | None = None
    icao_address: int | None = None
    eta: int | None = None


class FlightEvent(BaseModel):
    model_config = ConfigDict(extra="ignore")

    flightid: int
    ts: int
    lat: float | None = None
    lon: float | None = None
    track: int | None = None
    alt: int | None = None
    speed: int | None = None
    icon: int | None = None
    status: int | None = None
    on_ground: bool | None = None
    callsign: str | None = None
    source: int | None = None
    extra: ExtraFlightInfo | None = None
    position_buffer: list[RecentPosition] | None = None
    server_time_ms: int | None = None
    ingested_at: datetime


class EmsInfo(BaseModel):
    qnh: int | None = None
    amcp: int | None = None
    afms: int | None = None
    oat: int | None = None
    ias: int | None = None
    tas: int | None = None
    mach: int | None = None
    agps: int | None = None
    agpsdiff: int | None = None
    apflags: int | None = None
    wind_dir: int | None = None
    wind_speed: int | None = None
    rs: int | None = None


class TrailPointEvent(BaseModel):
    snapshot_id: int
    lat: float | None = None
    lon: float | None = None
    altitude: int | None = None
    spd: int | None = None
    heading: int | None = None
    vspd: int | None = None
    source: int | None = None


class FlightDetailsEvent(BaseModel):
    model_config = ConfigDict(extra="ignore")

    flightid: int
    icao_address: int | None = None
    reg: str | None = None
    typecode: str | None = None
    full_description: str | None = None
    flight_number: str | None = None
    origin_id: int | None = None
    destination_id: int | None = None
    diverted_to_id: int | None = None
    scheduled_departure: int | None = None
    scheduled_arrival: int | None = None
    actual_departure: int | None = None
    actual_arrival: int | None = None
    arr_terminal: str | None = None
    arr_gate: str | None = None
    baggage_belt: str | None = None
    traversed_distance: int | None = None
    remaining_distance: int | None = None
    elapsed_time: int | None = None
    remaining_time: int | None = None
    eta: int | None = None
    great_circle_distance: int | None = None
    mean_flight_time: int | None = None
    timestamp_ms: int | None = None
    lat: float | None = None
    lon: float | None = None
    track: int | None = None
    alt: int | None = None
    speed: int | None = None
    vspeed: int | None = None
    on_ground: bool | None = None
    callsign: str | None = None
    squawk: int | None = None
    source: int | None = None
    status: int | None = None
    ems: EmsInfo | None = None
    flight_trail: list[TrailPointEvent] | None = None
    position_buffer: list[RecentPosition] | None = None
    ingested_at: datetime

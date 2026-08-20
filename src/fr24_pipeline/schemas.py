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

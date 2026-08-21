from __future__ import annotations

from datetime import datetime

from . import pb
from .schemas import (
    EmsInfo,
    FlightDetailsEvent,
    RecentPosition,
    TrailPointEvent,
)


def ems_to_event(ems) -> EmsInfo | None:
    if ems is None or ems is pb.v1_pb2.EMSInfo():
        return None
    return EmsInfo(
        qnh=ems.qnh or None,
        amcp=ems.amcp or None,
        afms=ems.afms or None,
        oat=ems.oat or None,
        ias=ems.ias or None,
        tas=ems.tas or None,
        mach=ems.mach or None,
        agps=ems.agps or None,
        agpsdiff=ems.agpsdiff or None,
        apflags=ems.apflags or None,
        wind_dir=ems.wind_dir or None,
        wind_speed=ems.wind_speed or None,
        rs=ems.rs or None,
    )


def flight_details_to_event(
    response: "pb.v1_pb2.FlightDetailsResponse",
    ingested_at: datetime,
) -> FlightDetailsEvent:
    aircraft = response.aircraft_info
    schedule = response.schedule_info
    progress = response.flight_progress
    info = response.flight_info

    flight_trail = None
    if response.flight_trail_list:
        flight_trail = [
            TrailPointEvent(
                snapshot_id=tp.snapshot_id,
                lat=tp.lat,
                lon=tp.lon,
                altitude=tp.altitude,
                spd=tp.spd,
                heading=tp.heading,
                vspd=tp.vspd,
                source=tp.source,
            )
            for tp in response.flight_trail_list
        ]

    position_buffer = None
    if response.HasField("position_buffer"):
        positions = response.position_buffer.recent_positions_list
        if positions:
            position_buffer = [
                RecentPosition(
                    delta_lat=p.delta_lat,
                    delta_lon=p.delta_lon,
                    delta_ms=p.delta_ms,
                )
                for p in positions
            ]

    return FlightDetailsEvent(
        flightid=info.flightid,
        icao_address=aircraft.icao_address or None,
        reg=aircraft.reg or None,
        typecode=aircraft.type or None,
        full_description=aircraft.full_description or None,
        flight_number=schedule.flight_number or None,
        origin_id=schedule.origin_id or None,
        destination_id=schedule.destination_id or None,
        diverted_to_id=schedule.diverted_to_id or None,
        scheduled_departure=schedule.scheduled_departure or None,
        scheduled_arrival=schedule.scheduled_arrival or None,
        actual_departure=schedule.actual_departure or None,
        actual_arrival=schedule.actual_arrival or None,
        arr_terminal=schedule.arr_terminal or None,
        arr_gate=schedule.arr_gate or None,
        baggage_belt=schedule.baggage_belt or None,
        traversed_distance=progress.traversed_distance or None,
        remaining_distance=progress.remaining_distance or None,
        elapsed_time=progress.elapsed_time or None,
        remaining_time=progress.remaining_time or None,
        eta=progress.eta or None,
        great_circle_distance=progress.great_circle_distance or None,
        mean_flight_time=progress.mean_flight_time or None,
        timestamp_ms=info.timestamp_ms or None,
        lat=info.lat,
        lon=info.lon,
        track=info.track,
        alt=info.alt,
        speed=info.speed,
        vspeed=info.vspeed or None,
        on_ground=info.on_ground,
        callsign=info.callsign or None,
        squawk=info.squawk or None,
        source=info.source,
        status=info.status,
        ems=ems_to_event(info.ems_info),
        flight_trail=flight_trail,
        position_buffer=position_buffer,
        ingested_at=ingested_at,
    )

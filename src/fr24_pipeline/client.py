from __future__ import annotations

import secrets
import time
from functools import lru_cache
from typing import NamedTuple

import httpx

from . import pb
from .auth import LiveAuth
from .config import Settings
from .grpc_web import encode_message, parse_response

BASE_URL = "https://data-feed.flightradar24.com/fr24.feed.api.v1.Feed"
ENDPOINT = f"{BASE_URL}/LiveFeed"

PLATFORM_VERSION = "25.061.0929"

NANOID_ALPHABET = (
    "useandom-26T198340PX75pxJACKVERYMINDBUSHWOLF_GQZbfghjklqvwyzrict"
)
BASE32_DIGITS = "0123456789abcdefghijklmnopqrstuv"

USER_AGENT = (
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36"
    " (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
)


class BBox(NamedTuple):
    south: float
    north: float
    west: float
    east: float


def jsnum_to_base32(n: int) -> str:
    if n == 0:
        return "0"
    out = []
    while n:
        n, rem = divmod(n, 32)
        out.append(BASE32_DIGITS[rem])
    out.reverse()
    return "".join(out)


def nanoid(size: int = 21) -> str:
    data = secrets.token_bytes(size)
    return "".join(NANOID_ALPHABET[b & 63] for b in reversed(data))


def make_device_id() -> str:
    return f"web-{jsnum_to_base32(int(time.time() * 1000))}-{nanoid()}"


@lru_cache(maxsize=1)
def get_device_id() -> str:
    return make_device_id()


def build_headers(settings: Settings) -> dict[str, str]:
    headers = {
        "Accept": "*/*",
        "Content-Type": "application/grpc-web+proto",
        "DNT": "1",
        "Origin": "https://www.flightradar24.com",
        "Referer": "https://www.flightradar24.com/",
        "User-Agent": USER_AGENT,
        "X-Grpc-Web": "1",
        "X-User-Agent": "grpc-web-javascript/0.1",
        "x-envoy-retry-grpc-on": "unavailable",
        "fr24-device-id": get_device_id(),
        "fr24-platform": f"web-{PLATFORM_VERSION}",
    }
    return headers


BASE_FIELDS = ("flight", "reg", "route", "type")


def build_live_feed_request(
    settings: Settings, bbox: BBox, fields: list[str]
) -> "pb.v1_pb2.LiveFeedRequest":
    from google.protobuf.field_mask_pb2 import FieldMask

    return pb.v1_pb2.LiveFeedRequest(
        bounds=pb.v1_pb2.LocationBoundaries(
            north=bbox.north,
            south=bbox.south,
            west=bbox.west,
            east=bbox.east,
        ),
        settings=pb.v1_pb2.VisibilitySettings(
            sources_list=list(range(10)),
            services_list=list(range(12)),
            traffic_type=pb.v1_pb2.TrafficType.ALL,
            only_restricted=False,
        ),
        field_mask=FieldMask(paths=fields),
        highlight_mode=False,
        stats=False,
        limit=settings.limit,
        maxage=settings.maxage,
        restriction_mode=pb.v1_pb2.RestrictionVisibility.NOT_VISIBLE,
    )


class LiveFeedClient:
    def __init__(self, settings: Settings) -> None:
        self._settings = settings
        self._headers = build_headers(settings)
        self._client: httpx.AsyncClient | None = None
        self._session = None
        self._auth = LiveAuth(settings)

    async def __aenter__(self) -> "LiveFeedClient":
        await self._auth.start()
        if self._settings.impersonate:
            from curl_cffi.requests import AsyncSession

            self._session = AsyncSession(impersonate="chrome")
        else:
            self._client = httpx.AsyncClient(http2=True)
        return self

    async def __aexit__(self, *exc: object) -> None:
        if self._client is not None:
            await self._client.aclose()
        if self._session is not None:
            await self._session.close()
        await self._auth.aclose()

    def _requested_fields(self) -> list[str]:
        requested = [
            f.strip() for f in self._settings.fields.split(",") if f.strip()
        ]
        if self._auth.has_credentials():
            return requested
        capped = [f for f in requested if f in BASE_FIELDS]
        return capped or list(BASE_FIELDS)

    async def _post(
        self,
        method_name: str,
        request_factory,
        response_type: type,
    ) -> "pb.v1_pb2.Message":
        response = await self._send(method_name, request_factory())
        if not response.content and self._auth.has_credentials():
            self._auth.disable()
            response = await self._send(method_name, request_factory())
        return parse_response(response.content, response_type)

    async def _send(
        self, method_name: str, request: "pb.v1_pb2.Message"
    ) -> httpx.Response:
        await self._auth.ensure_valid()
        headers = {**self._headers, **self._auth.headers()}
        body = encode_message(request)
        url = f"{BASE_URL}/{method_name}"
        if self._session is not None:
            response = await self._session.post(url, headers=headers, content=body)
        else:
            response = await self._client.post(url, headers=headers, content=body)
        response.raise_for_status()
        return response

    async def fetch(self, bbox: BBox) -> "pb.v1_pb2.LiveFeedResponse":
        def factory() -> "pb.v1_pb2.LiveFeedRequest":
            return build_live_feed_request(
                self._settings, bbox, self._requested_fields()
            )

        return await self._post(
            "LiveFeed", factory, pb.v1_pb2.LiveFeedResponse
        )

    async def fetch_flight_details(
        self, flight_id: int
    ) -> "pb.v1_pb2.FlightDetailsResponse":
        def factory() -> "pb.v1_pb2.FlightDetailsRequest":
            return pb.v1_pb2.FlightDetailsRequest(
                flight_id=flight_id,
                restriction_mode=pb.v1_pb2.RestrictionVisibility.NOT_VISIBLE,
                verbose=True,
            )

        return await self._post(
            "FlightDetails", factory, pb.v1_pb2.FlightDetailsResponse
        )

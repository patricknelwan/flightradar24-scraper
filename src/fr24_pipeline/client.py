from __future__ import annotations

import secrets
import time
from typing import NamedTuple

import httpx

from . import pb
from .config import Settings
from .grpc_web import encode_message, parse_response

ENDPOINT = "https://data-feed.flightradar24.com/fr24.feed.api.v1.Feed/LiveFeed"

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
        "fr24-device-id": make_device_id(),
        "fr24-platform": f"web-{PLATFORM_VERSION}",
    }
    if settings.token:
        headers["authorization"] = f"Bearer {settings.token}"
    return headers


def build_live_feed_request(settings: Settings, bbox: BBox) -> "pb.v1_pb2.LiveFeedRequest":
    from google.protobuf.field_mask_pb2 import FieldMask

    fields = [f.strip() for f in settings.fields.split(",") if f.strip()]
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

    async def __aenter__(self) -> "LiveFeedClient":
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

    async def fetch(self, bbox: BBox) -> "pb.v1_pb2.LiveFeedResponse":
        body = encode_message(build_live_feed_request(self._settings, bbox))
        if self._session is not None:
            response = await self._session.post(
                ENDPOINT, headers=self._headers, content=body
            )
        else:
            response = await self._client.post(
                ENDPOINT, headers=self._headers, content=body
            )
        response.raise_for_status()
        return parse_response(response.content, pb.v1_pb2.LiveFeedResponse)

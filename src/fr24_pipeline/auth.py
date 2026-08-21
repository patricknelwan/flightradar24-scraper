from __future__ import annotations

import asyncio
import base64
import json
import logging
from datetime import datetime, timedelta, timezone
from typing import NamedTuple

import httpx

from .config import Settings

logger = logging.getLogger(__name__)

LOGIN_URL = "https://www.flightradar24.com/user/login"

DEFAULT_LOGIN_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (X11; Linux x86_64; rv:150.0) Gecko/20100101 Firefox/150.0"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;"
    "q=0.9,image/avif,image/webp,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.5",
    "Accept-Encoding": "gzip, deflate, zstd",
    "Content-Type": "application/x-www-form-urlencoded",
    "Origin": "https://www.flightradar24.com",
    "Referer": "https://www.flightradar24.com/",
    "Sec-Fetch-Dest": "empty",
    "Sec-Fetch-Mode": "cors",
    "Sec-Fetch-Site": "same-site",
    "TE": "trailers",
}

REFRESH_MARGIN_SECONDS = 300
LOGIN_RETRY_BACKOFF = 30.0


class Credentials(NamedTuple):
    token: str
    subscription_key: str | None


def decode_token_payload(token: str) -> dict:
    _, payload, _ = token.split(".")
    padded = payload + "=" * (-len(payload) % 4)
    return json.loads(base64.urlsafe_b64decode(padded))


def token_expiry(token: str) -> datetime | None:
    try:
        exp = decode_token_payload(token).get("exp")
    except Exception:
        return None
    if exp is None:
        return None
    return datetime.fromtimestamp(exp, tz=timezone.utc)


async def login_username_password(
    session: httpx.AsyncClient | object,
    username: str,
    password: str,
) -> Credentials:
    post = session.post
    response = await post(
        LOGIN_URL,
        data={"email": username, "password": password},
        headers=DEFAULT_LOGIN_HEADERS,
    )
    response.raise_for_status()
    data = response.json()
    user_data = data.get("userData") or {}
    token = user_data.get("accessToken")
    if not token:
        raise RuntimeError("login response did not contain an accessToken")
    return Credentials(
        token=token,
        subscription_key=user_data.get("subscriptionKey"),
    )


class LiveAuth:
    def __init__(self, settings: Settings) -> None:
        self._settings = settings
        self._credentials: Credentials | None = None
        self._session: httpx.AsyncClient | None = None
        self._curl_session = None
        self._retry_task: asyncio.Task | None = None

    async def start(self) -> None:
        settings = self._settings
        if settings.token:
            self._credentials = Credentials(
                token=settings.token,
                subscription_key=settings.subscription_key,
            )
            logger.info(
                "using token from config (expires at %s)",
                token_expiry(settings.token),
            )
            return
        if settings.username and settings.password:
            if settings.impersonate:
                from curl_cffi.requests import AsyncSession

                self._curl_session = AsyncSession(impersonate="chrome")
            else:
                self._session = httpx.AsyncClient(http2=True)
            if await self._try_login():
                return
            logger.error(
                "initial login failed, running anonymous until auth succeeds"
            )
            self._retry_task = asyncio.create_task(self._retry_login())
            return
        logger.info("no credentials provided, using anonymous access")

    async def _try_login(self) -> bool:
        try:
            credentials = await login_username_password(
                self._curl_session or self._session,
                self._settings.username,
                self._settings.password,
            )
            self._credentials = credentials
            logger.info(
                "logged in, token expires at %s",
                token_expiry(credentials.token),
            )
            return True
        except Exception:
            logger.warning(
                "login attempt failed; will retry",
                exc_info=True,
            )
            return False

    async def _retry_login(self) -> None:
        while self._credentials is None:
            await asyncio.sleep(LOGIN_RETRY_BACKOFF)
            if await self._try_login():
                return

    async def ensure_valid(self) -> None:
        if self._credentials is None:
            return
        if not (self._settings.username and self._settings.password):
            return
        expiry = token_expiry(self._credentials.token)
        if expiry is None:
            return
        if datetime.now(timezone.utc) >= expiry - timedelta(
            seconds=REFRESH_MARGIN_SECONDS
        ):
            logger.info("token near expiry, refreshing")
            if not await self._try_login():
                logger.error("re-login failed, keeping current token")

    def headers(self) -> dict[str, str]:
        if self._credentials is None:
            return {}
        return {"authorization": f"Bearer {self._credentials.token}"}

    def has_credentials(self) -> bool:
        return self._credentials is not None

    def disable(self) -> None:
        if self._credentials is None:
            return
        logger.warning(
            "authentication rejected by the feed, disabling and continuing "
            "as anonymous"
        )
        self._credentials = None
        if self._retry_task is not None:
            self._retry_task.cancel()
            self._retry_task = None

    async def aclose(self) -> None:
        if self._retry_task is not None:
            self._retry_task.cancel()
            try:
                await self._retry_task
            except asyncio.CancelledError:
                pass
        if self._session is not None:
            await self._session.aclose()
        if self._curl_session is not None:
            await self._curl_session.close()

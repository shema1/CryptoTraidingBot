"""Ping зовнішнього сервісу dead-man's switch, напр. Healthchecks.io (ТЗ §12, T5.7).

Лише транспорт: коли надсилати, вирішує `app/core/heartbeat.py`. URL перевірки — секрет (хто його знає, той може
«оживляти» мертвий бот), тому жоден виняток звідси не несе ні URL, ні тексту чужого винятку (`aiohttp` кладе URL у
свої повідомлення): назовні — лише `HeartbeatError` з назвою типу або кодом відповіді. Повторів тут немає.
"""

from __future__ import annotations

import asyncio
from typing import Final, Protocol

import aiohttp
from pydantic import SecretStr

HEARTBEAT_TIMEOUT_S: Final = 10.0


class HeartbeatError(Exception):
    """Ping не доставлено (або сервіс його не прийняв)."""


class HeartbeatTransport(Protocol):
    """HTTP GET, повертає статус. Тести підставляють скрипт; прод — `AiohttpHeartbeatTransport`."""

    async def get(self, url: str) -> int: ...

    async def aclose(self) -> None: ...


class AiohttpHeartbeatTransport:
    """Одна лінива сесія aiohttp. Редиректи не виконуються: секретний URL не має піти на інший хост."""

    def __init__(self) -> None:
        self._session: aiohttp.ClientSession | None = None

    async def get(self, url: str) -> int:
        session = self._session
        if session is None or session.closed:
            session = aiohttp.ClientSession()
            self._session = session
        async with session.get(url, allow_redirects=False) as response:
            return response.status

    async def aclose(self) -> None:
        session = self._session
        self._session = None
        if session is not None and not session.closed:
            await session.close()


class HeartbeatClient:
    def __init__(
        self,
        *,
        url: SecretStr,
        transport: HeartbeatTransport | None = None,
        timeout_s: float = HEARTBEAT_TIMEOUT_S,
    ) -> None:
        self._url = url
        self._transport = transport if transport is not None else AiohttpHeartbeatTransport()
        self._timeout_s = timeout_s

    async def ping(self) -> None:
        """Повертається лише після відповіді 2xx; інакше `HeartbeatError`."""
        failure: str | None = None
        status = 0
        try:
            async with asyncio.timeout(self._timeout_s):
                status = await self._transport.get(self._url.get_secret_value())
        except Exception as exc:  # noqa: BLE001 — будь-який збій транспорту = «не доставлено»; тип зберігається
            failure = type(exc).__name__
        if failure is None and not 200 <= status < 300:
            failure = f"HTTP {status}"
        if failure is not None:
            # Поза `except`: виняток із URL не потрапляє навіть у `__context__`.
            raise HeartbeatError(failure)

    async def aclose(self) -> None:
        await self._transport.aclose()

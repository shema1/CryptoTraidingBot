"""Клієнт Telegram Bot API (ТЗ §12, T5.6).

Лише транспорт: що, коли й скільки разів надсилати, вирішує `app/notify/`. Токен — частина URL Bot API, тому
жоден виняток звідси не несе ні URL, ні тексту чужого винятку (`aiohttp` кладе URL у свої повідомлення): назовні —
лише `TelegramError` з назвою типу. Повторів тут немає.
"""

from __future__ import annotations

import asyncio
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Final, Protocol

import aiohttp
from pydantic import SecretStr

TELEGRAM_API_BASE: Final = "https://api.telegram.org"
# Ліміт тексту `sendMessage` (Bot API). Рахується в одиницях UTF-16 — так надійно й для емодзі.
TELEGRAM_TEXT_LIMIT: Final = 4096
DEFAULT_TIMEOUT_S: Final = 10.0
# Пауза після 429 без `parameters.retry_after`.
DEFAULT_RETRY_AFTER_S: Final = 30
_ELLIPSIS: Final = "…"
_DESCRIPTION_LIMIT: Final = 200


class TelegramError(Exception):
    """Повідомлення не доставлено (або доставку не підтверджено)."""


class TelegramUnavailable(TelegramError):
    """Мережа, тайм-аут, 5xx чи нерозбірлива відповідь: повтор пізніше. Повідомлення могло й дійти."""


class TelegramRetryAfter(TelegramError):
    """429: наступний запит не раніше ніж за `retry_after_s` секунд."""

    def __init__(self, retry_after_s: int) -> None:
        super().__init__(f"Telegram flood limit, retry after {retry_after_s}s")
        self.retry_after_s = retry_after_s


class TelegramRejected(TelegramError):
    """4xx крім 429: той самий запит не пройде й пізніше (поганий токен, чат, текст)."""

    def __init__(self, status: int, description: str) -> None:
        super().__init__(f"Telegram rejected the request: {status} {description}")
        self.status = status
        self.description = description


@dataclass(frozen=True, slots=True)
class HttpReply:
    """Відповідь сервера: статус і розібраний JSON (`None` — не JSON)."""

    status: int
    body: object


class TelegramTransport(Protocol):
    """HTTP POST з JSON. Тести підставляють скрипт; прод — `AiohttpTelegramTransport`."""

    async def post(self, url: str, payload: Mapping[str, object]) -> HttpReply: ...

    async def aclose(self) -> None: ...


class AiohttpTelegramTransport:
    """Одна лінива сесія aiohttp. Редиректи не виконуються: URL з токеном не має піти на інший хост."""

    def __init__(self) -> None:
        self._session: aiohttp.ClientSession | None = None

    async def post(self, url: str, payload: Mapping[str, object]) -> HttpReply:
        session = self._session
        if session is None or session.closed:
            session = aiohttp.ClientSession()
            self._session = session
        async with session.post(url, json=dict(payload), allow_redirects=False) as response:
            try:
                body: object = await response.json(content_type=None)
            except (ValueError, aiohttp.ContentTypeError):
                body = None
            return HttpReply(response.status, body)

    async def aclose(self) -> None:
        session = self._session
        self._session = None
        if session is not None and not session.closed:
            await session.close()


class TelegramClient:
    def __init__(
        self,
        *,
        token: SecretStr,
        chat_id: str,
        transport: TelegramTransport | None = None,
        timeout_s: float = DEFAULT_TIMEOUT_S,
        base_url: str = TELEGRAM_API_BASE,
    ) -> None:
        self._token = token
        self._chat_id = chat_id
        self._transport = transport if transport is not None else AiohttpTelegramTransport()
        self._timeout_s = timeout_s
        self._base_url = base_url

    async def send_message(self, text: str) -> int:
        """Надіслати текст у налаштований чат; повертає `message_id`. Без `parse_mode` — текст лише як є."""
        result = await self._call(
            "sendMessage",
            {
                "chat_id": self._chat_id,
                "text": truncate_text(text),
                "link_preview_options": {"is_disabled": True},
            },
        )
        message_id = result.get("message_id") if isinstance(result, Mapping) else None
        if type(message_id) is not int:
            raise TelegramUnavailable("reply without message_id")
        return message_id

    async def aclose(self) -> None:
        await self._transport.aclose()

    async def _call(self, method: str, payload: Mapping[str, object]) -> object:
        url = f"{self._base_url}/bot{self._token.get_secret_value()}/{method}"
        failure: str | None = None
        try:
            async with asyncio.timeout(self._timeout_s):
                reply = await self._transport.post(url, payload)
        except Exception as exc:  # noqa: BLE001 — будь-який збій транспорту = «недоступний»; тип зберігається
            failure = type(exc).__name__
        if failure is not None:
            # Поза `except`: виняток із URL (а з ним токеном) не потрапляє навіть у `__context__`.
            raise TelegramUnavailable(failure)
        return self._result(reply)

    def _result(self, reply: HttpReply) -> object:
        body = reply.body if isinstance(reply.body, Mapping) else {}
        if reply.status == 429:
            raise TelegramRetryAfter(_retry_after(body))
        if 400 <= reply.status < 500:
            raise TelegramRejected(reply.status, self._description(body))
        if reply.status != 200 or body.get("ok") is not True:
            raise TelegramUnavailable(f"HTTP {reply.status}")
        return body.get("result")

    def _description(self, body: Mapping[object, object]) -> str:
        description = body.get("description")
        if not isinstance(description, str):
            return ""
        return description.replace(self._token.get_secret_value(), "***")[:_DESCRIPTION_LIMIT]


def _retry_after(body: Mapping[object, object]) -> int:
    parameters = body.get("parameters")
    value = parameters.get("retry_after") if isinstance(parameters, Mapping) else None
    return value if type(value) is int and value > 0 else DEFAULT_RETRY_AFTER_S


def truncate_text(text: str, limit: int = TELEGRAM_TEXT_LIMIT) -> str:
    """Обрізати до `limit` одиниць UTF-16 (з «…»), не розриваючи символ."""
    if len(text.encode("utf-16-le", errors="replace")) <= 2 * limit:
        return text
    used = 0
    for index, char in enumerate(text):
        used += 2 if ord(char) > 0xFFFF else 1
        if used > limit - 1:
            return text[:index] + _ELLIPSIS
    return text

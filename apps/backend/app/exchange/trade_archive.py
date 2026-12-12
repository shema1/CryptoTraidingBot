"""Публічний архів угод Bybit `public.bybit.com/trading` (T2.26, рішення 0060 розділ 1).

Один файл на добу UTC: `<SYMBOL>/<SYMBOL><YYYY-MM-DD>.csv.gz`. Ключі не потрібні, ордерів немає — лише GET
публічних файлів mainnet. Розбір рядків — не тут (`app/data/order_flow.py`): клієнт віддає сирі gzip-байти шматками,
щоб доба (до ~155 МБ) не лежала в пам'яті цілком і не записувалась на диск.

Rate limit (ТЗ §6.5): один GET — один токен публічної черги mainnet процесу (`PublicRateLimiter`, пріоритет `DATA`,
група `MARKET`), тобто частки того процесу, чий лімітер передано (воркер — `ProcessRole.WORKER`). Файли роздає
CloudFront, не `api.bybit.com`, тож власного ліміту архіву Bybit не публікує; токен на файл — консервативно і
не дає архіву забрати частку в REST-запитів того самого процесу.

Відповіді: 200 — тіло; 404 — `ArchiveDayMissing` (доби ще немає або символ тоді не торгувався); 429 — `RateLimited`
(пауза черги, повтор лімітера); інше — `ExchangeUnavailable`. Обрив чи тиша довше `ARCHIVE_READ_TIMEOUT_S` під час
читання тіла — `ExchangeTimeout` / `ExchangeUnavailable`: доба не дочитана, викликач її не пише.
Автодекомпресію aiohttp вимкнено: файл — gzip сам по собі, і `Content-Encoding` CDN не має його розпаковувати.
"""

from __future__ import annotations

import re
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from typing import Final

import aiohttp

from app.core.clock import now_ms
from app.exchange.errors import ExchangeError, ExchangeTimeout, ExchangeUnavailable, RateLimited
from app.exchange.rate_limit import (
    BybitHost,
    EndpointGroup,
    PublicRateLimiter,
    RequestPriority,
    retry_after_ms_from,
)

ARCHIVE_ORIGIN: Final = "https://public.bybit.com"
ARCHIVE_PATH: Final = "/trading"
DAY_MS: Final = 86_400_000
# З'єднання — до 30 с; між шматками тіла — до 60 с тиші (великий файл іде хвилинами, тож загального таймауту немає).
ARCHIVE_CONNECT_TIMEOUT_S: Final = 30.0
ARCHIVE_READ_TIMEOUT_S: Final = 60.0
ARCHIVE_CHUNK_BYTES: Final = 1 << 20

_RAW_SYMBOL: Final = re.compile(r"\A[A-Z0-9]+\Z")


class ArchiveDayMissing(ExchangeError):
    """Файлу доби в архіві немає (HTTP 404). Не мережевий збій: повтор зараз нічого не змінить."""

    def __init__(self, url: str) -> None:
        super().__init__(f"архів угод: немає файлу {url}")
        self.url = url


def archive_day_name(raw_symbol: str, day_ms: int) -> str:
    """`BTCUSDT`, початок доби UTC → `BTCUSDT/BTCUSDT2021-10-15.csv.gz`. Біржовий символ, не CCXT."""
    if type(raw_symbol) is not str or _RAW_SYMBOL.fullmatch(raw_symbol) is None:
        raise ValueError("raw_symbol має бути біржовим символом Bybit, напр. BTCUSDT")
    if type(day_ms) is not int or isinstance(day_ms, bool) or day_ms < 0 or day_ms % DAY_MS != 0:
        raise ValueError("day_ms має бути початком доби UTC у мс")
    day = datetime.fromtimestamp(day_ms // 1000, tz=UTC).strftime("%Y-%m-%d")
    return f"{raw_symbol}/{raw_symbol}{day}.csv.gz"


class TradeArchiveClient:
    """GET файлів архіву через публічну чергу mainnet. Сесія aiohttp створюється при першому запиті."""

    def __init__(
        self,
        limiter: PublicRateLimiter,
        *,
        origin: str = ARCHIVE_ORIGIN,
        connect_timeout_s: float = ARCHIVE_CONNECT_TIMEOUT_S,
        read_timeout_s: float = ARCHIVE_READ_TIMEOUT_S,
        chunk_bytes: int = ARCHIVE_CHUNK_BYTES,
    ) -> None:
        if not isinstance(limiter, PublicRateLimiter):
            raise TypeError("limiter має бути PublicRateLimiter (limiter.for_public(BybitHost.MAINNET))")
        if limiter.host is not BybitHost.MAINNET:
            raise ValueError("архів угод — дані mainnet: потрібна публічна черга api.bybit.com")
        if connect_timeout_s <= 0 or read_timeout_s <= 0:
            raise ValueError("таймаути архіву мають бути > 0")
        if type(chunk_bytes) is not int or chunk_bytes < 1:
            raise ValueError("chunk_bytes має бути int ≥ 1")
        self._limiter = limiter
        self._origin = origin.rstrip("/")
        self._timeout = aiohttp.ClientTimeout(total=None, sock_connect=connect_timeout_s, sock_read=read_timeout_s)
        self._chunk_bytes = chunk_bytes
        self._session: aiohttp.ClientSession | None = None
        self._closed = False

    def day_url(self, raw_symbol: str, day_ms: int) -> str:
        return f"{self._origin}{ARCHIVE_PATH}/{archive_day_name(raw_symbol, day_ms)}"

    @asynccontextmanager
    async def open_day(self, raw_symbol: str, day_ms: int) -> AsyncIterator[AsyncIterator[bytes]]:
        """Відкрити файл доби: `async with client.open_day(...) as chunks: async for chunk in chunks`.

        Запит — під токен лімітера (429 повторює лімітер з паузою); тіло читається вже поза ним. Вихід з блоку
        звільняє з'єднання навіть посеред тіла.
        """
        url = self.day_url(raw_symbol, day_ms)

        async def request() -> aiohttp.ClientResponse:
            return await self._request(url)

        response = await self._limiter.call(
            priority=RequestPriority.DATA, group=EndpointGroup.MARKET, operation=request, retry=True
        )
        try:
            yield self._chunks(response, url)
        finally:
            response.release()

    async def aclose(self) -> None:
        """Закрити сесію. Повторний виклик — нічого."""
        self._closed = True
        if self._session is not None:
            session, self._session = self._session, None
            await session.close()

    def _ensure_session(self) -> aiohttp.ClientSession:
        if self._closed:
            raise ExchangeUnavailable("клієнт архіву закрито")
        if self._session is None:
            self._session = aiohttp.ClientSession(timeout=self._timeout, auto_decompress=False)
        return self._session

    async def _request(self, url: str) -> aiohttp.ClientResponse:
        session = self._ensure_session()
        try:
            response = await session.get(url, headers={"Accept-Encoding": "identity"})
        except TimeoutError as exc:
            raise ExchangeTimeout(f"архів угод: таймаут з'єднання {url}") from exc
        except aiohttp.ClientError as exc:
            raise ExchangeUnavailable(f"архів угод: {type(exc).__name__} {url}") from exc
        if response.status == 200:
            return response
        status = response.status
        retry_after = response.headers.get("Retry-After")
        response.release()
        if status == 404:
            raise ArchiveDayMissing(url)
        if status == 429:
            raise RateLimited(
                f"архів угод: HTTP 429 {url}",
                retry_after_ms=retry_after_ms_from(retry_after=retry_after, reset_ts_ms=None, now=now_ms()),
            )
        raise ExchangeUnavailable(f"архів угод: HTTP {status} {url}")

    async def _chunks(self, response: aiohttp.ClientResponse, url: str) -> AsyncIterator[bytes]:
        try:
            async for chunk in response.content.iter_chunked(self._chunk_bytes):
                yield chunk
        except TimeoutError as exc:
            raise ExchangeTimeout(f"архів угод: тиша під час читання {url}") from exc
        except aiohttp.ClientError as exc:
            raise ExchangeUnavailable(f"архів угод: обрив під час читання {url} ({type(exc).__name__})") from exc

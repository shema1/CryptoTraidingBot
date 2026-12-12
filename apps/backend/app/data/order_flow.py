"""Потік ордерів: годинні агрегати з публічного архіву угод Bybit (ТЗ §4.4, рішення 0060 розділи 1–2, T2.26).

Файл доби (`app/exchange/trade_archive.py`) читається потоком: gzip-шматок → рядки CSV → суми години в пам'яті.
Сирі файли не зберігаються. Колонки — за назвами заголовка (у 2021 немає `RPI`, у 2026 є), порядок рядків у файлі не
важливий (2021 — спадний, 2023+ — зростаючий). `timestamp` — секунди з дробом рядком (0–4 знаки) → цілі мс без
`float`, дріб відкидається до мс. `size`, `price` — `Decimal`, суми — точні (контекст з пасткою `Inexact`).
Сторона — поле `side` (сторона taker, `TODO(verify-bybit)`: звірка з WS `publicTrade` — частина 2 T2.26).

Доба пишеться в `order_flow_hourly` **однією транзакцією** і лише після повного розбору: перервана доба не лишає
частини, повтор качає її знову. Вставка `ON CONFLICT DO NOTHING`: повтор задачі не дублює рядків, а повні доби
(`count` рядків доби) не качаються вдруге. Година без угод — рядок з нулями.

Прогалини (`data_gaps.source = order_flow`, `timeframe = 1h`) рахуються з БД авторитетно на кожному проході
(`sync_open_gaps`): година — прогалина, якщо немає рядка (доби немає в архіві, вона пошкоджена чи не докачана), немає
свічки 1h, сума `buy_qty + sell_qty` не дорівнює `candles.volume` точно, або є `RPI`-угоди (до перевірки в фічі не
йдуть, рішення 0060 розділ 1 п. 2). Причина — у лог (`order_flow_gap_reasons`) і в `jobs.result`. Свічки докачано
пізніше — наступний прохід закриє прогалини без нового завантаження. Інтерполяції немає.

Мережа — поза транзакцією: GET через публічну чергу mainnet частки воркера (`DATA`). Розбір шматка — у потоці
(`asyncio.to_thread`), щоб heartbeat воркера не стояв на великій добі.
"""

from __future__ import annotations

import asyncio
import csv
import uuid
import zlib
from collections.abc import AsyncIterator, Awaitable, Callable, Iterable, Mapping, Sequence
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from dataclasses import dataclass, field
from decimal import Decimal, Inexact, InvalidOperation, localcontext
from typing import Any, Final, Protocol

from sqlalchemy import and_, func, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.clock import now_ms
from app.core.config import DAY_MS, DEFAULT_ORDER_FLOW_PARALLEL_DAYS, H1_MS, ORDER_FLOW_PARALLEL_DAYS_MAX
from app.core.logging import get_logger
from app.data.backfill import EXCHANGE, GAP_SYNC_ATTEMPTS, SessionFactory
from app.data.derivatives import _series_floor, derivative_symbols
from app.data.gaps import find_gaps, is_open_gap_conflict, sync_open_gaps
from app.data.models import Candle, OrderFlowHourly
from app.exchange.bybit import exchange_symbol
from app.exchange.errors import ExchangeError
from app.exchange.trade_archive import ArchiveDayMissing
from app.jobs.models import Job

_LOG = get_logger("app.data")

JOB_KIND_ORDER_FLOW: Final = "backfill_order_flow"
ORDER_FLOW_DEDUP_KEY: Final = "backfill_order_flow"
# Після інструментів (190), свічок (200) і деривативів (210): звірка з `volume` потребує свічок 1h.
ORDER_FLOW_JOB_PRIORITY: Final = 220
ORDER_FLOW_GAP_SOURCE: Final = "order_flow"
ORDER_FLOW_TIMEFRAME: Final = "1h"
ARCHIVE_SOURCE: Final = "archive"
# Мережевий збій доби: ще дві спроби з паузою 5 с, 10 с. 404 і пошкоджений файл не повторюються.
ARCHIVE_DAY_ATTEMPTS: Final = 3
ARCHIVE_RETRY_BASE_MS: Final = 5_000
HOURS_PER_DAY: Final = DAY_MS // H1_MS
REQUIRED_COLUMNS: Final = ("timestamp", "symbol", "side", "size", "price")
RPI_COLUMN: Final = "RPI"
# Розбіжних годин у лог — не більше стількох прикладів на символ (решта — лише лічильник).
GAP_SAMPLE_LIMIT: Final = 10

_ACTIVE_JOB_STATUSES: Final = ("QUEUED", "RUNNING")
_DECIMAL_PRECISION: Final = 60

Sleep = Callable[[int], Awaitable[None]]
Progress = Callable[[int, int], Awaitable[None]]


class TradeArchiveSource(Protocol):
    """Джерело файлів архіву (`BybitAdapter.open_trade_archive_day`). Тести підставляють фейк."""

    def open_trade_archive_day(
        self, *, symbol: str, day_ms: int
    ) -> AbstractAsyncContextManager[AsyncIterator[bytes]]: ...


class ArchiveFormatError(ValueError):
    """Файл доби пошкоджений або не того формату: доба не пишеться, її години — прогалина."""


@dataclass(frozen=True, slots=True)
class HourFlow:
    """Агрегат однієї години (рядок `order_flow_hourly` без біржі, символу й джерела)."""

    open_time_ms: int
    n_trades: int
    rpi_n_trades: int
    buy_qty: Decimal
    sell_qty: Decimal
    buy_notional: Decimal
    sell_notional: Decimal
    max_trade_notional: Decimal


def parse_archive_timestamp_ms(raw: str) -> int:
    """`"1634342398.1897"` → `1634342398189`: цифри з необов'язковим дробом, дріб відкидається до мс, без `float`."""
    whole, dot, frac = raw.partition(".")
    if not (whole.isascii() and whole.isdigit()):
        raise ArchiveFormatError(f"timestamp: {raw!r}")
    if dot and not (frac.isascii() and frac.isdigit()):
        raise ArchiveFormatError(f"timestamp: {raw!r}")
    return int(whole) * 1000 + int((frac + "000")[:3])


def _positive(raw: str, name: str) -> Decimal:
    try:
        value = Decimal(raw)
    except InvalidOperation as exc:
        raise ArchiveFormatError(f"{name}: {raw!r}") from exc
    if not value.is_finite() or value <= 0:
        raise ArchiveFormatError(f"{name}: {raw!r}")
    return value


@dataclass(frozen=True, slots=True)
class _Header:
    width: int
    timestamp: int
    symbol: int
    side: int
    size: int
    price: int
    rpi: int | None

    @classmethod
    def parse(cls, line: str) -> _Header:
        names = next(csv.reader([line]))
        if len(set(names)) != len(names):
            raise ArchiveFormatError(f"заголовок з дублями колонок: {names}")
        missing = [name for name in REQUIRED_COLUMNS if name not in names]
        if missing:
            raise ArchiveFormatError(f"у заголовку немає колонок {missing}: {names}")
        index = {name: position for position, name in enumerate(names)}
        return cls(
            width=len(names),
            timestamp=index["timestamp"],
            symbol=index["symbol"],
            side=index["side"],
            size=index["size"],
            price=index["price"],
            rpi=index.get(RPI_COLUMN),
        )


class DayParser:
    """Розбір файлу однієї доби: `feed(gzip-шматок)` … `finish()` → години.

    Не потокобезпечний: шматки подаються послідовно (з `asyncio.to_thread` — по одному). Межі шматків можуть
    рвати рядок, gzip-заголовок чи блок. Кілька gzip-членів підряд — один потік. Будь-яка невідповідність —
    `ArchiveFormatError`, і доба цілком відкидається.
    """

    def __init__(self, *, raw_symbol: str, day_ms: int, floor_ms: int) -> None:
        if day_ms % DAY_MS != 0:
            raise ValueError("day_ms має бути початком доби UTC")
        if floor_ms % H1_MS != 0:
            raise ValueError("floor_ms має бути вирівняний за 1h")
        self._raw_symbol = raw_symbol
        self._day_ms = day_ms
        self._floor_ms = floor_ms
        self._inflate = zlib.decompressobj(wbits=31)
        self._tail = b""
        self._header: _Header | None = None
        self._finished = False
        self._n = [0] * HOURS_PER_DAY
        self._rpi = [0] * HOURS_PER_DAY
        zero = Decimal(0)
        self._buy_qty = [zero] * HOURS_PER_DAY
        self._sell_qty = [zero] * HOURS_PER_DAY
        self._buy_notional = [zero] * HOURS_PER_DAY
        self._sell_notional = [zero] * HOURS_PER_DAY
        self._max_notional = [zero] * HOURS_PER_DAY
        self._decimals: dict[str, Decimal] = {}

    @property
    def trades(self) -> int:
        return sum(self._n)

    def feed(self, chunk: bytes) -> None:
        if self._finished:
            raise RuntimeError("DayParser уже завершено")
        self._consume(self._decompress(chunk), final=False)

    def finish(self) -> tuple[HourFlow, ...]:
        if self._finished:
            raise RuntimeError("DayParser уже завершено")
        self._finished = True
        if not self._inflate.eof:
            raise ArchiveFormatError("gzip обірвано: файл доби не дочитано")
        self._consume(b"", final=True)
        if self._header is None:
            raise ArchiveFormatError("порожній файл доби")
        return tuple(
            HourFlow(
                open_time_ms=self._day_ms + hour * H1_MS,
                n_trades=self._n[hour],
                rpi_n_trades=self._rpi[hour],
                buy_qty=self._buy_qty[hour],
                sell_qty=self._sell_qty[hour],
                buy_notional=self._buy_notional[hour],
                sell_notional=self._sell_notional[hour],
                max_trade_notional=self._max_notional[hour],
            )
            for hour in range(HOURS_PER_DAY)
            if self._day_ms + hour * H1_MS >= self._floor_ms
        )

    def _decompress(self, chunk: bytes) -> bytes:
        out = bytearray()
        data = chunk
        try:
            while True:
                out += self._inflate.decompress(data)
                if not self._inflate.eof or not self._inflate.unused_data:
                    break
                data = self._inflate.unused_data
                self._inflate = zlib.decompressobj(wbits=31)
        except zlib.error as exc:
            raise ArchiveFormatError(f"gzip пошкоджено: {exc}") from exc
        return bytes(out)

    def _consume(self, data: bytes, *, final: bool) -> None:
        buffer = self._tail + data
        if final:
            complete, self._tail = buffer, b""
        else:
            complete, newline, rest = buffer.rpartition(b"\n")
            if not newline:
                self._tail = buffer
                return
            self._tail = rest
        try:
            text = complete.decode("ascii")
        except UnicodeDecodeError as exc:
            raise ArchiveFormatError("не-ASCII байти у файлі доби") from exc
        lines = [line.rstrip("\r") for line in text.split("\n") if line.strip()]
        if not lines:
            return
        if self._header is None:
            self._header = _Header.parse(lines[0])
            lines = lines[1:]
        try:
            with localcontext() as ctx:
                ctx.prec = _DECIMAL_PRECISION
                ctx.traps[Inexact] = True
                self._rows(lines, self._header)
        except Inexact as exc:
            raise ArchiveFormatError("неточна арифметика Decimal") from exc

    def _rows(self, lines: Sequence[str], header: _Header) -> None:
        """Гарячий цикл (мільйони рядків на добу): без викликів функцій на рядок, де це можливо.

        Година — з цілих секунд: межі години — цілі секунди, тож дріб (< 1 с) годину не змінює, і результат той
        самий, що `(parse_archive_timestamp_ms(ts) − day) // H1_MS` (тест). Рядок без лапок ділиться `split`; з
        лапками — `csv`. Однакові рядки `size`/`price` (їх у добі небагато різних) розбираються в `Decimal` один раз.
        """
        day_s, raw_symbol, width = self._day_ms // 1000, self._raw_symbol, header.width
        i_ts, i_symbol, i_side, i_size, i_price, i_rpi = (
            header.timestamp,
            header.symbol,
            header.side,
            header.size,
            header.price,
            header.rpi,
        )
        cache = self._decimals
        rows: Iterable[list[str]] = (
            csv.reader(lines) if any('"' in line for line in lines) else (line.split(",") for line in lines)
        )
        for row in rows:
            if len(row) != width:
                raise ArchiveFormatError(f"рядок з {len(row)} колонками, заголовок — {width}")
            stamp = row[i_ts]
            whole, dot, frac = stamp.partition(".")
            if not (stamp.isascii() and whole.isdigit() and (not dot or frac.isdigit())):
                raise ArchiveFormatError(f"timestamp: {stamp!r}")
            hour = (int(whole) - day_s) // 3600
            if not 0 <= hour < HOURS_PER_DAY:
                raise ArchiveFormatError(f"угода поза добою: {stamp}")
            if row[i_symbol] != raw_symbol:
                raise ArchiveFormatError(f"чужий символ у файлі: {row[i_symbol]!r}")
            raw_size, raw_price = row[i_size], row[i_price]
            size = cache.get(raw_size)
            if size is None:
                size = cache[raw_size] = _positive(raw_size, "size")
            price = cache.get(raw_price)
            if price is None:
                price = cache[raw_price] = _positive(raw_price, "price")
            notional = size * price
            side = row[i_side]
            if side == "Buy":
                self._buy_qty[hour] += size
                self._buy_notional[hour] += notional
            elif side == "Sell":
                self._sell_qty[hour] += size
                self._sell_notional[hour] += notional
            else:
                raise ArchiveFormatError(f"side: {side!r}")
            self._n[hour] += 1
            if notional > self._max_notional[hour]:
                self._max_notional[hour] = notional
            if i_rpi is not None:
                flag = row[i_rpi]
                if flag == "1":
                    self._rpi[hour] += 1
                elif flag != "0":
                    raise ArchiveFormatError(f"RPI: {flag!r}")


async def fetch_archive_day(
    source: TradeArchiveSource, *, symbol: str, day_ms: int, floor_ms: int
) -> tuple[HourFlow, ...]:
    """Завантажити й розібрати добу. Помилка мережі — `ExchangeError`, файлу немає — `ArchiveDayMissing`."""
    parser = DayParser(raw_symbol=exchange_symbol(symbol), day_ms=day_ms, floor_ms=floor_ms)
    async with source.open_trade_archive_day(symbol=symbol, day_ms=day_ms) as chunks:
        async for chunk in chunks:
            await asyncio.to_thread(parser.feed, chunk)
    return await asyncio.to_thread(parser.finish)


# --- Задача воркера ---


@dataclass(frozen=True, slots=True)
class OrderFlowJob:
    symbols: tuple[str, ...]
    start_ms: int
    end_ms: int | None
    parallel_days: int


@dataclass
class OrderFlowStats:
    """Підсумок задачі. `failed_days` — доби, яких не записано (причина: `missing`, `corrupt`, `unavailable`)."""

    hours_inserted: int = 0
    days_loaded: int = 0
    days_complete: int = 0
    failed_days: list[dict[str, Any]] = field(default_factory=list)
    gap_hours: dict[str, dict[str, int]] = field(default_factory=dict)

    @property
    def failed_symbols(self) -> tuple[str, ...]:
        return tuple(dict.fromkeys(str(item["symbol"]) for item in self.failed_days))

    def as_dict(self) -> dict[str, Any]:
        return {
            "hours_inserted": self.hours_inserted,
            "days_loaded": self.days_loaded,
            "days_complete": self.days_complete,
            "failed_days": list(self.failed_days),
            "gap_hours": {symbol: dict(reasons) for symbol, reasons in self.gap_hours.items()},
        }


class OrderFlowBackfillIncomplete(Exception):
    """Не всі доби записано; решту вже в БД, прогалини зведено. Воркер позначить задачу FAILED."""

    def __init__(self, stats: OrderFlowStats) -> None:
        super().__init__(f"backfill потоку ордерів не завершено: {len(stats.failed_days)} діб")
        self.stats = stats

    @property
    def failed_symbols(self) -> tuple[str, ...]:
        return self.stats.failed_symbols


def today_start_ms(now: int) -> int:
    """Початок поточної доби UTC: кінець діапазону задачі за замовчуванням (остання доба — вчора)."""
    return now - now % DAY_MS


def order_flow_job_params(
    symbols: Sequence[str],
    start_ms: int,
    end_ms: int | None = None,
    *,
    parallel_days: int = DEFAULT_ORDER_FLOW_PARALLEL_DAYS,
) -> dict[str, Any]:
    """Параметри `backfill_order_flow`. `end_ms=None` — до початку доби виконання (останньою береться вчорашня).

    `parallel_days` — з `ORDER_FLOW_PARALLEL_DAYS` у момент постановки (обробник воркера конфігу не читає).
    """
    return {"symbols": list(symbols), "start_ms": start_ms, "end_ms": end_ms, "parallel_days": parallel_days}


def parse_order_flow_job_params(params: Mapping[str, Any]) -> OrderFlowJob:
    """Розібрати `jobs.params`. Чужий набір ключів чи не вирівняні за добою межі — `ValueError` (`BAD_PARAMS`)."""
    if set(params) != {"symbols", "start_ms", "end_ms", "parallel_days"}:
        raise ValueError("params потоку ордерів: очікуються рівно symbols, start_ms, end_ms, parallel_days")
    raw_symbols = params["symbols"]
    if type(raw_symbols) is not list or not raw_symbols or any(type(symbol) is not str for symbol in raw_symbols):
        raise ValueError("symbols має бути непорожнім списком рядків")
    symbols = derivative_symbols(tuple(raw_symbols))
    if len(symbols) != len(raw_symbols):
        raise ValueError("symbols: дублікати")
    start_ms = _require_day("start_ms", params["start_ms"])
    end = params["end_ms"]
    end_ms = None if end is None else _require_day("end_ms", end)
    if end_ms is not None and end_ms <= start_ms:
        raise ValueError("end_ms має бути пізніше за start_ms")
    parallel = params["parallel_days"]
    if type(parallel) is not int or not 1 <= parallel <= ORDER_FLOW_PARALLEL_DAYS_MAX:
        raise ValueError(f"parallel_days має бути int 1…{ORDER_FLOW_PARALLEL_DAYS_MAX}")
    return OrderFlowJob(symbols=symbols, start_ms=start_ms, end_ms=end_ms, parallel_days=parallel)


async def enqueue_order_flow_job(
    session: AsyncSession,
    *,
    symbols: Sequence[str],
    start_ms: int,
    end_ms: int | None = None,
    parallel_days: int = DEFAULT_ORDER_FLOW_PARALLEL_DAYS,
) -> uuid.UUID:
    """Поставити `backfill_order_flow`, якщо активної такої ще немає. Повертає id наявної або нової. Мережі немає.

    Активна задача з іншими параметрами не переписується (як у свічок і деривативів).
    """
    params = order_flow_job_params(derivative_symbols(symbols), start_ms, end_ms, parallel_days=parallel_days)
    parse_order_flow_job_params(params)
    existing = await _active_job_id(session)
    if existing is not None:
        return existing
    job = Job(
        kind=JOB_KIND_ORDER_FLOW,
        priority=ORDER_FLOW_JOB_PRIORITY,
        params=params,
        dedup_key=ORDER_FLOW_DEDUP_KEY,
        progress_message=None,
        result=None,
        error=None,
    )
    try:
        async with session.begin_nested():
            session.add(job)
            await session.flush()
    except IntegrityError:
        found = await _active_job_id(session)
        if found is None:
            raise
        return found
    return uuid.UUID(int=job.id.int)


async def _sleep_ms(ms: int) -> None:
    await asyncio.sleep(ms / 1000)


async def run_order_flow_job(
    sessions: SessionFactory,
    source: TradeArchiveSource,
    params: Mapping[str, Any],
    *,
    on_progress: Progress | None = None,
    sleep: Sleep = _sleep_ms,
) -> OrderFlowStats:
    """Виконати `backfill_order_flow`. Статус рядка `jobs` не змінює — це робить воркер.

    Доби з неповним набором годин качаються по зростанню (символ за символом), повні пропускаються. Одночасно —
    до `parallel_days` (параметр задачі) діб: CDN віддає ~3 МБ/с на з'єднання, кілька з'єднань складаються.
    Кожна доба — окремий GET через лімітер і окрема транзакція. Збій доби не зупиняє інші доби й символи;
    прогалини зводяться для кожного символу; наприкінці — `OrderFlowBackfillIncomplete`, якщо хоч одну добу не
    записано. Помилка БД чи коду зупиняє задачу одразу (перша помилка летить як є).
    """
    job = parse_order_flow_job_params(params)
    parallel_days = job.parallel_days
    end = today_start_ms(now_ms()) if job.end_ms is None else job.end_ms
    plans: list[tuple[str, int, list[int]]] = []
    stats = OrderFlowStats()
    async with _transaction(sessions) as session:
        for symbol in job.symbols:
            floor = await _series_floor(session, symbol=symbol, floor_ms=job.start_ms)
            todo, complete = await _days_to_load(session, symbol=symbol, floor_ms=floor, end_ms=end)
            stats.days_complete += complete
            plans.append((symbol, floor, todo))
    queue = [(symbol, floor, day) for symbol, floor, days in plans for day in days]
    total = len(queue)
    _LOG.info(
        "order_flow_backfill_started",
        symbols=list(job.symbols),
        start_ms=job.start_ms,
        end_ms=end,
        days_to_load=total,
        days_complete=stats.days_complete,
        parallel_days=parallel_days,
    )
    pending = iter(queue)
    done = 0

    async def lane() -> None:
        nonlocal done
        for symbol, floor, day in pending:
            await _load_day(sessions, source, stats, symbol=symbol, day_ms=day, floor_ms=floor, sleep=sleep)
            done += 1
            if on_progress is not None:
                await on_progress(done, total)

    try:
        async with asyncio.TaskGroup() as group:
            for _ in range(min(parallel_days, total)):
                group.create_task(lane())
    except BaseExceptionGroup as failure:
        raise failure.exceptions[0] from None
    for symbol, floor, _days in plans:
        stats.gap_hours[symbol] = await _record_gaps(
            sessions, symbol=symbol, configured_ms=job.start_ms, floor_ms=floor, end_ms=end
        )
    stats.failed_days.sort(key=lambda item: (str(item["symbol"]), int(item["day_ms"])))
    _LOG.info("order_flow_backfill_finished", **stats.as_dict())
    if stats.failed_days:
        raise OrderFlowBackfillIncomplete(stats)
    return stats


async def _days_to_load(session: AsyncSession, *, symbol: str, floor_ms: int, end_ms: int) -> tuple[list[int], int]:
    """Доби `[floor, end)` з неповним набором годин і кількість повних."""
    if floor_ms >= end_ms:
        return [], 0
    day_of = OrderFlowHourly.open_time_ms - OrderFlowHourly.open_time_ms % DAY_MS
    rows = await session.execute(
        select(day_of.label("day"), func.count())
        .where(
            OrderFlowHourly.exchange == EXCHANGE,
            OrderFlowHourly.symbol == symbol,
            OrderFlowHourly.open_time_ms >= floor_ms,
            OrderFlowHourly.open_time_ms < end_ms,
        )
        .group_by(day_of)
    )
    stored = {int(day): int(count) for day, count in rows.all()}
    todo: list[int] = []
    complete = 0
    for day in range(floor_ms - floor_ms % DAY_MS, end_ms, DAY_MS):
        expected = (day + DAY_MS - max(day, floor_ms)) // H1_MS
        if stored.get(day, 0) >= expected:
            complete += 1
        else:
            todo.append(day)
    return todo, complete


async def _load_day(
    sessions: SessionFactory,
    source: TradeArchiveSource,
    stats: OrderFlowStats,
    *,
    symbol: str,
    day_ms: int,
    floor_ms: int,
    sleep: Sleep,
) -> None:
    for attempt in range(1, ARCHIVE_DAY_ATTEMPTS + 1):
        try:
            hours = await fetch_archive_day(source, symbol=symbol, day_ms=day_ms, floor_ms=floor_ms)
        except ArchiveDayMissing:
            _LOG.warning("order_flow_day_missing", symbol=symbol, day_ms=day_ms)
            stats.failed_days.append({"symbol": symbol, "day_ms": day_ms, "reason": "missing"})
            return
        except ArchiveFormatError as exc:
            _LOG.error("order_flow_day_corrupt", symbol=symbol, day_ms=day_ms, error=str(exc))
            stats.failed_days.append({"symbol": symbol, "day_ms": day_ms, "reason": "corrupt"})
            return
        except ExchangeError as exc:
            if attempt == ARCHIVE_DAY_ATTEMPTS:
                _LOG.error(
                    "order_flow_day_unavailable",
                    symbol=symbol,
                    day_ms=day_ms,
                    attempts=attempt,
                    error_type=type(exc).__name__,
                    error=str(exc),
                )
                stats.failed_days.append({"symbol": symbol, "day_ms": day_ms, "reason": "unavailable"})
                return
            delay = ARCHIVE_RETRY_BASE_MS * 2 ** (attempt - 1)
            _LOG.warning(
                "order_flow_day_retry",
                symbol=symbol,
                day_ms=day_ms,
                attempt=attempt,
                retry_in_ms=delay,
                error_type=type(exc).__name__,
            )
            await sleep(delay)
            continue
        inserted = await _store_day(sessions, symbol=symbol, hours=hours)
        stats.hours_inserted += inserted
        stats.days_loaded += 1
        _LOG.info(
            "order_flow_day_loaded",
            symbol=symbol,
            day_ms=day_ms,
            hours=len(hours),
            inserted=inserted,
            trades=sum(hour.n_trades for hour in hours),
        )
        return


async def _store_day(sessions: SessionFactory, *, symbol: str, hours: Sequence[HourFlow]) -> int:
    if not hours:
        return 0
    rows = [
        {
            "exchange": EXCHANGE,
            "symbol": symbol,
            "open_time_ms": hour.open_time_ms,
            "n_trades": hour.n_trades,
            "rpi_n_trades": hour.rpi_n_trades,
            "buy_qty": hour.buy_qty,
            "sell_qty": hour.sell_qty,
            "buy_notional": hour.buy_notional,
            "sell_notional": hour.sell_notional,
            "max_trade_notional": hour.max_trade_notional,
            "source": ARCHIVE_SOURCE,
        }
        for hour in hours
    ]
    async with _transaction(sessions) as session:
        result = await session.execute(
            pg_insert(OrderFlowHourly).values(rows).on_conflict_do_nothing().returning(OrderFlowHourly.open_time_ms)
        )
        return len(result.all())


async def _record_gaps(
    sessions: SessionFactory, *, symbol: str, configured_ms: int, floor_ms: int, end_ms: int
) -> dict[str, int]:
    reasons: dict[str, int] = {}
    for attempt in range(1, GAP_SYNC_ATTEMPTS + 1):
        try:
            async with _transaction(sessions) as session:
                reasons = await _sync_gaps(
                    session, symbol=symbol, configured_ms=configured_ms, floor_ms=floor_ms, end_ms=end_ms
                )
        except IntegrityError as exc:
            if not is_open_gap_conflict(exc):
                raise
            _LOG.warning(
                "data_gap_sync_conflict",
                source=ORDER_FLOW_GAP_SOURCE,
                symbol=symbol,
                attempt=attempt,
                attempts=GAP_SYNC_ATTEMPTS,
            )
            continue
        return reasons
    return reasons


async def _sync_gaps(
    session: AsyncSession, *, symbol: str, configured_ms: int, floor_ms: int, end_ms: int
) -> dict[str, int]:
    """Звести прогалини `order_flow` символу на `[floor, end)` і повернути кількість годин за причиною."""
    reasons = {"missing_row": 0, "candle_missing": 0, "volume_mismatch": 0, "rpi_trades": 0}
    if end_ms <= configured_ms:
        return reasons
    flow = OrderFlowHourly
    rows = await session.execute(
        select(flow.open_time_ms, flow.buy_qty, flow.sell_qty, flow.rpi_n_trades, Candle.volume)
        .outerjoin(
            Candle,
            and_(
                Candle.exchange == flow.exchange,
                Candle.symbol == flow.symbol,
                Candle.timeframe == ORDER_FLOW_TIMEFRAME,
                Candle.open_time_ms == flow.open_time_ms,
            ),
        )
        .where(
            flow.exchange == EXCHANGE,
            flow.symbol == symbol,
            flow.open_time_ms >= floor_ms,
            flow.open_time_ms < end_ms,
        )
        .order_by(flow.open_time_ms)
    )
    valid: list[int] = []
    samples: list[dict[str, Any]] = []
    found = 0
    for open_ms, buy_qty, sell_qty, rpi_trades, volume in rows.all():
        found += 1
        archived = Decimal(buy_qty) + Decimal(sell_qty)
        if volume is None:
            reason = "candle_missing"
        elif archived != Decimal(volume):
            reason = "volume_mismatch"
        elif rpi_trades:
            reason = "rpi_trades"
        else:
            valid.append(int(open_ms))
            continue
        reasons[reason] += 1
        if len(samples) < GAP_SAMPLE_LIMIT:
            samples.append(
                {
                    "open_time_ms": int(open_ms),
                    "reason": reason,
                    "archive_qty": str(archived),
                    "candle_volume": None if volume is None else str(volume),
                }
            )
    if floor_ms < end_ms:
        reasons["missing_row"] = (end_ms - floor_ms) // H1_MS - found
    gaps = () if floor_ms >= end_ms else find_gaps(valid, start_ms=floor_ms, end_ms=end_ms, step_ms=H1_MS)
    await sync_open_gaps(
        session,
        source=ORDER_FLOW_GAP_SOURCE,
        exchange=EXCHANGE,
        symbol=symbol,
        timeframe=ORDER_FLOW_TIMEFRAME,
        scan_start_ms=configured_ms,
        scan_end_ms=end_ms,
        gaps=gaps,
    )
    if any(reasons.values()):
        _LOG.warning("order_flow_gap_reasons", symbol=symbol, **reasons, samples=samples)
    else:
        _LOG.info("order_flow_hours_verified", symbol=symbol, hours=len(valid))
    return reasons


async def _active_job_id(session: AsyncSession) -> uuid.UUID | None:
    found = await session.scalar(
        select(Job.id).where(Job.dedup_key == ORDER_FLOW_DEDUP_KEY, Job.status.in_(_ACTIVE_JOB_STATUSES))
    )
    if found is None:
        return None
    if isinstance(found, uuid.UUID):
        return uuid.UUID(int=found.int)
    return uuid.UUID(str(found))


def _require_day(name: str, value: object) -> int:
    if type(value) is not int or isinstance(value, bool) or value < 0:
        raise ValueError(f"{name} має бути int мс ≥ 0")
    if value % DAY_MS != 0:
        raise ValueError(f"{name} має бути початком доби UTC (кратний 86400000)")
    return value


@asynccontextmanager
async def _transaction(sessions: SessionFactory) -> AsyncIterator[AsyncSession]:
    async with sessions() as session, session.begin():
        yield session

"""Публічний WebSocket свічок Bybit v5: тема `kline.{interval}.{SYMBOL}` (ТЗ §5.5; T5.2).

WS — основний канал закриття свічки, REST — резервний (ТЗ §5.5, `docs/architecture/b2-bot.md` §5 «Звідки свічка»).
Модуль дає **одне з'єднання** на виклик `open()`: реконект із backoff і jitter, REST-резерв і зведення двох каналів
веде споживач (`app/trading/candle_feed.py`), як супервізор приватного потоку (`app/reconcile/stream.py`).

Протокол звірено з документацією v5 і кадрами mainnet і Testnet (T5.2 1/5, `experiments/kline_ws_parity.py`,
`docs/bybit-assumptions.md` розділ 17):
- хост — `wss://stream.bybit.com/v5/public/linear` (Demo і Live читають один ринок mainnet, як REST — `PUBLIC_HOSTS`)
  і `wss://stream-testnet.bybit.com/v5/public/linear` (Testnet); ключів немає;
- підписка — `{"req_id": тема, "op": "subscribe", "args": [тема]}`, відповідь — `op`, `success`, `ret_msg`, `req_id`;
- кадр теми — `topic`, `type`, `ts`, `data` (масив). Рядок — `start` / `end` (мс; `end` = наступний `start` − 1),
  `interval` (той самий код, що REST), `open` / `high` / `low` / `close` / `volume` / `turnover` (рядки), `confirm`
  (bool), `timestamp` (мс біржі);
- `confirm = true` приходить рівно один раз, після нього свічка не оновлюється, і OHLCV дорівнює REST-свічці (105
  свічок M1/H1, розбіжностей 0). `open` будь-якого оновлення свічки дорівнює `open` REST;
- ping — `{"op": "ping"}`; відповідь публічного linear — `op = ping`, `ret_msg = pong`. Без ping біржа закриває
  з'єднання приблизно за 60 с.

**Fail-closed.** Зламаний кадр **своєї** теми (JSON, поле, інтервал, межі свічки, OHLC) — `PublicStreamLost`
(«unreadable»): мовчки викинутий `confirm` зробив би з закритої свічки «тишу», а нова сесія плюс REST-резерв
відновлять стан. Чужі теми й службові кадри пропускаються. Відмова підписки, немає відповіді за `REPLY_TIMEOUT_MS`,
«тиша» довша за `stale_ms` (`Settings.ws_stale_s`, та сама ознака, що в приватного потоку), невдалий ping і обрив —
теж `PublicStreamLost`. Ping — кожні `ping_interval_ms(stale_ms)`.

Сирі винятки aiohttp за модуль не виходять.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
from collections.abc import AsyncGenerator, Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from typing import Final, Protocol, cast

import aiohttp

from app.core.clock import monotonic_ms, now_ms
from app.core.logging import get_logger
from app.exchange.bybit import _INTERVAL, ExchangeMode, _build, _decimal, exchange_symbol
from app.exchange.bybit_private_ws import (
    DEFAULT_WS_STALE_MS,
    REPLY_TIMEOUT_MS,
    WATCH_TICK_MS,
    WS_STALE_MAX_MS,
    WS_STALE_MIN_MS,
    ping_interval_ms,
)
from app.exchange.errors import AdapterConfigError, ExchangeUnavailable, MalformedResponse, PublicStreamLost
from app.exchange.liquidations import MAINNET_LINEAR_WS, TESTNET_LINEAR_WS
from app.exchange.types import KlineStreamConnected, KlineStreamEvent, KlineUpdate, Timeframe

__all__ = [
    "KLINE_TOPIC_PREFIX",
    "PUBLIC_WS_URLS",
    "AiohttpPublicConnector",
    "BybitKlineStream",
    "PublicConnector",
    "PublicSocket",
    "kline_topic",
    "parse_kline_frame",
    "public_stream_url",
]

_LOG = get_logger(__name__)

PUBLIC_WS_URLS: Final[Mapping[ExchangeMode, str]] = {
    ExchangeMode.TESTNET: TESTNET_LINEAR_WS,
    ExchangeMode.DEMO: MAINNET_LINEAR_WS,
    ExchangeMode.LIVE: MAINNET_LINEAR_WS,
}
KLINE_TOPIC_PREFIX: Final = "kline."
CONNECT_TIMEOUT_S: Final = 10.0
HANDSHAKE_TIMEOUT_S: Final = 15.0
_MAX_MESSAGE_CHARS: Final = 1_000_000
# Bybit шле одну-дві свічки в кадрі; більше — не наш формат.
_MAX_ROWS: Final = 100
_DETAIL_CHARS: Final = 200
_MS_DIGITS: Final = 16
_PING: Final = '{"req_id":"ping","op":"ping"}'

SleepMs = Callable[[int], Awaitable[None]]


def public_stream_url(mode: ExchangeMode) -> str:
    """Хост публічного WS за режимом: Demo і Live — mainnet, Testnet — testnet (як `PUBLIC_HOSTS` для REST)."""
    if type(mode) is not ExchangeMode:
        raise AdapterConfigError("mode має бути ExchangeMode: demo, testnet або live")
    return PUBLIC_WS_URLS[mode]


def kline_topic(symbol: str, timeframe: Timeframe) -> str:
    """Канонічний символ і таймфрейм → тема `kline.60.BTCUSDT`."""
    if type(timeframe) is not Timeframe:
        raise ValueError("timeframe має бути Timeframe")
    return f"{KLINE_TOPIC_PREFIX}{_INTERVAL[timeframe]}.{exchange_symbol(symbol)}"


class PublicSocket(Protocol):
    """Одне WS-з'єднання. `receive_text` чекає кадр; обрив — `ExchangeUnavailable`, не порожній рядок."""

    async def send_text(self, text: str) -> None: ...

    async def receive_text(self) -> str: ...

    async def close(self) -> None: ...


class PublicConnector(Protocol):
    """Відкрити з'єднання. Тести підставляють скрипт; прод — `AiohttpPublicConnector`."""

    async def connect(self, url: str) -> PublicSocket: ...

    async def aclose(self) -> None: ...


async def _sleep_ms(ms: int) -> None:
    await asyncio.sleep(ms / 1000)


@dataclass
class _State:
    """Стан одного з'єднання. `deadline_mono` — кінець очікування відповіді на підписку (`None` — підтверджено)."""

    last_rx_mono: int
    deadline_mono: int | None
    lost_reason: str | None = None
    buffered: list[KlineUpdate] = field(default_factory=list)


class BybitKlineStream:
    """Публічний потік свічок одного режиму. `open()` — нове з'єднання на одну тему; `aclose()` — закрити транспорт."""

    def __init__(
        self,
        mode: ExchangeMode,
        *,
        connector: PublicConnector | None = None,
        stale_ms: int = DEFAULT_WS_STALE_MS,
        sleep: SleepMs | None = None,
    ) -> None:
        self._url = public_stream_url(mode)
        if type(stale_ms) is not int:
            raise TypeError("stale_ms має бути int мс")
        if not WS_STALE_MIN_MS <= stale_ms <= WS_STALE_MAX_MS:
            raise ValueError(f"stale_ms має бути в [{WS_STALE_MIN_MS}, {WS_STALE_MAX_MS}] мс")
        self._mode = mode
        self._connector: PublicConnector = connector if connector is not None else AiohttpPublicConnector()
        self._stale_ms = stale_ms
        self._ping_ms = ping_interval_ms(stale_ms)
        self._sleep = sleep if sleep is not None else _sleep_ms

    def __repr__(self) -> str:
        return f"BybitKlineStream(mode={self._mode.value}, stale_ms={self._stale_ms})"

    @property
    def mode(self) -> ExchangeMode:
        return self._mode

    @property
    def stale_ms(self) -> int:
        return self._stale_ms

    async def aclose(self) -> None:
        await self._connector.aclose()

    async def open(self, *, symbol: str, timeframe: Timeframe) -> AsyncGenerator[KlineStreamEvent, None]:
        """Підключитися й підписатися на свічки символу; далі — оновлення до обриву (`PublicStreamLost`) чи `aclose()`.

        Перша подія — `KlineStreamConnected` (підписку підтверджено); оновлення, що прийшли до підтвердження,
        віддаються одразу після неї.
        """
        topic = kline_topic(symbol, timeframe)
        try:
            socket = await self._connector.connect(self._url)
        except ExchangeUnavailable as exc:
            raise PublicStreamLost("kline stream connect failed") from exc
        started = monotonic_ms()
        state = _State(last_rx_mono=started, deadline_mono=started + REPLY_TIMEOUT_MS)
        watchdog = asyncio.create_task(self._guarded_watch(socket, state), name="bybit-kline-ws-watch")
        try:
            await self._subscribe(socket, state, topic=topic, symbol=symbol, timeframe=timeframe)
            yield KlineStreamConnected(connected_at_ms=now_ms())
            while state.buffered:
                yield state.buffered.pop(0)
            while True:
                raw = await self._receive(socket, state)
                for update in _updates(raw, topic=topic, symbol=symbol, timeframe=timeframe):
                    yield update
        except PublicStreamLost:
            raise
        except ExchangeUnavailable as exc:
            raise PublicStreamLost(f"kline stream {state.lost_reason or 'closed'}") from exc
        finally:
            watchdog.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await watchdog
            await _close_quietly(socket)

    async def _subscribe(
        self, socket: PublicSocket, state: _State, *, topic: str, symbol: str, timeframe: Timeframe
    ) -> None:
        request = {"req_id": topic, "op": "subscribe", "args": [topic]}
        await socket.send_text(json.dumps(request, separators=(",", ":")))
        while True:
            raw = await self._receive(socket, state)
            body = _control(raw)
            if body is None:
                state.buffered.extend(_updates(raw, topic=topic, symbol=symbol, timeframe=timeframe))
                continue
            if body.get("op") != "subscribe" or body.get("req_id") != topic:
                continue
            if body.get("success") is True:
                state.deadline_mono = None
                return
            detail = body.get("ret_msg")
            _LOG.error(
                "kline_stream_subscribe_rejected",
                topic=topic,
                detail=detail[:_DETAIL_CHARS] if type(detail) is str else "",
            )
            raise PublicStreamLost("kline stream subscribe rejected")

    @staticmethod
    async def _receive(socket: PublicSocket, state: _State) -> str:
        raw = await socket.receive_text()
        state.last_rx_mono = monotonic_ms()
        return raw

    async def _guarded_watch(self, socket: PublicSocket, state: _State) -> None:
        """Сторож, чия смерть не лишає потік без нагляду: непередбачений збій — CRITICAL і закриття сокета (читач
        отримає `PublicStreamLost`), бо без ping і детектора «тиші» напіввідкрите TCP висіло б вічно."""
        try:
            await self._watch(socket, state)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 — потік без сторожа неприпустимий: закрити, реконект зробить споживач
            _LOG.critical("kline_stream_watchdog_failed", error_type=type(exc).__name__)
            await self._lose(socket, state, reason="watchdog failed")

    async def _watch(self, socket: PublicSocket, state: _State) -> None:
        """Ping за розкладом; «тиша» довше `stale_ms` чи немає відповіді на підписку — закрити сокет із причиною."""
        last_ping = monotonic_ms()
        while True:
            await self._sleep(WATCH_TICK_MS)
            current = monotonic_ms()
            if state.deadline_mono is not None and current >= state.deadline_mono:
                await self._lose(socket, state, reason="subscribe timeout")
                return
            if state.deadline_mono is None and current - state.last_rx_mono > self._stale_ms:
                _LOG.warning("kline_stream_stale", silent_ms=current - state.last_rx_mono, stale_ms=self._stale_ms)
                await self._lose(socket, state, reason="stale")
                return
            if current - last_ping >= self._ping_ms:
                last_ping = current
                try:
                    await socket.send_text(_PING)
                except ExchangeUnavailable:
                    await self._lose(socket, state, reason="ping failed")
                    return

    @staticmethod
    async def _lose(socket: PublicSocket, state: _State, *, reason: str) -> None:
        state.lost_reason = reason
        await _close_quietly(socket)


async def _close_quietly(socket: PublicSocket) -> None:
    try:
        await socket.close()
    except Exception as exc:  # noqa: BLE001 — з'єднання вже не потрібне; помилку закриття лише логуємо
        _LOG.warning("kline_stream_close_failed", error_type=type(exc).__name__)


def _load(raw: str) -> dict[str, object]:
    if type(raw) is not str or len(raw) > _MAX_MESSAGE_CHARS:
        raise MalformedResponse("bybit ws: кадр не рядок або завеликий")
    try:
        parsed: object = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise MalformedResponse("bybit ws: кадр не JSON") from exc
    if type(parsed) is not dict:
        raise MalformedResponse("bybit ws: кадр не об'єкт")
    return cast("dict[str, object]", parsed)


def _control(raw: str) -> dict[str, object] | None:
    """Службовий кадр (`op`: subscribe, ping/pong) або `None` — кадр теми. Зламаний кадр — `None` (розбір теми
    впаде)."""
    try:
        body = _load(raw)
    except MalformedResponse:
        return None
    return body if type(body.get("op")) is str else None


def _updates(raw: str, *, topic: str, symbol: str, timeframe: Timeframe) -> list[KlineUpdate]:
    try:
        return parse_kline_frame(raw, topic=topic, symbol=symbol, timeframe=timeframe)
    except MalformedResponse as exc:
        _LOG.error("kline_stream_frame_unreadable", topic=topic, error=str(exc)[:_DETAIL_CHARS])
        raise PublicStreamLost("kline stream frame unreadable") from exc


def parse_kline_frame(raw: str, *, topic: str, symbol: str, timeframe: Timeframe) -> list[KlineUpdate]:
    """Оновлення кадру своєї теми. Службові кадри (`op`) і чужі теми — порожньо; зламаний кадр теми —
    `MalformedResponse`."""
    body = _load(raw)
    if type(body.get("op")) is str or body.get("topic") != topic:
        return []
    data = body.get("data")
    if type(data) is not list or not data or len(data) > _MAX_ROWS or any(type(row) is not dict for row in data):
        raise MalformedResponse(f"bybit ws: data теми {topic} не є непорожнім масивом об'єктів")
    rows = cast("list[dict[str, object]]", data)
    return [_update(row, symbol=symbol, timeframe=timeframe) for row in rows]


def _update(row: dict[str, object], *, symbol: str, timeframe: Timeframe) -> KlineUpdate:
    if row.get("interval") != _INTERVAL[timeframe]:
        raise MalformedResponse("bybit ws: interval свічки не збігається з темою")
    start = _ws_ms(row.get("start"), what="start")
    end = _ws_ms(row.get("end"), what="end")
    if end != start + timeframe.duration_ms - 1:
        raise MalformedResponse("bybit ws: end свічки ≠ start + таймфрейм − 1")
    confirm = row.get("confirm")
    if type(confirm) is not bool:
        raise MalformedResponse("bybit ws: confirm не є bool")
    exchange_ts = _ws_ms(row.get("timestamp"), what="timestamp")
    return _build(
        lambda: KlineUpdate(
            symbol=symbol,
            timeframe=timeframe,
            open_time_ms=start,
            open=_decimal(row.get("open"), what="open"),
            high=_decimal(row.get("high"), what="high"),
            low=_decimal(row.get("low"), what="low"),
            close=_decimal(row.get("close"), what="close"),
            volume=_decimal(row.get("volume"), what="volume"),
            confirm=confirm,
            exchange_ts_ms=exchange_ts,
        )
    )


def _ws_ms(raw: object, *, what: str) -> int:
    """Мс у кадрі WS — JSON-число (як у документації v5) або рядок цифр."""
    if type(raw) is int and raw >= 0 and len(str(raw)) <= _MS_DIGITS:
        return raw
    if type(raw) is str and raw.isdigit() and len(raw) <= _MS_DIGITS:
        return int(raw)
    raise MalformedResponse(f"bybit ws: {what} не є мс")


class AiohttpPublicConnector:
    """Прод-транспорт публічного WS свічок. Сесія живе між реконектами; `aclose` закриває її.

    Відкриття з'єднання обмежене `handshake_timeout_s` (DNS, TCP, TLS, upgrade): `ClientTimeout` нижче не покриває
    відповідь на upgrade, а `total`/`sock_read` вимкнені, бо обмежили б і читання потоку («тишу» стереже `_watch`).
    """

    def __init__(self, *, handshake_timeout_s: float = HANDSHAKE_TIMEOUT_S) -> None:
        if type(handshake_timeout_s) is not float or not 0 < handshake_timeout_s <= 300:
            raise ValueError("handshake_timeout_s має бути float у (0, 300] с")
        self._session: aiohttp.ClientSession | None = None
        self._handshake_timeout_s = handshake_timeout_s

    async def connect(self, url: str) -> PublicSocket:
        if url not in PUBLIC_WS_URLS.values():
            raise AdapterConfigError("url публічного потоку не з PUBLIC_WS_URLS")
        session = self._session
        if session is None or session.closed:
            session = aiohttp.ClientSession(
                timeout=aiohttp.ClientTimeout(total=None, connect=CONNECT_TIMEOUT_S, sock_connect=CONNECT_TIMEOUT_S)
            )
            self._session = session
        try:
            async with asyncio.timeout(self._handshake_timeout_s):
                # autoping відповідає на протокольний PING. JSON-ping шле сторож: Bybit тримає канал по ньому.
                ws = await session.ws_connect(url, autoping=True, heartbeat=None, receive_timeout=None)
        except (aiohttp.ClientError, TimeoutError) as exc:
            raise ExchangeUnavailable("kline stream connect failed") from exc
        return _AiohttpSocket(ws)

    async def aclose(self) -> None:
        session = self._session
        self._session = None
        if session is not None and not session.closed:
            await session.close()


class _AiohttpSocket:
    def __init__(self, ws: aiohttp.ClientWebSocketResponse) -> None:
        self._ws = ws

    async def send_text(self, text: str) -> None:
        try:
            await self._ws.send_str(text)
        except (aiohttp.ClientError, ConnectionError, RuntimeError) as exc:
            raise ExchangeUnavailable("kline stream send failed") from exc

    async def receive_text(self) -> str:
        # Без timeout: TimeoutError у receive() ставить abnormal closure і ламає сокет (aiohttp 3.14).
        try:
            msg = await self._ws.receive()
        except (aiohttp.ClientError, ConnectionError, RuntimeError) as exc:
            raise ExchangeUnavailable("kline stream closed") from exc
        if msg.type is aiohttp.WSMsgType.TEXT and type(msg.data) is str:
            return msg.data
        raise ExchangeUnavailable("kline stream closed")

    async def close(self) -> None:
        if not self._ws.closed:
            await self._ws.close()

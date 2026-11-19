"""Приватний WebSocket Bybit v5: order, execution, position, wallet (ТЗ §11.2; T3.5).

Протокол звірено з документацією v5 (context7, 2026-11-18) і кадрами Bybit Testnet того ж дня (лише набори ключів):
- хости (`PRIVATE_WS_URLS`): testnet — `stream-testnet`, demo — `stream-demo` (лише приватні потоки), live — `stream`;
- auth: `{"op": "auth", "args": [api_key, expires, signature]}`, `expires` — мс у майбутньому, `signature` — hex
  HMAC-SHA256 від `GET/realtime{expires}` секретом ключа; відповідь — `op`, `success`, `ret_msg`, `conn_id`, `req_id`;
- підписка — категоризовані теми `order.linear`, `execution.linear`, `position.linear` і `wallet` одним запитом;
  відповідь — ті самі поля, що в auth;
- кадр теми — `id`, `topic`, `creationTime` (ціле, мс), `data` (масив); рядки order/execution/position мають
  `category = "linear"`, рядок wallet — без `category`;
- рядки мають ті самі поля, що REST (`order/realtime`, `execution/list`, `wallet-balance`), крім позиції: середня
  ціна — `entryPrice` (у REST — `avgPrice`; запасний варіант лишено), `updatedTime` на Testnet є (без нього — час
  кадру). Режиму маржі в рядку позиції немає: його дає адаптер (`/v5/account/info` перед підпискою);
- ping — `{"op": "ping"}`, відповідь `{"op": "pong", "req_id", "args", "conn_id"}` без `success` (Testnet і Demo
  2026-11-19, T3.7); Bybit рекомендує ping кожні 20 с. Формат кадрів `stream-demo` той самий, що на Testnet.
- кадр wallet розбирається як REST `wallet-balance` (без USDT — нульовий баланс). Кадр несе **лише змінені монети**
  (Demo 2026-11-19: REST — BTC, ETH, USDC, USDT; кадр — лише USDT, T3.7), тож значення `BalanceUpdate` — лише сигнал
  «перечитати баланс» і як баланс не використовується.

**Потік ненадійний за контрактом** (`ExchangeAdapter.subscribe_private_stream`): події дублюються, губляться й
приходять не по порядку; споживач дедуплікує й звіряє стан через REST. Тому модуль нічого не «лагодить»:
- зламаний кадр нашої теми (JSON, поле, категорія не `linear`) — `PrivateStreamLost` («unreadable»): подію не можна
  мовчки викинути, звірка після реконекту дозавантажить стан (fail-closed);
- рядок позиції в hedge mode — `AdapterConfigError` (як у REST);
- «тиша» — жодного кадру довше `stale_ms` (`Settings.ws_stale_s`, ТЗ §11.2 п. 1), ping — кожні
  `ping_interval_ms(stale_ms)`; без відповіді на auth/підписку за `REPLY_TIMEOUT_MS` — `PrivateStreamLost`.

`StreamConnected.connected_at_ms` — момент підтвердження підписок: звірка, що стартує не раніше нього, бачить усе,
що потік пропустив. Події, що прийшли до підтвердження, віддаються одразу після `StreamConnected`.

Ключі: секрет розкривається лише для підпису, api key — лише в кадрі auth; ні в логи, ні в повідомлення винятків, ні
в `repr` вони не потрапляють (відповідь біржі в лозі — з вирізаним ключем). Сирі винятки aiohttp за модуль не
виходять. Реконект — новий виклик `open()` (backoff — у супервізорі, `app/reconcile/stream.py`).
"""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import hmac
import json
from collections.abc import AsyncGenerator, Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from typing import Final, Protocol, cast

import aiohttp

from app.core.clock import monotonic_ms, now_ms
from app.core.config import DEFAULT_WS_STALE_S, WS_STALE_MAX_S, WS_STALE_MIN_S
from app.core.logging import get_logger
from app.exchange.bybit import (
    _POSITION_SIDES,
    LINEAR_CATEGORY,
    ExchangeMode,
    _build,
    _decimal,
    _ms,
    _optional_price,
    _optional_text,
    _parse_balance,
    _parse_fill,
    _parse_order,
    _require_one_way,
    _symbol_from_exchange,
    _text,
)
from app.exchange.bybit_private import BybitCredentials
from app.exchange.errors import AdapterConfigError, ExchangeUnavailable, MalformedResponse, PrivateStreamLost
from app.exchange.types import (
    BalanceUpdate,
    FillUpdate,
    MarginMode,
    OrderUpdate,
    Position,
    PositionUpdate,
    PrivateStreamEvent,
    StreamConnected,
)

__all__ = [
    "AUTH_EXPIRES_MS",
    "DEFAULT_WS_STALE_MS",
    "PING_INTERVAL_MS",
    "PRIVATE_TOPICS",
    "PRIVATE_WS_URLS",
    "REPLY_TIMEOUT_MS",
    "WATCH_TICK_MS",
    "WS_STALE_MAX_MS",
    "WS_STALE_MIN_MS",
    "AiohttpPrivateConnector",
    "BybitPrivateStream",
    "PrivateConnector",
    "PrivateSocket",
    "auth_signature",
    "ping_interval_ms",
    "private_stream_url",
]

_LOG = get_logger(__name__)

PRIVATE_WS_URLS: Final[Mapping[ExchangeMode, str]] = {
    ExchangeMode.TESTNET: "wss://stream-testnet.bybit.com/v5/private",
    ExchangeMode.DEMO: "wss://stream-demo.bybit.com/v5/private",
    ExchangeMode.LIVE: "wss://stream.bybit.com/v5/private",
}
PRIVATE_TOPICS: Final = ("order.linear", "execution.linear", "position.linear", "wallet")
# Підпис дійсний до `now + AUTH_EXPIRES_MS` (Bybit вимагає `expires` у майбутньому).
AUTH_EXPIRES_MS: Final = 10_000
REPLY_TIMEOUT_MS: Final = 10_000
PING_INTERVAL_MS: Final = 20_000
WATCH_TICK_MS: Final = 1_000
# `ws_stale_s` (ТЗ §11.2): значення й межі — `app.core.config` (одне джерело чисел), тут — у мс.
DEFAULT_WS_STALE_MS: Final = DEFAULT_WS_STALE_S * 1000
WS_STALE_MIN_MS: Final = WS_STALE_MIN_S * 1000
WS_STALE_MAX_MS: Final = WS_STALE_MAX_S * 1000
CONNECT_TIMEOUT_S: Final = 10.0
HANDSHAKE_TIMEOUT_S: Final = 15.0
_MAX_MESSAGE_CHARS: Final = 2_000_000
_MAX_ROWS: Final = 5_000
_DETAIL_CHARS: Final = 200

_ORDER_TOPIC, _EXECUTION_TOPIC, _POSITION_TOPIC, _WALLET_TOPIC = PRIVATE_TOPICS

SleepMs = Callable[[int], Awaitable[None]]


def private_stream_url(mode: ExchangeMode) -> str:
    """Хост приватного WS за режимом — точним збігом, як `PRIVATE_HOSTS` для REST."""
    if type(mode) is not ExchangeMode:
        raise AdapterConfigError("mode має бути ExchangeMode: demo, testnet або live")
    return PRIVATE_WS_URLS[mode]


def auth_signature(secret: str, expires_ms: int) -> str:
    """hex HMAC-SHA256 від `GET/realtime{expires}` (документація v5, «Authentication»)."""
    return hmac.new(secret.encode("utf-8"), f"GET/realtime{expires_ms}".encode(), hashlib.sha256).hexdigest()


def ping_interval_ms(stale_ms: int) -> int:
    """Ping не рідше ніж двічі за вікно «тиші» і не рідше, ніж просить Bybit (20 с)."""
    return min(PING_INTERVAL_MS, stale_ms // 2)


class PrivateSocket(Protocol):
    """Одне WS-з'єднання. `receive_text` чекає кадр; обрив — `ExchangeUnavailable`, не порожній рядок."""

    async def send_text(self, text: str) -> None: ...

    async def receive_text(self) -> str: ...

    async def close(self) -> None: ...


class PrivateConnector(Protocol):
    """Відкрити з'єднання. Тести підставляють скрипт; прод — `AiohttpPrivateConnector`."""

    async def connect(self, url: str) -> PrivateSocket: ...

    async def aclose(self) -> None: ...


async def _sleep_ms(ms: int) -> None:
    await asyncio.sleep(ms / 1000)


@dataclass
class _State:
    """Стан одного з'єднання. `deadline_mono` — кінець очікування відповіді рукостискання (`None` — потік живий)."""

    last_rx_mono: int
    deadline_mono: int | None
    lost_reason: str | None = None
    buffered: list[PrivateStreamEvent] = field(default_factory=list)


@dataclass(frozen=True, slots=True)
class _Control:
    op: str
    success: bool
    detail: str


class BybitPrivateStream:
    """Приватний потік одного акаунта (ключ + режим). `open()` — нове з'єднання; `aclose()` — закрити транспорт."""

    def __init__(
        self,
        mode: ExchangeMode,
        credentials: BybitCredentials,
        *,
        connector: PrivateConnector | None = None,
        stale_ms: int = DEFAULT_WS_STALE_MS,
        sleep: SleepMs | None = None,
    ) -> None:
        self._url = private_stream_url(mode)
        if not isinstance(credentials, BybitCredentials):
            raise TypeError("credentials має бути BybitCredentials")
        if type(stale_ms) is not int:
            raise TypeError("stale_ms має бути int мс")
        if not WS_STALE_MIN_MS <= stale_ms <= WS_STALE_MAX_MS:
            raise ValueError(f"stale_ms має бути в [{WS_STALE_MIN_MS}, {WS_STALE_MAX_MS}] мс")
        self._mode = mode
        self._credentials = credentials
        self._connector: PrivateConnector = connector if connector is not None else AiohttpPrivateConnector()
        self._stale_ms = stale_ms
        self._ping_ms = ping_interval_ms(stale_ms)
        self._sleep = sleep if sleep is not None else _sleep_ms

    def __repr__(self) -> str:
        return f"BybitPrivateStream(mode={self._mode.value}, stale_ms={self._stale_ms})"

    @property
    def mode(self) -> ExchangeMode:
        return self._mode

    @property
    def stale_ms(self) -> int:
        return self._stale_ms

    async def aclose(self) -> None:
        await self._connector.aclose()

    async def open(self, *, margin_mode: MarginMode) -> AsyncGenerator[PrivateStreamEvent, None]:
        """Підключитися, автентифікуватися, підписатися; далі — події до обриву (`PrivateStreamLost`) чи `aclose()`."""
        if type(margin_mode) is not MarginMode:
            raise TypeError("margin_mode має бути MarginMode")
        try:
            socket = await self._connector.connect(self._url)
        except ExchangeUnavailable as exc:
            raise PrivateStreamLost("private stream connect failed") from exc
        started = monotonic_ms()
        state = _State(last_rx_mono=started, deadline_mono=started + REPLY_TIMEOUT_MS)
        watchdog = asyncio.create_task(self._guarded_watch(socket, state), name="bybit-private-ws-watch")
        try:
            await self._handshake(socket, state, margin_mode=margin_mode)
            yield StreamConnected(connected_at_ms=now_ms())
            while state.buffered:
                yield state.buffered.pop(0)
            while True:
                raw = await self._receive(socket, state)
                for event in self._events(raw, margin_mode=margin_mode):
                    yield event
        except PrivateStreamLost:
            raise
        except ExchangeUnavailable as exc:
            raise PrivateStreamLost(f"private stream {state.lost_reason or 'closed'}") from exc
        finally:
            watchdog.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await watchdog
            await _close_quietly(socket)

    # --- рукостискання ---

    async def _handshake(self, socket: PrivateSocket, state: _State, *, margin_mode: MarginMode) -> None:
        expires = now_ms() + AUTH_EXPIRES_MS
        secret = self._credentials.api_secret.get_secret_value()
        key = self._credentials.api_key.get_secret_value()
        auth = {"req_id": "auth", "op": "auth", "args": [key, expires, auth_signature(secret, expires)]}
        await socket.send_text(json.dumps(auth, separators=(",", ":")))
        await self._await_reply(socket, state, op="auth", margin_mode=margin_mode)
        subscribe = {"req_id": "subscribe", "op": "subscribe", "args": list(PRIVATE_TOPICS)}
        state.deadline_mono = monotonic_ms() + REPLY_TIMEOUT_MS
        await socket.send_text(json.dumps(subscribe, separators=(",", ":")))
        await self._await_reply(socket, state, op="subscribe", margin_mode=margin_mode)
        state.deadline_mono = None

    async def _await_reply(self, socket: PrivateSocket, state: _State, *, op: str, margin_mode: MarginMode) -> None:
        while True:
            raw = await self._receive(socket, state)
            control = _control(raw)
            if control is None:
                state.buffered.extend(self._events(raw, margin_mode=margin_mode))
                continue
            if control.op != op:
                continue
            if control.success:
                return
            _LOG.error("private_stream_handshake_rejected", op=op, detail=self._redact(control.detail))
            raise PrivateStreamLost(f"private stream handshake rejected ({op})")

    def _redact(self, text: str) -> str:
        for secret in (self._credentials.api_key, self._credentials.api_secret):
            text = text.replace(secret.get_secret_value(), "***")
        return text[:_DETAIL_CHARS]

    # --- читання й сторож ---

    @staticmethod
    async def _receive(socket: PrivateSocket, state: _State) -> str:
        raw = await socket.receive_text()
        state.last_rx_mono = monotonic_ms()
        return raw

    async def _guarded_watch(self, socket: PrivateSocket, state: _State) -> None:
        """Сторож, чия смерть не лишає потік без нагляду: непередбачений збій — CRITICAL і закриття сокета (читач
        отримає `PrivateStreamLost`), бо без ping і детектора «тиші» напіввідкрите TCP висіло б вічно."""
        try:
            await self._watch(socket, state)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 — потік без сторожа неприпустимий: закрити, реконект зробить супервізор
            _LOG.critical("private_stream_watchdog_failed", error_type=type(exc).__name__)
            await self._lose(socket, state, reason="watchdog failed")

    async def _watch(self, socket: PrivateSocket, state: _State) -> None:
        """Ping за розкладом; «тиша» довше `stale_ms` чи немає відповіді рукостискання — закрити сокет із причиною.

        Окрема задача: таймаут у `receive` aiohttp ламає сокет, а читання стоїть на `receive_text` без меж.
        """
        last_ping = monotonic_ms()
        while True:
            await self._sleep(WATCH_TICK_MS)
            current = monotonic_ms()
            if state.deadline_mono is not None and current >= state.deadline_mono:
                await self._lose(socket, state, reason="handshake timeout")
                return
            if state.deadline_mono is None and current - state.last_rx_mono > self._stale_ms:
                _LOG.warning("private_stream_stale", silent_ms=current - state.last_rx_mono, stale_ms=self._stale_ms)
                await self._lose(socket, state, reason="stale")
                return
            if current - last_ping >= self._ping_ms:
                last_ping = current
                try:
                    await socket.send_text('{"req_id":"ping","op":"ping"}')
                except ExchangeUnavailable:
                    await self._lose(socket, state, reason="ping failed")
                    return

    @staticmethod
    async def _lose(socket: PrivateSocket, state: _State, *, reason: str) -> None:
        state.lost_reason = reason
        await _close_quietly(socket)

    # --- розбір ---

    def _events(self, raw: str, *, margin_mode: MarginMode) -> list[PrivateStreamEvent]:
        try:
            return _parse_topic(raw, margin_mode=margin_mode)
        except MalformedResponse as exc:
            _LOG.error("private_stream_frame_unreadable", error=str(exc)[:_DETAIL_CHARS])
            raise PrivateStreamLost("private stream frame unreadable") from exc


async def _close_quietly(socket: PrivateSocket) -> None:
    try:
        await socket.close()
    except Exception as exc:  # noqa: BLE001 — з'єднання вже не потрібне; помилку закриття лише логуємо
        _LOG.warning("private_stream_close_failed", error_type=type(exc).__name__)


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


def _control(raw: str) -> _Control | None:
    """Відповідь на `op` (auth, subscribe, pong) або `None` — кадр теми. Зламаний кадр — `None` (розбір теми впаде)."""
    try:
        body = _load(raw)
    except MalformedResponse:
        return None
    op = body.get("op")
    if type(op) is not str:
        return None
    detail = body.get("ret_msg")
    return _Control(op=op, success=body.get("success") is True, detail=detail if type(detail) is str else "")


def _parse_topic(raw: str, *, margin_mode: MarginMode) -> list[PrivateStreamEvent]:
    """Події кадру теми. Службові кадри (`op`) і чужі теми — порожньо.

    Зламаний кадр нашої теми — `MalformedResponse`.
    """
    body = _load(raw)
    if type(body.get("op")) is str:
        return []
    topic = body.get("topic")
    if topic not in PRIVATE_TOPICS:
        return []
    data = body.get("data")
    if type(data) is not list or len(data) > _MAX_ROWS or any(type(row) is not dict for row in data):
        raise MalformedResponse(f"bybit ws: data теми {topic} не є масивом об'єктів")
    rows = cast("list[dict[str, object]]", data)
    if topic == _WALLET_TOPIC:
        return [BalanceUpdate(balance=_parse_balance({"list": rows}))]
    for row in rows:
        if row.get("category") != LINEAR_CATEGORY:
            raise MalformedResponse(f"bybit ws: category рядка теми {topic} не linear")
    if topic == _ORDER_TOPIC:
        return [OrderUpdate(order=_parse_order(row)) for row in rows]
    if topic == _EXECUTION_TOPIC:
        return [FillUpdate(fill=fill) for fill in (_parse_fill(row) for row in rows) if fill is not None]
    frame_ms = body.get("creationTime")
    events: list[PrivateStreamEvent] = []
    for row in rows:
        events.append(_position_update(row, margin_mode=margin_mode, frame_ms=frame_ms))
    return events


def _position_update(row: dict[str, object], *, margin_mode: MarginMode, frame_ms: object) -> PositionUpdate:
    symbol, position = _parse_ws_position(row, margin_mode=margin_mode, frame_ms=frame_ms)
    return _build(lambda: PositionUpdate(symbol=symbol, position=position))


def _parse_ws_position(
    row: dict[str, object], *, margin_mode: MarginMode, frame_ms: object
) -> tuple[str, Position | None]:
    """Рядок теми `position.linear` → (символ, позиція); нульовий розмір — `None` (позицію закрито)."""
    _require_one_way(row)
    symbol = _symbol_from_exchange(_text(row, "symbol"))
    size = _decimal(_optional_text(row, "size"), what="size")
    if size < 0:
        raise MalformedResponse("bybit ws: від'ємний розмір позиції")
    if size == 0:
        return symbol, None
    side = _POSITION_SIDES.get(_optional_text(row, "side"))
    if side is None:
        raise MalformedResponse("bybit ws: сторона ненульової позиції не Buy/Sell")
    entry_key = "entryPrice" if _optional_text(row, "entryPrice") else "avgPrice"
    if "updatedTime" in row:
        updated = _ms(row.get("updatedTime"), what="updatedTime")
    elif type(frame_ms) is int and frame_ms >= 0:
        updated = frame_ms
    else:
        raise MalformedResponse("bybit ws: немає часу позиції (updatedTime / creationTime)")
    position = _build(
        lambda: Position(
            symbol=symbol,
            side=side,
            qty=size,
            entry_price=_decimal(_optional_text(row, entry_key), what=entry_key),
            mark_price=_decimal(_optional_text(row, "markPrice"), what="markPrice"),
            liq_price=_optional_price(row, "liqPrice"),
            leverage=_decimal(_optional_text(row, "leverage"), what="leverage"),
            margin_mode=margin_mode,
            stop_loss=_optional_price(row, "stopLoss"),
            take_profit=_optional_price(row, "takeProfit"),
            unrealized_pnl=_decimal(_optional_text(row, "unrealisedPnl"), what="unrealisedPnl"),
            updated_at_ms=updated,
        )
    )
    return symbol, position


class AiohttpPrivateConnector:
    """Прод-транспорт приватного WS. Сесія живе між реконектами; `aclose` закриває її.

    Відкриття з'єднання обмежене `handshake_timeout_s` (DNS, TCP, TLS, upgrade): `ClientTimeout` нижче не покриває
    відповідь на upgrade, а `total`/`sock_read` вимкнені, бо обмежили б і читання потоку («тишу» стереже `_watch`).
    """

    def __init__(self, *, handshake_timeout_s: float = HANDSHAKE_TIMEOUT_S) -> None:
        if type(handshake_timeout_s) is not float or not 0 < handshake_timeout_s <= 300:
            raise ValueError("handshake_timeout_s має бути float у (0, 300] с")
        self._session: aiohttp.ClientSession | None = None
        self._handshake_timeout_s = handshake_timeout_s

    async def connect(self, url: str) -> PrivateSocket:
        if url not in PRIVATE_WS_URLS.values():
            raise AdapterConfigError("url приватного потоку не з PRIVATE_WS_URLS")
        session = self._session
        if session is None or session.closed:
            session = aiohttp.ClientSession(
                timeout=aiohttp.ClientTimeout(total=None, connect=CONNECT_TIMEOUT_S, sock_connect=CONNECT_TIMEOUT_S)
            )
            self._session = session
        try:
            async with asyncio.timeout(self._handshake_timeout_s):
                ws = await session.ws_connect(url, autoping=True, heartbeat=None, receive_timeout=None)
        except (aiohttp.ClientError, TimeoutError) as exc:
            raise ExchangeUnavailable("private stream connect failed") from exc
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
            raise ExchangeUnavailable("private stream send failed") from exc

    async def receive_text(self) -> str:
        # Без timeout: TimeoutError у receive() ставить abnormal closure і ламає сокет (aiohttp 3.14).
        try:
            msg = await self._ws.receive()
        except (aiohttp.ClientError, ConnectionError, RuntimeError) as exc:
            raise ExchangeUnavailable("private stream closed") from exc
        if msg.type is aiohttp.WSMsgType.TEXT and type(msg.data) is str:
            return msg.data
        raise ExchangeUnavailable("private stream closed")

    async def close(self) -> None:
        if not self._ws.closed:
            await self._ws.close()

"""Доменні винятки біржового шару (ТЗ §3, §7.1, §7.2; T1.1).

Адаптер нормалізує кожну помилку біржі/мережі в один із цих класів; сирі винятки CCXT/aiohttp/pydantic за межі
`app/exchange/` не виходять. Головне розрізнення — **чи міг запит виконатися**:

```
ExchangeError
├── ExchangeOutcomeUnknown(code)  результат невідомий: запит міг виконатися
│   ├── ExchangeTimeout
│   ├── ExchangeUnavailable       5xx, обрив з'єднання
│   │   ├── PrivateStreamLost     приватний WS втрачено (ping/pong, `ws_stale_s`, обрив)
│   │   └── PublicStreamLost      публічний WS свічок втрачено (те саме, T5.2)
│   └── MalformedResponse         відповідь не вдалося розібрати
│       └── MalformedKeyInfo      відповідь `query-api`: зіпсована, але несе вже прочитані ознаки ключа
├── RateLimited(retry_after_ms, ip_ban, ip_limit)   429 / 10006; ip_ban — 403 «access too frequent»; ip_limit — 10018
├── DuplicateClientOrderId        ордер з цим clientOrderId УЖЕ є на біржі — це НЕ відмова
├── RequestRejected               біржа точно не виконала запит (код і причина)
│   └── OrderRejected
│       └── InsufficientMargin
├── OrderNotActive                cancel: ордера немає серед активних
├── ExchangeAuthError             ключ, підпис, дозволи, IP
└── AdapterConfigError            конфігурація не підтримується (category ≠ linear, hedge mode, не isolated)
```

**Правило для `place_order`** (ТЗ §7.1, AGENTS.md інваріант 7): ордер точно не створено лише тоді, коли
`is_definite_rejection(exc)` повертає `True`. Будь-що інше — таймаут, 5xx, `RateLimited`, `DuplicateClientOrderId`,
`ExchangeAuthError`, навіть виняток, що не є `ExchangeError`, — це `SUBMISSION_UNKNOWN` і розв'язання за ТЗ §7.2.
Таймаут ніколи не перетворюється на «ордер відхилено».

**Правило мапінгу кодів біржі** (T3.2): у `RequestRejected` і підкласи потрапляють лише коди з **явного переліку**
відмов, для яких документація біржі гарантує, що запит не виконано. Код, якого немає в переліку (новий, «внутрішня
помилка сервісу», незадокументований), — `ExchangeOutcomeUnknown`: «біржа відповіла» ще не означає «точно не
виконала». Помилка в бік «невідомо» коштує кількох перевірок, а в бік «відхилено» — позиції, про яку бот не знає.

Повідомлення винятків не містять секретів: адаптер не передає в них ключі, підписи чи заголовки запиту.
"""

from __future__ import annotations

from typing import Final


class ExchangeError(Exception):
    """База всіх доменних помилок біржі."""


class ExchangeOutcomeUnknown(ExchangeError):
    """Результат запиту невідомий: біржа могла його виконати. Для `place_order` → `SUBMISSION_UNKNOWN`.

    `code` — код відповіді біржі поза переліком відмов; `None` — відповіді з кодом не було (таймаут, обрив, 5xx).
    """

    code: str | None = None

    def __init__(self, message: str = "", *, code: str | None = None) -> None:
        super().__init__(message)
        if code is not None:
            self.code = code


class ExchangeTimeout(ExchangeOutcomeUnknown):
    """Відповідь не отримано вчасно."""


class ExchangeUnavailable(ExchangeOutcomeUnknown):
    """5xx, обрив або скидання з'єднання — у т.ч. після того, як запит міг дійти до біржі."""


class PrivateStreamLost(ExchangeUnavailable):
    """Приватний WebSocket втрачено. Споживач переводить ботів акаунта в `RECONCILING` (ТЗ §11.2) і підписується
    знову; події, що прийшли без підписки, дозавантажуються через REST."""


class PublicStreamLost(ExchangeUnavailable):
    """Публічний WebSocket свічок (kline) втрачено: обрив, ping/`ws_stale_s`, відмова підписки, нерозбірний кадр своєї
    теми (T5.2). Споживач (`app/trading/candle_feed.py`) підключається знову з backoff, а свічку, чий `confirm` міг
    загубитися, закриває REST-резерв."""


class MalformedResponse(ExchangeOutcomeUnknown):
    """Відповідь біржі не вдалося нормалізувати в доменні типи. Запит міг виконатися — результат невідомий."""


class MalformedKeyInfo(MalformedResponse):
    """Відповідь про дозволи ключа (`query-api`) не розібрано повністю, але те, що біржа однозначно повідомила, відоме
    (T3.13): інакше через одне зіпсоване поле губилися б `readOnly = 1` і право виводу. Лише ознаки, без вмісту
    відповіді. `read_only=None` — сама ознака незрозуміла; `withdraw=True` — у `permissions` видно право виводу."""

    def __init__(self, message: str, *, read_only: bool | None, withdraw: bool) -> None:
        super().__init__(message)
        self.read_only = read_only
        self.withdraw = withdraw


class RateLimited(ExchangeError):
    """Перевищено ліміт запитів.

    `retry_after_ms` — через скільки мс можна повторити (якщо біржа повідомила). `ip_ban=True` — бан IP
    Bybit (HTTP 403 «access too frequent»): усі черги того хоста Bybit, що повернув бан (усіх акаунтів на ньому),
    стоять щонайменше 10 хв (`rate_limit.IP_BAN_MS`). `ip_limit=True` — retCode 10018 «Exceeded the IP Rate
    Limit»: пауза всіх черг хоста з backoff (T3.11). Обидва прапорці разом — помилка.
    Для `place_order` це не відмова: ордер міг бути створений, розв'язання — `SUBMISSION_UNKNOWN`.
    """

    def __init__(
        self,
        message: str = "rate limited",
        *,
        retry_after_ms: int | None = None,
        ip_ban: bool = False,
        ip_limit: bool = False,
    ) -> None:
        if retry_after_ms is not None and (type(retry_after_ms) is not int or retry_after_ms < 0):
            raise ValueError("retry_after_ms має бути int мс ≥ 0")
        if type(ip_ban) is not bool:
            raise ValueError("ip_ban має бути bool")
        if type(ip_limit) is not bool:
            raise ValueError("ip_limit має бути bool")
        if ip_ban and ip_limit:
            raise ValueError("ip_ban і ip_limit взаємовиключні")
        super().__init__(message)
        self.retry_after_ms = retry_after_ms
        self.ip_ban = ip_ban
        self.ip_limit = ip_limit


class DuplicateClientOrderId(ExchangeError):
    """Біржа повідомила, що ордер з цим `clientOrderId` уже існує.

    Це **не** відмова: ордер, найімовірніше, створено попередньою відправкою, відповідь на яку втрачено.
    Розв'язується як `SUBMISSION_UNKNOWN` — пошуком `fetch_order_by_client_id` (ТЗ §7.2).
    """

    def __init__(self, client_order_id: str) -> None:
        super().__init__(f"clientOrderId already exists: {client_order_id}")
        self.client_order_id = client_order_id


class RequestRejected(ExchangeError):
    """Біржа відповіла відмовою: запит **точно** не виконано. `code` — код біржі, `reason` — її повідомлення.

    Лише для кодів з явного переліку мапінгу адаптера; невідомий код — `ExchangeOutcomeUnknown` (docstring модуля).
    """

    def __init__(self, code: str, reason: str) -> None:
        super().__init__(f"{code}: {reason}")
        self.code = code
        self.reason = reason


class OrderRejected(RequestRejected):
    """Ордер відхилено біржею (фільтри, ціна SL/TP, reduceOnly без позиції тощо): `SUBMITTING → REJECTED`."""


class InsufficientMargin(OrderRejected):
    """Недостатньо маржі для ордера."""


class OrderNotActive(ExchangeError):
    """`cancel_order`: ордера немає серед активних — він уже виконаний, скасований або не існує.

    Скасування не відбулося; фактичний стан — `fetch_order_by_client_id`
    (ТЗ §7.1: `PENDING_CANCEL → FILLED` — легальний перехід).
    """


class ExchangeAuthError(ExchangeError):
    """Ключ недійсний, підпис невірний, бракує дозволів або IP не в whitelist."""


class AdapterConfigError(ExchangeError):
    """Непідтримувана конфігурація або виклик, якого адаптер не робить за побудовою (ТЗ §3, §9.1).

    Конфігурація: category ≠ linear, hedge mode, акаунт не UTA 2.0 чи не isolated, хост не того режиму, ключів немає —
    адаптер з нею не стартує; позиція не в one-way режимі — помилка, а не пропуск. Виклик: Bybit `retCode 10017` /
    HTTP 404 (маршрут), `set_margin_mode(CROSS)`, приватний потік до T3.5. Запит із цим винятком не виконано, але
    `is_definite_rejection` для нього `False`: це помилка налаштування, а не відмова ринку.
    """


# Локальні коди відмови `set_position_protection` (без запису на біржу): однакові в адаптері Bybit і у фейку.
# `ZERO_POSITION` може означати й «REST ще не бачить позицію одразу після fill» — це не відмова ціни SL (T4.3).
ZERO_POSITION_CODE: Final = "ZERO_POSITION"
POSITION_SIDE_MISMATCH_CODE: Final = "POSITION_SIDE_MISMATCH"


def is_definite_rejection(exc: BaseException) -> bool:
    """`True` лише якщо біржа точно не виконала запит (`RequestRejected` і підкласи).

    Для `place_order`: `True` → `REJECTED`; `False` → `SUBMISSION_UNKNOWN` (fail-closed).
    """
    return isinstance(exc, RequestRejected)

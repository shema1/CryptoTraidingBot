# `app/exchange` — ExchangeAdapter, адаптер Bybit, FakeExchangeAdapter, rate limiter

## Призначення

Єдина точка доступу до біржі: інтерфейс `ExchangeAdapter`, доменні типи й винятки на його межі, адаптер Bybit
(live / demo / testnet — один код), `FakeExchangeAdapter` з ін'єкцією збоїв для тестів, централізований rate limiter.
Прямі виклики CCXT поза цим пакетом заборонені (AGENTS.md інваріант 4).

> Припущення про Bybit перевірено в T3.7 (2026-11-19): результати й відтворення — `docs/bybit-assumptions.md`.
> Demo: акаунт повертає `unifiedMarginStatus` 3 (UTA 1.0), але поводиться як UTA 2.0 → `verify_account_config` на Demo
> приймає `3` лише за пробою поведінки (рішення 0033).
> Зараз є контракт, доменні типи, винятки, `FakeExchangeAdapter` (T1.1), rate limiter (T1.2; черга на акаунт — T3.8),
> публічні REST-методи Bybit і `fetch_time` (`bybit.py`, T1.3), моделі БД (T0.4), кеш `instruments`
> і округлення (T1.7), приватний REST Bybit — читання, запис і перевірка акаунта (`bybit_private.py`,
> `bybit_codes.py`, T3.2).
> `BybitAdapter` реалізує весь протокол `ExchangeAdapter` (перевіряє mypy), включно з приватним WS
> (`bybit_private_ws.py`, T3.5).
> Годинник, що випереджає біржу на ~1 с і більше, дає `10002` на всі приватні запити, і на SL та закритті теж —
> рішення для захисту відкрите (`docs/ai/tasks/T1.6.md`; повтор із виправленим часом — T3.3/T4).
> T3.3 (з T1.6): біржа може прийняти запит до `recv_window` + ~1 с після відправки, тож «не знайдено» за
> `clientOrderId` раніше за `submit + recv_window_ms + CLOCK_DRIFT_LIMIT_MS` не доводить, що ордера не буде.
> T3.7 (Testnet): запит поза `recvWindow` (±30 с) відхиляє шлюз із `10002`, ордер не створюється; код усе одно
> лишається невизначеністю (`SUBMISSION_UNKNOWN`), бо один експеримент не доводить «завжди».

## Розділи ТЗ

- ТЗ §3 — інтерфейс `ExchangeAdapter`, інкапсуляція `category=linear`, `FakeExchangeAdapter` лише для тестів
- ТЗ §6.5 — централізований rate limiter і пріоритети
- ТЗ §7.1, §7.2 — стани ордера, `SUBMISSION_UNKNOWN`, формат `clientOrderId`, дедуплікація fills
- ТЗ §9.1 — нативні TP/SL на рівні позиції (режим `Full`), тригери SL — mark, TP — last
- ТЗ §11.2, §11.4 — приватний потік, розрив WS, класифікація чужих ордерів
- ТЗ §6.4, §14 — `HOST_ID` і `allowed_host_id`, ключі з `.env`, перевірка дозволів ключа при старті (рішення 0002, 0032)
- ТЗ §19 — припущення про Bybit, що перевіряються на Testnet

## Публічний інтерфейс

| Що | Де | Опис |
| --- | --- | --- |
| `ExchangeAdapter` | `adapter.py` | `Protocol` з 18 методами ТЗ §3; docstring кожного методу — контракт (див. нижче) |
| `Candle`, `Instrument`, `Order`, `Fill`, `Position`, `Balance`, `FundingRate` | `types.py` | факти біржі: `Decimal`, час — `int` мс UTC, символ — канонічний CCXT (`BTC/USDT:USDT`). `Fill.stop_order_type` — `stopOrderType` виконання (WS і REST): `STOP_LOSS` / `TAKE_PROFIT` — спрацювання SL/TP позиції, `None` — звичайний ордер (T5.3 3/3, Testnet 2026-12-02; фейк — так само) |
| `PlaceOrderRequest`, `PositionProtection`, `OrderAck` | `types.py` | запити й підтвердження |
| `StreamConnected`, `OrderUpdate`, `FillUpdate`, `PositionUpdate`, `BalanceUpdate` (`PrivateStreamEvent`) | `types.py` | події приватного потоку |
| `KlineStreamConnected`, `KlineUpdate` (`KlineStreamEvent`) | `types.py` | події публічного потоку свічок (T5.2): `KlineUpdate.confirm` — свічку закрито, `candle()` — OHLCV як `Candle` |
| `Side`, `PositionSide`, `OrderType`, `TimeInForce`, `TriggerBy`, `ExchangeOrderStatus`, `StopOrderType`, `ExecType`, `MarginMode`, `Timeframe` | `types.py` | enum-и; `Timeframe.duration_ms`, `ExchangeOrderStatus.is_terminal` (`TRIGGERED` і `UNKNOWN` — не термінальні) |
| `CLIENT_ORDER_ID_RE`, `HOST_ID_RE`, `new_client_order_id(host_id)`, `client_order_host_id(id)` | `types.py` | формат `clientOrderId` = `tb` + `HOST_ID` + uuid4 hex (36 символів, ТЗ §7.2) — єдине джерело, з нього ж CHECK у `orders` |
| `ClientOrderIdOrigin`, `client_order_id_origin(id)` | `types.py` | класифікація для звірки (ТЗ §11.4): `BOT` / `BOT_PREFIX_MALFORMED` (префікс `tb`, формат не наш — трактується як чужий комп'ютер) / `NOT_BOT` (ручний, біржовий) |
| `ExchangeError` і підкласи, `is_definite_rejection(exc)` | `errors.py` | ієрархія винятків (нижче) |
| `FakeExchangeAdapter`, `Fault`, `FaultKind`, `FakeCall` | `fake.py` | in-memory біржа для тестів (нижче); **імпортується лише з `tests/`**; `FakeCall.priority` |
| `RateLimiter`, `PublicRateLimiter`, `AccountRateLimiter`, `BybitHost`, `PUBLIC_HOST_FOR`, `RequestPriority`, `ProcessRole`, `EndpointGroup` | `rate_limit.py` | черга REST одного процесу: публічні черги хостів (`for_public`, T3.11) і черги акаунтів (`for_account`, T3.8; нижче); числа лімітів — константи модуля |
| `BybitAdapter`, `ExchangeMode`, `BybitPublicClient`, `exchange_symbol`, `PRIVATE_HOSTS`, `PUBLIC_HOSTS` | `bybit.py` | публічні REST і `fetch_time` (нижче); хости режиму (`BybitHost`) — приватний і публічних даних; `exchange_symbol` — `BTC/USDT:USDT` → `BTCUSDT` без мережі; імпорт `from app.exchange.bybit import …` (пакет `app.exchange` CCXT не тягне) |
| `TradeArchiveClient`, `ArchiveDayMissing`, `archive_day_name`, `BybitAdapter.open_trade_archive_day` | `trade_archive.py`, `bybit.py` | публічний архів угод `public.bybit.com/trading` (T2.26, нижче): сирі gzip-шматки доби через публічну чергу mainnet; 404 — `ArchiveDayMissing` |
| `liquidation_stream_url`, `liquidation_topic`, `parse_liquidation_message`, `read_liquidation_session`, `AiohttpLiquidationConnector` | `liquidations.py` | публічний WS ліквідацій (нижче); сирий aiohttp за модуль не виходить |
| `BybitPrivateStream`, `private_stream_url`, `auth_signature`, `ping_interval_ms`, `PRIVATE_TOPICS`, `PRIVATE_WS_URLS`, `AiohttpPrivateConnector`, `PrivateConnector`, `PrivateSocket` | `bybit_private_ws.py` | приватний WS Bybit (T3.5, нижче): auth, підписка order/execution/position/wallet, розбір у `PrivateStreamEvent`, ping і «тиша» (`ws_stale_s`) |
| `BybitKlineStream`, `public_stream_url`, `kline_topic`, `parse_kline_frame`, `PUBLIC_WS_URLS`, `KLINE_TOPIC_PREFIX`, `AiohttpPublicConnector`, `PublicConnector`, `PublicSocket` | `bybit_public_ws.py` | публічний WS свічок Bybit (T5.2, нижче): підписка `kline.{interval}.{SYMBOL}`, розбір у `KlineUpdate`, ping і «тиша» (`ws_stale_s`); одне з'єднання на виклик |
| `KeyCheckResult`, `classify_key_info`, `check_key`, `key_fingerprint`, `SAFE_PERMISSIONS`, `TRADE_PERMISSIONS`, `ApiKeyInfo` | `key_check.py` | класифікація дозволів ключа (`GET /v5/user/query-api`, нижче «Ключі й акаунти»); модуль чистий — без `Settings` і БД |
| `run_startup_key_checks`, `account_trading_block`, `key_statuses`, `unverifiable_confirmed`, `confirmation_target`, `current_key_fingerprint`, `credentials_for`, `expected_key_set`, `TradingBlock`, `AccountKeyStatus`, `UNVERIFIABLE_CONFIRM_ACTION`, `UNVERIFIABLE_CONFIRM_ACTOR`, `TEST_ACCOUNT_MODES` (режими без реальних грошей, рішення 0062) | `accounts.py` | прив'язка «акаунт ↔ режим ↔ ключ ↔ комп'ютер», перевірка при старті, допуск ботів (нижче) |
| `ExchangeAccount`, `Instrument` (ORM) | `models.py` | таблиці `exchange_accounts`, `instruments` (ТЗ §6.4, §15); у кеші ще `launch_time_ms` (T1.7) |
| `EXCHANGES`, `KEY_CHECK_RESULTS` | `models.py` | допустимі біржі (`bybit`); результати перевірки ключа |
| `PriceRole`, `round_price`, `floor_to_step`, `ceil_to_step` | `rounding.py` | ціна кратна `tickSize`; напрям — той, що не збільшує ризик (нижче) |
| `round_entry_qty`, `EntryQty`, `QtyRejectReason` | `rounding.py` | кількість вниз до `qtyStep`; `qty = 0` і причина — не входити, лот не піднімається |
| `InstrumentCache`, `entry_block`, `candle_scan_start_ms` | `instruments.py` | знімок правил, блок входу за рядком, початок сітки свічок від лістингу |
| `TRADING_STATUS`, `ABSENT_STATUS`, `INSTRUMENT_MAX_AGE_MS`, `INSTRUMENT_REFRESH_REJECTION_CODES`, `rules_rejected_at_ms` | `instruments.py` | торгується лише `Trading`; зниклий символ — `Absent`; 24 год; коди відхилення, після яких кеш перечитується; остання така відмова акаунта за символом (для `entry_block`) |
| `is_tradable`, `is_instrument_refresh_rejection`, `RefreshReason`, `InstrumentSyncResult`, `EmptyInstrumentSnapshot` | `instruments.py` | чи статус торговий; чи код вимагає оновлення; результат знімка; порожній повний знімок кеш не стирає |

Назви `Candle`/`Order`/`Fill`/`Position`/`Instrument` у `types.py` збігаються з ORM-моделями інших модулів: це факти
біржі на межі адаптера, а не рядки БД. Імпортуйте модулем: `from app.exchange import types`.

## Доменні типи

- Усі моделі — pydantic v2 `strict`, `frozen`, `extra="forbid"`: `float`/`int`/`str` у `Decimal`-полях, `bool`/`float`
  у мс, «сирі» рядки замість enum, NaN/Infinity — відхиляються. Адаптер конвертує значення біржі явно.
- **Факти біржі** перевіряються лише на внутрішню узгодженість (`Order`: `0 ≤ filled_qty ≤ qty`, `FILLED` ⇒
  `filled_qty = qty`, `PARTIALLY_FILLED` ⇒ `0 < filled_qty < qty`, `NEW`/`UNTRIGGERED` ⇒ `filled_qty = 0`,
  `avg_fill_price` ⇔ `filled_qty > 0`, `qty = 0` лише в умовного ордера; `Candle`: OHLC як CHECK у БД і вирівнювання
  `open_time_ms` за таймфреймом). `Order.client_order_id` — будь-який рядок або `None` (ручні ордери, ордери біржі).
  `CANCELED` з `filled_qty > 0` — частковий fill і скасування залишку (ТЗ §7.1). Невідомий статус → `UNKNOWN`
  (не термінальний; один такий ордер не робить увесь список нерозбірним). `time_in_force=None` — TIF поза доменом
  (напр. PostOnly ручного ордера).
- **Запити** суворіші: `PlaceOrderRequest.client_order_id` — лише наш формат; `reduce_only` задається явно; LIMIT ⇔
  `price`; MARKET — без `price` і `time_in_force`; reduceOnly-ордер без SL/TP; SL/TP з правильного боку (BUY:
  SL < TP, для LIMIT ще SL < price < TP; SELL — навпаки). `PositionProtection.stop_loss` обов'язковий і > 0 — зняти SL
  доменним запитом неможливо; `take_profit=None` — TP не змінюється; `position_side` перевіряє орієнтацію.
- `Position` — лише ненульова one-way позиція; `stop_loss`/`take_profit` = `None`, коли не задано.
- `AccountTransaction` (T3.4) — запис журналу транзакцій акаунта: `kind` (`TransactionKind`: `TRADE` — виконання з
  комісією й реалізованим PnL, `FUNDING`, `TRANSFER` — потік поза торгівлею контрактами, `FEE_REFUND`), сирий
  `exchange_type`, `cash_flow` / `funding` / `fee` / `change` зі знаками руху гаманця (`fee` «+» — витрата, `funding`
  «+» — отримано, `change` — повна зміна гаманця, `cash_balance` — гаманець після запису), `exec_id` (лише `TRADE`, дорівнює `Fill.exec_id`), `transaction_id`
  — ключ дедуплікації. Символ — рівно в `TRADE` і `FUNDING`.

## Винятки (`errors.py`)

```
ExchangeError
├── ExchangeOutcomeUnknown(code)  результат невідомий: запит міг виконатися
│   ├── ExchangeTimeout
│   ├── ExchangeUnavailable       5xx, обрив з'єднання
│   │   ├── PrivateStreamLost     приватний WS втрачено
│   │   └── PublicStreamLost      публічний WS свічок втрачено (T5.2)
│   └── MalformedResponse         відповідь не вдалося нормалізувати
│       └── MalformedKeyInfo(read_only, withdraw)  лише `query-api`: зіпсоване поле, але відомі ознаки збережено (T3.13)
├── RateLimited(retry_after_ms, ip_ban, ip_limit)
├── DuplicateClientOrderId        ордер з цим clientOrderId УЖЕ є на біржі — НЕ відмова
├── RequestRejected(code, reason) біржа точно не виконала запит
│   └── OrderRejected
│       └── InsufficientMargin
├── OrderNotActive                cancel: ордера немає серед активних
├── ExchangeAuthError
└── AdapterConfigError            category ≠ linear, hedge mode, не isolated — адаптер не стартує
```

**Правило `place_order`:** ордер точно не створено лише коли `is_definite_rejection(exc)` → `True`
(`RequestRejected` і підкласи). Усе інше — таймаут, 5xx, `RateLimited`, `DuplicateClientOrderId`, помилка авторизації,
будь-який не-`ExchangeError` — це `SUBMISSION_UNKNOWN` і розв'язання за ТЗ §7.2. Машина станів (T3.1) використовує саме
цю функцію, а не власні `except`.

**Правило мапінгу кодів біржі (T3.2):** у `RequestRejected` потрапляють лише коди з явного переліку відмов; невідомий
код — `ExchangeOutcomeUnknown` («біржа відповіла» ≠ «точно не виконала»). Перелік Bybit — `bybit_codes.py`, таблиця —
розділ «Приватний Bybit».

## Контракт `ExchangeAdapter` (коротко)

- Аргументи keyword-only або модель запиту; мережева помилка ніколи не повертається як «порожньо»/`None`.
- `place_order` / `cancel_order` / `set_*` адаптер не повторює; ідемпотентні читання — може (backoff, ліміт спроб).
- `fetch_candles` — лише закриті **за часом біржі** (`close_time_ms ≤` час сервера, не локальний годинник), за
  зростанням, `[start_ms, end_ms)`.
- `fetch_candle_open` (T5.2) — `open` свічки з `open_time_ms`, зокрема тієї, що формується (резерв `open[t]` входу);
  `None` — біржа підтвердила, що свічки ще немає (не почалась або без угод). `open` після початку не змінюється.
- `subscribe_kline_stream(symbol=, timeframe=)` (T5.2) — публічний async-генератор свічок ринку режиму адаптера, без
  ключа; перша подія `KlineStreamConnected`, далі `KlineUpdate`; оновлення й `confirm` можуть губитися, дублюватися
  й запізнюватися — закриття резервує REST (`app/trading/candle_feed.py`); втрата → `PublicStreamLost`, реконект —
  новий виклик.
- `fetch_order_by_client_id` — будь-який статус, з історією; `None` лише при підтвердженій відсутності.
- `cancel_order` — рівно один з ідентифікаторів; `OrderNotActive`, якщо ордер уже не активний.
- `fetch_open_orders` — включно з умовними (TP/SL) і ручними; `fetch_positions` — лише ненульові, hedge mode →
  `AdapterConfigError`. Нерозбірний елемент → `MalformedResponse` для всієї відповіді, тому захист і Emergency Stop
  запитують точково за символом.
- `set_position_protection` — ідемпотентний (ті самі SL/TP — успіх); успіх означає «прийнято», а висновок «SL є» —
  лише з `fetch_positions`/WS (ТЗ §9.2), не з типу винятку.
- `set_leverage`, `set_margin_mode` — ідемпотентні.
- `fetch_executions` — лише торгові виконання, адаптер пагінує сам.
- `fetch_transactions` — журнал транзакцій акаунта (комісії й PnL виконань, funding, перекази, бонуси) за зростанням;
  невідомий тип запису — `MalformedResponse` для всієї відповіді (рух гаманця не губиться мовчки); дубль ключа — один
  запис. Записи біржа може віддавати із затримкою — викликач читає з перекриттям (T3.4, `app/risk/ledger.py`).
- `subscribe_private_stream` — async-генератор (закривається `aclose()`); перша подія `StreamConnected`; події можуть
  дублюватися, губитися й іти не по порядку; втрата → `PrivateStreamLost`, реконект — новий виклик, пропущене — через
  REST.
- Конфігурацію реальний адаптер перевіряє на старті (`AdapterConfigError`): `category=linear` — у конструкторі,
  акаунт (UTA 2.0, isolated, one-way) — `BybitAdapter.verify_account_config(symbols)`, метод адаптера Bybit, не
  протоколу (у фейка акаунта немає). Адаптер не вирішує, чи можна збільшувати експозицію (це `RiskGate`, T4.1), і не перевіряє напрям руху
  SL (Position Protection Manager, T4.3).
- Пріоритет черги: методи з фіксованим класом параметра не мають (`FIXED_METHOD_PRIORITY` у `rate_limit.py`:
  `fetch_time` — `RECONCILE`, `fetch_instruments` / `fetch_candles` / `fetch_candle_open` / `fetch_funding_history` /
  `fetch_open_interest` / `fetch_premium_index` / `fetch_mark_price_candles` / `fetch_index_price_candles` /
  `fetch_long_short_ratio` — `DATA`,
  `set_position_protection` / `fetch_close_quote` — `PROTECTION` і знизити його не можна). Решта REST-методів вимагають keyword
  `priority: RequestPriority` (зокрема публічні `fetch_ticker` і `fetch_risk_limit_tier1`, T4.1: їх читає `RiskGate`
  з пріоритетом `RECONCILE`). `subscribe_private_stream` і `subscribe_kline_stream` — не REST. Новий вхід рекомендовано як `DATA`
  (може почекати); закриття і SL — `PROTECTION`; звірка і розв'язання `SUBMISSION_UNKNOWN` — `RECONCILE`.

**Перевірено в T3.7** (Testnet/Demo 2026-11-19, `docs/bybit-assumptions.md`): повторний `orderLinkId` — `110072` і
після скасування, і після виконання; reduceOnly більший за позицію — біржа урізає `qty` ордера до позиції (`Filled`);
reduceOnly без позиції — `110017`, ордер не створено; `minNotional` на reduceOnly не діє; TP/SL позиції `Full` —
окремі умовні ордери з `qty` = позиція, видні в `fetch_open_orders` без фільтра, після закриття — `Deactivated`;
Demo зберігає ордери 7 днів (документація); `trading-stop` з тим самим SL — `retCode 0`; MARKET на Demo `Filled`
одразу після відповіді. Наслідки (T3.10, рішення 0035): розв'язання `SUBMISSION_UNKNOWN` приймає урізаний вихід
(`0 < qty біржі ≤ qty наміру`), приватний потік закриває його `FILLED` за статусом біржі, `FakeExchangeAdapter`
урізає reduceOnly так само і показує TP/SL позиції умовними ордерами.

## Публічний Bybit (`bybit.py`, T1.3)

`BybitAdapter` — один клас на `ExchangeMode` (`demo` / `testnet` / `live`). `category` лише `linear`; інше значення —
`AdapterConfigError` до будь-якого вводу-виводу. Режим змінює публічний хост: testnet — CCXT `set_sandbox_mode`
(`api-testnet`); demo і live — публічний хост CCXT за замовчуванням (ті самі ринкові дані, що на mainnet, ТЗ §13).
`enable_demo_trading` публічний клієнт не викликає: він перевів би й публічні запити на `api-demo` (приватний клієнт
— викликає, див. нижче). Ключі для публічних методів (час, інструменти, свічки, funding і п'ять рядів деривативів) не
потрібні. One-way і isolated перевіряє `verify_account_config` (приватний API, розділ «Приватний Bybit»).

Усі REST ідуть через `call` публічної черги хоста режиму (`limiter.for_public(PUBLIC_HOSTS[mode])`, група `MARKET`,
`retry=True`; T3.11): demo і live — `api.bybit.com`, testnet — `api-testnet.bybit.com`. Публічний URL клієнта CCXT
звіряється з цим хостом точним збігом; черга іншого хоста — `AdapterConfigError` до мережі. Пріоритет — `FIXED_METHOD_PRIORITY`:
`fetch_time` — `RECONCILE`, решта — `DATA`. Транспортні збої (таймаут, 5xx, обрив) адаптер повторює сам до
`READ_ATTEMPTS` (3) з backoff. `MalformedResponse` і невідомий `retCode` (`ExchangeOutcomeUnknown`, не
`RequestRejected`: перелік відмов є лише в приватних операцій) не повторюються. Порожній список — лише підтверджена порожня вибірка.
Заголовки `X-Bapi-Limit*` передаються в `observe`. 429, retCode `10006`, `10018` і HTTP 403 «access too frequent»
лишаються паузі лімітера (публічної черги хоста або, для IP-подій, усіх черг хоста).

Тіло читається сирими implicit-GET CCXT (`publicGetV5Market*`), не unified-методами: ціни й кількості — рядки Bybit
у `Decimal`, не `float` CCXT. Час — `int` мс UTC з поля конверта `time`.

`CcxtBybitPublicClient` (транспорт):
- статус, заголовки й тіло беруться з аргументів `handle_errors` CCXT у слот поточного виклику (`ContextVar`), а не з
  `last_*` екземпляра. Тому lock на клієнті немає: запити йдуть паралельно, порядок вирішує лише пріоритет лімітера
  (інакше `RECONCILE` стояв би у FIFO за повільним запитом даних). `aclose` чекає запитів у польоті;
- значення query кодує клієнт (`_wire_query`, percent-encoding один раз): Bybit public `sign()` CCXT шле їх у URL як є
  (`rawencode` = `unquote(urlencode(...))`). Тест `test_bybit_ccxt_client.py` закріплює це через справжній CCXT;
- транспортні збої: таймаут (CCXT `RequestTimeout` або власний `asyncio.timeout`) → `ExchangeTimeout`, інші винятки
  CCXT (`NetworkError`, `ExchangeError` з aiohttp, закритий екземпляр) → `ExchangeUnavailable`; обидва — з логом
  `bybit_transport_error` (`path`, `error_type`, без повідомлення CCXT з URL). Інший виняток (помилка в коді) летить
  як є й не повторюється як збій мережі.

- `fetch_time` — `time` конверта, звірений із `result.timeNano` (різниця ≤ 1 мс; Testnet 2026-10-29 — 0 мс на 30
  запитах). `timeSecond` не використовується.
- `fetch_candles` — лише закриті за часом відповіді з запасом остаточності: `close_time_ms + KLINE_FINALITY_MARGIN_MS
  ≤ time` (500 мс), не за локальним годинником. Свічка в межах запасу ще не віддається, і це не пропуск. Діапазон
  `[start_ms, end_ms)`: Bybit включний, тож у запит іде `end_ms - 1`, а відкриття на межі `end_ms` відсікається.
  Невирівняний `end_ms` не губить свічку, відкриту до нього: неповний слот вікна теж запитується.
  `end_ms is None` — спершу `fetch_time`, і цей час є виключною межею. Порядок за зростанням, без дублів і без
  інтерполяції. `limit` — найраніші N. Сторінка kline ≤ 1000 і від новіших до старіших, тож вікно йде від початку
  діапазону кроками не довшими за сторінку; повна сторінка, що не покриває всі слоти вікна, ділиться навпіл (інакше
  обрізання лишило б найновіші й загубило ранні). Інтервали: `1`, `5`, `15`, `30`, `60`, `120`, `240`, `360`, `720`, `D`.
- `fetch_candle_open` (T5.2) — kline з `start = end = open_time_ms`, `limit=1`; рядок саме цієї свічки → `open`
  (додатний, інакше `MalformedResponse`), рядка немає або `time` відповіді раніше за `open_time_ms` → `None`. Закритості
  не вимагає: свічка, що формується, віддається одним рядком, і її `open` дорівнює остаточному (mainnet і Testnet,
  18 з 18, `docs/bybit-assumptions.md` розділ 18). Невирівняний `open_time_ms` — `ValueError` до мережі.
- `fetch_instruments` — увесь список `linear` (невідомий символ інакше дає retCode `10001`, а не порожній список),
  далі фільтр за `symbols`. Лишаються безстрокові з `contractType` `LinearPerpetual` або `Perpetual` (приклад у доках
  ще каже `Perpetual`; Testnet — `LinearPerpetual`), у яких `symbol == base+quote` і `quote == settle` — канонічний
  `BASE/QUOTE:SETTLE`. Датовані ф'ючерси й USDC-perp (`BTCPERP`) пропускаються. `max_qty` — менше з `maxOrderQty` і
  `maxMktOrderQty`, щоб ринковий ордер вміщався в ліміт. `launchTime` (мс, рядок v5) обов'язковий: немає поля —
  `MalformedResponse`. `status` зберігається як віддала біржа (`Trading`, `PreLaunch`, `PendingOpen`, `Delivering`,
  `Closed`, `Settling`; changelog v5 2026-09-01: ордер до `Trading` не ставиться). Бракований фільтр у інструмента, який мав би увійти у
  відповідь, валить усю відповідь (`MalformedResponse`). Курсор Bybit приходить percent-encoded: адаптер декодує
  його один раз (`unquote`) у логічне значення, а клієнт кодує для URL. Розкодований курсор у URL розпадається на
  два параметри — Testnet відповідає retCode `10001` (перевірено 2026-10-29; на Testnet уже 911 linear-інструментів
  при сторінці 1000). `fundingInterval` → `funding_interval_min`: дійсне лише ціле JSON від 1 до 1440 хв; усе інше
  (немає, 0, рядок, bool, дріб) → `None` і один warning `bybit_funding_interval_unknown` на знімок (`count`, до 20
  символів). Через це поле знімок не падає: решта правил і паузи інших символів мають працювати (T2.31).
- `fetch_funding_history` — `[start_ms, end_ms)`, від старіших до новіших; від'ємна ставка допустима. Bybit віддає
  новіші спочатку і на повній сторінці (200) лишає саме їх, тож повна сторінка не вважається повною історією: вікно
  ділиться навпіл, доки сторінка не стане коротшою. Дві різні ставки на одну мітку — `MalformedResponse`.
- `fetch_ticker` (T4.1) — `/v5/market/tickers` за символом: `bid1Price`, `ask1Price`, `lastPrice`, `markPrice`,
  `fundingRate`, `nextFundingTime`; `ts_ms` — `time` відповіді (власної мітки в рядку немає). Порожня або нульова
  ціна (Bybit віддає `""` при порожній книзі), порожні чи зіпсовані ставка або час funding, `ask < bid`, не рівно один
  рядок символу — `MalformedResponse`. `fundingIntervalHour` (рядок, цілі години) → `funding_interval_min`; нерозбірне
  чи відсутнє — `None` без винятку, вхід відхиляє `RiskGate` (T2.31). Метод — лише для входу.
- `fetch_close_quote` (T4.11, рішення 0078) — той самий запит і пошук рядка (`_ticker_row`), але читає лише
  `bid1Price` і `ask1Price` → `CloseQuote`: ціна для limit IOC Emergency Stop. Порожня, відсутня, нечислова, нульова чи
  від'ємна сторона — `None` і другу не зачіпає; `ask ≥ bid`, funding, `lastPrice`, `markPrice` не перевіряються. Не
  рівно один рядок символу — `MalformedResponse`. Викликач бере сторону, у яку закриває (LONG — `bid`, SHORT — `ask`),
  а без неї ціни не вигадує: Emergency Stop відправляє market (рішення 0083).
- `fetch_risk_limit_tier1` (T4.1) — `/v5/market/risk-limit` за символом: рядок з `isLowestRisk = 1`, рівно один і з
  найменшим `riskLimitValue`; `maintenanceMargin` — частка, порожній `mmDeduction` тиру 1 — 0. Інакше —
  `MalformedResponse`. Поля обох методів звірено з mainnet і Testnet 2026-11-21 (`docs/bybit-assumptions.md`,
  розділ 16).
- `fetch_open_interest`, `fetch_premium_index`, `fetch_mark_price_candles`, `fetch_index_price_candles`,
  `fetch_long_short_ratio` (T1.9) — закриті інтервали `[start_ms, end_ms)` за зростанням, той самий запас
  остаточності, що в trade-kline. Ці методи не входять у протокол `ExchangeAdapter`: їх викликає backfill
  деривативів. Open interest і long/short мають інший код інтервалу (`1h`, не `60`) і лише `5min`/`15min`/`30min`/
  `1h`/`4h`/`1d` — інший таймфрейм це `ValueError` до мережі. Сторінка OI ≤ 200, ratio ≤ 500, kline ≤ 1000.
  Повна сторінка OI/ratio, чий найстаріший час ще пізніший за початок вікна, дочитується курсором (курсор
  percent-encoded, декодується один раз). Повтор курсора — `MalformedResponse`, понад 8 сторінок у вікні —
  `ExchangeUnavailable`. `open` premium — close попередньої години, тож може лежати поза `[low, high]`, і свічка
  віддається як є (`docs/decisions/0009-premium-open.md`). Premium зі зламаним діапазоном години (`high < low`,
  `close` поза `[low, high]`), mark/index з неузгодженим OHLC і недодатна ціна mark/index не повертаються й не
  виправляються: лог `derivative_point_rejected`, решта сторінки лишається. Нечисло, чужий
  `symbol` або `category` — `MalformedResponse` для всієї відповіді. Зберігається поле `openInterest`, не
  `singleOpenInterest`. Глибина історії — `docs/data/derivatives-history.md`.

**Запас остаточності kline** — `KLINE_FINALITY_MARGIN_MS` = 500 мс, рішення власника (T1.3, 2026-10-29). Він повністю
додається до затримки сигналу, тож має вкладатися в бюджет ТЗ §5.5 (ціль < 1 с від відкриття свічки входу, межа
`max_signal_age_ms` = 5 с). Замір на Testnet того ж дня (5 меж M1): свічка вже остаточна через 0,22–0,69 с після межі
за часом біржі. Mainnet (T3.7, 2026-11-19): 40 свічок M1 чотирьох символів, віддані одразу після запасу, не змінились
ні через 5, ні через 60 с — запасу вистачає (`docs/bybit-assumptions.md`, розділ 12). Перевірка на Testnet —
`test_kline_returned_right_after_the_finality_margin_does_not_change_later` (`-m testnet`, `slow`, до ~85 с).

## Приватний Bybit (`bybit_private.py`, `bybit_codes.py`, T3.2)

**Ключі й транспорт.** `BybitAdapter(..., credentials=BybitCredentials(api_key=SecretStr(...), api_secret=SecretStr(...)),
recv_window_ms=..., on_recv_window_rejected=...)`. Без `credentials` (у тестах — без `private_client`) будь-який
приватний метод — `AdapterConfigError` до мережі. Адаптер із ключами бере чергу лімітера свого акаунта
на приватному хості режиму (`limiter=process_limiter.for_account(account_id, host=PRIVATE_HOSTS[mode])`, T3.8,
T3.11), інакше — `AdapterConfigError` до мережі (і для черги чужого хоста). Звідки ключі (`.env`, `Settings`) і перевірка їхніх дозволів — T3.6;
до того їх передає викликач (contract-набір Testnet — з оточення, `docs/runbooks/getting-started.md`).
`CcxtBybitPrivateClient` — окремий екземпляр CCXT з ключем. Хост — за режимом, точним збігом (`bybit.PRIVATE_HOSTS`):
testnet — `api-testnet.bybit.com` (`set_sandbox_mode`), demo — `api-demo.bybit.com` (`enable_demo_trading`), live —
`api.bybit.com`; інший — `AdapterConfigError` до першого запиту. Те саме адаптер перевіряє й для готового
`private_client` (його не можна поєднувати з `credentials` чи `recv_window_ms`). Клієнт відправляє лише шляхи з
`bybit_codes.PRIVATE_ROUTES` (11 маршрутів, виведення коштів серед них немає). Підпис робить `sign()` CCXT:
`X-BAPI-SIGN` = HMAC-SHA256 від `timestamp + key + recvWindow + (query | JSON-тіло)`, `X-BAPI-RECV-WINDOW` =
`recv_window_ms` (`Settings.recv_window_ms`, `RECV_WINDOW_MS`, 5000 мс), час — локальний годинник
(`adjustForTimeDifference=False`; розбіжність стереже `ClockGuard`, T1.6). GET-значення кодує клієнт (`_wire_query`,
курсор — рівно раз; підписано те саме, що пішло в URL), POST — компактний JSON, `bool` — JSON-літерал, ціле —
лише `positionIdx` (числа — рядком без експоненти). Значення
ключів розкриваються лише при створенні CCXT; `verbose=False`, а DEBUG-записи CCXT (у них заголовки з ключем і
підписом) приватний клієнт не пише взагалі.

**Відповідь.** Кожен запит — `call` черги акаунта в групі методу (таблиця нижче), заголовки — в `observe`, 429 /
`10006` — пауза звірки і даних черги цього акаунта (`PROTECTION` її не чекає, T4.8, рішення 0042); HTTP 403 «access too frequent» і `retCode 10018` — пауза всіх черг його хоста, включно із захистом
(T3.11). Далі: HTTP 5xx — `ExchangeUnavailable`;
401 і інший 403 — `ExchangeAuthError`; 404 — `AdapterConfigError`; інший не-200 — `ExchangeOutcomeUnknown`;
`retCode ≠ 0` — `bybit_codes.error_for(операція, код, ...)` і лог `bybit_private_error` (шлях, операція, код, тип
винятку; без тіла запиту). Читання: ліміт повторює лімітер (`retry=True`), транспортний збій і `ExchangeUnavailable` —
адаптер до `read_attempts` з backoff. Запис транспортно не повторюється (`_private_write`): повтор — рішення машини
станів або викликача.

Коди (`bybit_codes.error_for`, allowlist за документацією v5 від 2026-11-10; `110120`, `110121` — від 2026-12-28):

| `retCode` | Операція | Результат |
| --- | --- | --- |
| `10001` | будь-яка | `RequestRejected` (`place` — `OrderRejected`) |
| `10027`, `10029`, `30208`, `30209`, `110003`, `110017`, `110020`, `110094`, `110120`, `110121` | `place` | `OrderRejected` |
| `110004`, `110007`, `110012` | `place` | `InsufficientMargin` |
| `110072` | `place` | `DuplicateClientOrderId` (ордер з цим id уже є — не відмова) |
| `110001`, `110008`, `110010` | `cancel` | `OrderNotActive` |
| `110013` | `leverage` | `RequestRejected` |
| `110043` | `leverage` | успіх («не змінено») |
| `110073`, `3400045` | `margin` | `RequestRejected` |
| `10003`, `10004`, `10005`, `10010` | будь-яка | `ExchangeAuthError` без `retMsg` (на невірний підпис Bybit може повернути рядок підпису з ключем) |
| `10017` | будь-яка | `AdapterConfigError` |
| `10006` | будь-яка | `RateLimited` (зазвичай раніше його перехоплює лімітер) |
| `10000`, `10016`, `110079`, `-1`, `429` | будь-яка | `ExchangeUnavailable`: читання повторюється, результат запису невідомий |
| `10002` | будь-яка | `ExchangeOutcomeUnknown` + колбек `on_recv_window_rejected` (`ClockGuard.request_recheck`) |
| інший | будь-яка | `ExchangeOutcomeUnknown` |

У тексті будь-якого винятку `origin_string[...]` з `retMsg` замінюється на `origin_string[***]`. Збій колбека
`on_recv_window_rejected` лише пишеться в лог (`bybit_recv_window_callback_failed`) і не підміняє помилку
запиту. Статуси ордера: `New` і `Created` → `NEW`; `PartiallyFilled`, `Untriggered`, `Triggered`, `Filled`,
`Rejected`, `Deactivated` — однойменні; `Cancelled` і `PartiallyFilledCanceled` → `CANCELED` (у деривативах
`Cancelled` буває з `cumExecQty > 0`); інший → `UNKNOWN`. `execType`: `Trade`, `AdlTrade`, `BustTrade`, `Delivery` —
fill; `Funding` — пропуск (funding — з журналу транзакцій у `ledger`, T3.4); інший — `MalformedResponse` для всієї
відповіді. Тип журналу транзакцій (`bybit_codes.transaction_kind`, allowlist): `TRADE`, `LIQUIDATION`, `ADL` →
`TRADE`; `SETTLEMENT` → `FUNDING`; `TRANSFER_IN`/`_OUT`, `BONUS`, `BONUS_RECOLLECT`, `BONUS_TRANSFER_IN`/`_OUT`,
`AIRDROP` → `TRANSFER`; `FEE_REFUND` → `FEE_REFUND`; інший (`DELIVERY`, `INTEREST`, конвертації…) — `MalformedResponse`.

| Метод | Ендпоінти → група лімітера | Поведінка |
| --- | --- | --- |
| `fetch_balance` | `account/wallet-balance` (`UNIFIED`, `USDT`) → `WALLET_BALANCE` | доступна маржа = `walletBalance − totalPositionIM − totalOrderIM − locked − bonus` (`availableToWithdraw` застарів) |
| `fetch_positions` | `account/info` → `ACCOUNT_INFO`; `position/list` → `POSITION_LIST` | режим маржі — акаунта (UTA); по запиту на символ або `settleCoin=USDT` з курсором; `positionIdx ≠ 0` → `AdapterConfigError`; нульові пропускаються; SL/TP `""`/`"0"` → `None` |
| `fetch_open_orders` | `order/realtime` (`openOnly=0`, `limit=50`) → `ORDER_REALTIME` | символ або `settleCoin`, курсор |
| `fetch_order_by_client_id` | `order/realtime` → `ORDER_REALTIME`, потім `order/history` → `ORDER_HISTORY` | за `orderLinkId` realtime ігнорує `openOnly` і бачить активні та останні 500 закритих; `None` лише коли обидва відповіли без збігу; два рядки з одним `orderLinkId` — `MalformedResponse`. Кеш закритих очищається після рестарту сервісу Bybit, а history «може запізнюватися», тож `None` одразу після відправки — не доказ (T3.3) |
| `fetch_executions` | `execution/list` (`limit=100`) → `EXECUTION_LIST` | вікна ≤ 7 діб (`endTime` = кінець вікна − 1), курсор; дубль `execId` — один fill, той самий `execId` з іншим змістом — `MalformedResponse`; за зростанням. `end_ms=None` — межа «локальне зараз + 5 с» (годинник може відставати від біржі), останнє вікно без `endTime` |
| `fetch_transactions` | `account/transaction-log` (`accountType=UNIFIED`, `currency=USDT`, без `category`, `limit=50`) → `TRANSACTION_LOG` | вікна ≤ 7 діб, `endTime` — **завжди** (лише зі `startTime` журнал віддає 24 год; відкритий кінець — «локальне зараз + 5 с»); без `category`, бо перекази й бонуси не `linear`; `TRADE`/`SETTLEMENT` не лінійних контрактів → `TRANSFER` без символу (рух USDT поза перпетуалами бота); ключ `type:id:tradeId` (у документації той самий `id` у записів різних типів); валюта не USDT, невідомий тип, нерозбірне число — `MalformedResponse`; той самий ключ з іншим змістом — `MalformedResponse` |
| `verify_account_config(symbols)` | `account/info`, `position/list` (пріоритет `RECONCILE`); лише Demo зі статусом 3 — ще `wallet-balance?accountType=CONTRACT` → `WALLET_BALANCE` | `unifiedMarginStatus` 5 або 6 (UTA 2.0), `marginMode = ISOLATED_MARGIN`, `positionIdx = 0` у кожному рядку символу; інакше `AdapterConfigError`; нічого не перемикає. Demo, статус 3: приймається, лише якщо `CONTRACT` відхилено точно як в UTA 2.0 (`10001` і рівно «accountType only support UNIFIED[.]», лог `bybit_demo_uta_status_by_behaviour`); успіх проби чи інша відмова — `AdapterConfigError` з відповіддю біржі в тексті, збій — виняток біржі; будь-який виняток — боти акаунта не стартують (рішення 0033) |

| Метод запису | Ендпоінт → група, повтор лімітером | Поведінка |
| --- | --- | --- |
| `place_order` | `order/create` → `ORDER_CREATE`, `retry=False` | `positionIdx=0`, `orderLinkId`, `reduceOnly` явно; LIMIT — `price` і `timeInForce` (без TIF — `GTC`), MARKET — без них; SL/TP входу — `tpslMode=Full`, `slTriggerBy`/`tpTriggerBy` з запиту (SL — mark, TP — last), `sl/tpOrderType=Market`; числа — рядком без експоненти; відповідь без нашого `orderLinkId` чи `orderId` — `MalformedResponse` |
| `cancel_order` | `order/cancel` → `ORDER_CANCEL`, `retry=False` | рівно один з `orderLinkId` / `orderId` (інакше `ValueError` до мережі); відповідь про інший ордер — `MalformedResponse` |
| `set_leverage` | `position/set-leverage` → `SET_LEVERAGE`, `retry=True` | `buyLeverage = sellLeverage` (one-way); `110043` — успіх |
| `set_margin_mode` | `account/info` → `ACCOUNT_INFO`, потім `account/set-margin-mode` → `SET_MARGIN_MODE`, `retry=True` | на UTA — на весь акаунт; лише `ISOLATED` (`CROSS` — `AdapterConfigError` до мережі); уже такий — без запису; причини відмови `result.reasons[]` — у тексті `RequestRejected`; успіх з непорожніми `reasons` — `MalformedResponse` |
| `set_position_protection` | `position/list` → `POSITION_LIST`, потім `position/trading-stop` → `TRADING_STOP`, пріоритет `PROTECTION`, `retry=True` | спершу читання позиції: ті самі SL і TP (TP не заданий — не порівнюється й не передається) — успіх без запису; немає позиції — `RequestRejected("ZERO_POSITION")`, інша сторона — `RequestRejected("POSITION_SIDE_MISMATCH")`; запис — `tpslMode=Full`, `positionIdx=0` |

Жоден запис адаптер не повторює після таймауту, обриву чи збою сервера; `place_order` і `cancel_order` — ще й після
ліміту. Тип тригера SL у `position/list` не видно, тож ідемпотентність `set_position_protection` порівнює лише ціни.

Курсор пагінації — не більше `_PRIVATE_PAGE_CAP` (200) сторінок, далі `MalformedResponse`. Групу `ACCOUNT_INFO`
(5/s) додано консервативно: ліміту `/v5/account/info` у таблиці Bybit не знайдено. Так само `TRANSACTION_LOG`
(10/s; CCXT 4.5.91 рахує 30/s).

**Перевірено в T3.7** (2026-11-19, `docs/bybit-assumptions.md`): формула доступної маржі збігається з полями
`wallet-balance`; `order/realtime` без `orderFilter` бачить умовні ордери; `endTime` у `execution/list` включний;
`feeCurrency` linear — `USDT`; ліміти `ACCOUNT_INFO` 50/s і `TRANSACTION_LOG` 25/s (документація; групи лімітера
нижчі); `110072` — і для закритого ордера; `10002` — шлюз, ордер не створено (код лишається невизначеністю);
`trading-stop` з тим самим SL — `retCode 0`, поле тригера без значення біржа скидає на `LastPrice` (адаптер передає
його завжди); `set-margin-mode` тим самим режимом — `retCode 0`. Журнал: затримка Testnet < 1 с, Demo до ~10 с;
`cashBalance` = `walletBalance`, коли журнал наздогнав; `execution/list` на Demo — 5–9 с. Funding (Testnet
2026-11-20): `SETTLEMENT` з `transactionTime` = межі funding, у журналі за ≤ 7 с; `funding` зі знаком акаунта
(LONG при додатній ставці — «−»), `change` = `funding`, `fee` 0, 8 знаків; `feeRate` запису — ставка, округлена до
6 знаків (funding не перераховується). Інтервал funding — з інструмента: Testnet `ETHUSDT` 2 год, на mainnet є
4 год і 1 год (`docs/bybit-assumptions.md`, розділ 13).
**TODO(verify-bybit)**: поля `LIQUIDATION`/`ADL` — T7.1; бонуси в `equity` і `change` — T7.2; скільки закритий
ордер видно в realtime — T7.2.

**Перевірено на Bybit Testnet** (2026-11-11, `test_bybit_testnet_contract.py`, два прогони — 14 пройдено, приватний
потік — очікувана відмова до T3.5): підпис і автентифікація; акаунт UTA 2.0 (`unifiedMarginStatus` 5), перемикання
`REGULAR_MARGIN` → `ISOLATED_MARGIN` через `set-margin-mode` і повтор без запису; one-way (`positionIdx` 0, нульова
позиція — `side=""`, `size="0"`); гаманець має всі поля формули доступної маржі, `availableToWithdraw` — порожній;
`/v5/account/info` відповідає **без** `time` і `retExtInfo` (тому `time` у приватних відповідях необов'язковий);
далекий LIMIT і скасування за обома id; дубль `orderLinkId` активного ордера — `110072` → `DuplicateClientOrderId`;
невідомий `orderLinkId` — `None` після realtime і history; MARKET-вхід з SL/TP `Full` — `Filled` одразу, SL/TP на
позиції; `trading-stop` підтягує SL, повтор — без запису; те саме плече — успіх; reduceOnly-вихід; обидва виконання в
`execution/list` (останнє вікно лише зі `startTime`). Після набору — 0 ордерів і 0 позицій.
2026-11-17 (T3.4, `-k "round_trip or fetch_transactions"`, 2 пройдено): `account/transaction-log` з
`accountType=UNIFIED&currency=USDT` без `category` відповідає без `category` у `result`; кожне виконання циклу позиції
має запис `TRADE` з `tradeId` = `execId` і тією самою комісією; за 7 діб — лише відомі типи, ключі `type:id:tradeId`
унікальні. Другий прогін того ж дня (після рев'ю): `change` = `cashFlow + funding − fee` у записах виконань; одразу
після циклу позиції `walletBalance` = `cashBalance` останнього запису журналу; `endTime` «зараз + 5 с» приймається, а
відкритий кінець з початком 7 діб тому бачить усі записи явного діапазону. Повний набір (15 пройдено, приватний потік
— `xfail` до T3.5): приріст `walletBalance` за цикл позиції **точно** дорівнює сумі `change` записів циклу.

## Приватний WebSocket (`bybit_private_ws.py`, T3.5, ТЗ §11.2)

`BybitAdapter.subscribe_private_stream()` — нове з'єднання на кожен виклик: спершу `/v5/account/info` (пріоритет
`RECONCILE`, режим маржі для подій позиції), далі `BybitPrivateStream.open()`. Адаптер з `credentials` створює потік
сам (`ws_stale_ms` = `Settings.ws_stale_s` × 1000); `private_stream` — готовий потік для тестів (без `credentials` і
`ws_stale_ms`, лише того самого режиму). Без ключа — `AdapterConfigError` на першій ітерації, до мережі; збій біржі
на читанні акаунта — `PrivateStreamLost`.

| Крок | Що відбувається | Збій |
| --- | --- | --- |
| підключення | `PRIVATE_WS_URLS[mode]` (testnet `stream-testnet`, demo `stream-demo`, live `stream`), aiohttp, відкриття ≤ 15 с | `PrivateStreamLost` |
| auth | `{"op":"auth","args":[key, expires, hex HMAC-SHA256("GET/realtime{expires}")]}`, `expires` = зараз + 10 с | відмова / немає відповіді за 10 с — `PrivateStreamLost`, лог `private_stream_handshake_rejected` (ключ вирізано) |
| підписка | `order.linear`, `execution.linear`, `position.linear`, `wallet` одним запитом | те саме |
| `StreamConnected` | `connected_at_ms` — момент підтвердження підписок; події до нього — одразу після | — |
| події | order → `OrderUpdate`, execution → `FillUpdate` (funding пропускається — він у журналі транзакцій), position → `PositionUpdate` (розмір 0 — `position=None`; ціна — `entryPrice`; час — `updatedTime` або `creationTime` кадру), wallet → `BalanceUpdate` | зламаний кадр нашої теми (JSON, поле, `category` ≠ `linear`) — `PrivateStreamLost` («unreadable», лог error): fail-closed, звірка дозавантажить; hedge mode — `AdapterConfigError`; чужа тема і службові кадри — пропуск |
| ping / «тиша» | ping кожні `min(20 с, ws_stale_s / 2)`; будь-який кадр скидає таймер | жодного кадру довше `ws_stale_s` — `PrivateStreamLost` («stale») |
| закриття | `aclose()` генератора закриває сокет і зупиняє сторожа | — |

Ключі розкриваються лише для підпису й кадру auth: ні в логи, ні в винятки, ні в `repr` (тест). Реконект і backoff —
супервізор акаунта (`app/reconcile/stream.py`, T3.5). **Перевірено на Bybit Testnet** (2026-11-18, контракт
`-k private_stream`, 3 пройдено; кадри — лише набори ключів): поля відповідей auth/subscribe (`success`, `ret_msg`,
`conn_id`, `req_id`), кадр теми (`id`, `topic`, `creationTime` ціле, `data`), `category = "linear"` у рядках
order/execution/position (у wallet — немає), `entryPrice` і `updatedTime` у позиції; після набору — 0 ордерів і 0
позицій. T3.7 (2026-11-19): pong — `{"op": "pong", "req_id", "args", "conn_id"}` без `success`; формат Demo той
самий; кадр `wallet` несе лише змінені монети; `execution` приходить разом з `order` (order — ордер + TP + SL).

## Публічний WebSocket свічок (`bybit_public_ws.py`, T5.2, ТЗ §5.5)

`BybitAdapter.subscribe_kline_stream(symbol=, timeframe=)` — нове з'єднання на кожен виклик, без ключа:
`BybitKlineStream.open()`. Адаптер створює потік сам на хості свого режиму (`PUBLIC_WS_URLS`: Demo і Live — mainnet,
Testnet — testnet) з тим самим `ws_stale_ms`, що й приватний; `kline_stream` — готовий потік для тестів (без
`ws_stale_ms`, лише того самого режиму). `aclose()` адаптера закриває і транспорт цього потоку.

| Крок | Що відбувається | Збій |
| --- | --- | --- |
| підключення | `PUBLIC_WS_URLS[mode]`, aiohttp, відкриття ≤ 15 с | `PublicStreamLost` («connect failed») |
| підписка | `{"req_id": тема, "op": "subscribe", "args": [тема]}`, тема `kline.{interval}.{SYMBOL}` (інтервал — той самий код, що REST) | відмова — `PublicStreamLost`, лог `kline_stream_subscribe_rejected`; немає відповіді за 10 с — «subscribe timeout» |
| `KlineStreamConnected` | `connected_at_ms` — момент підтвердження підписки; оновлення до нього — одразу після | — |
| оновлення | рядок `data` → `KlineUpdate`: `start` → `open_time_ms`, `end` має дорівнювати `start + tf − 1`, `interval` — темі, OHLCV — рядки `Decimal`, `confirm` — bool, `timestamp` → `exchange_ts_ms` (мс — число або рядок цифр) | зламаний кадр нашої теми — `PublicStreamLost` («unreadable», лог error): загублений мовчки `confirm` став би «тишею»; чужа тема і службові кадри — пропуск |
| ping / «тиша» | ping `{"op":"ping"}` кожні `min(20 с, ws_stale_s / 2)`; будь-який кадр скидає таймер | жодного кадру довше `ws_stale_s` — `PublicStreamLost` («stale») |
| закриття | `aclose()` генератора закриває сокет і зупиняє сторожа | — |

Реконект із backoff і jitter, REST-резерв закриття свічки й зведення двох каналів — споживач
`app/trading/candle_feed.py` (`app/trading/README.md`), як супервізор приватного потоку. Протокол перевірено на mainnet
і Testnet (T5.2 1/5, `docs/bybit-assumptions.md` розділ 17: `confirm` = REST; 2/5, розділ 18: наскрізний прогін
`CandleFeed`).

## Архів угод (`trade_archive.py`, T2.26, рішення 0060)

`https://public.bybit.com/trading/<SYMBOL>/<SYMBOL><YYYY-MM-DD>.csv.gz` — файл доби UTC з усіма угодами (роздає
CloudFront/S3, не `api.bybit.com`). Ключів немає, лише GET. `BybitAdapter.open_trade_archive_day(symbol=, day_ms=)`
(не в протоколі `ExchangeAdapter`, як методи деривативів) бере канонічний символ і повертає async context manager з
ітератором сирих байтів; клієнт `TradeArchiveClient` створюється ліниво і закривається в `aclose` адаптера. Лише з
`PublicRateLimiter` хоста `MAINNET` (воркер, `open_worker_market`), інакше `AdapterConfigError` до мережі.

Один файл — один токен черги (пріоритет `DATA`, група `MARKET`, `retry=True`); тіло читається вже поза токеном.
Власного ліміту архіву Bybit не публікує — токен на файл консервативний і не дає архіву забрати частку REST того
самого процесу. 200 — тіло; 404 — `ArchiveDayMissing` (доби ще немає чи символ не торгувався, повтор нічого не
змінить); 429 — `RateLimited` (пауза черги, повтор лімітера); інше — `ExchangeUnavailable`; таймаут з'єднання 30 с,
тиша між шматками понад 60 с — `ExchangeTimeout`. Автодекомпресію aiohttp вимкнено (`Accept-Encoding: identity`):
файл — gzip сам, його розбирає `app/data/order_flow.py`. Тести — локальний сервер на `127.0.0.1`
(`tests/exchange/test_trade_archive.py`), без мережі.

## Публічний потік ліквідацій (`liquidations.py`, T1.10)

Окремо від CCXT: тема `allLiquidation.{symbol}` на `wss://stream.bybit.com/v5/public/linear` (demo і live — той самий
публічний mainnet; testnet — `wss://stream-testnet.bybit.com/v5/public/linear`). Ключів немає. `category=linear` сидить
у шляху. Формат звірено з документацією v5 2026-10-30, відповіді на підписку й ping — на публічному mainnet того ж дня
(`docs/data/liquidations.md`).

Кожен символ — окремий запит `subscribe` з `req_id` = темою: mainnet відхиляє спільний запит цілком, якщо хоч одна
тема невідома (`success: false`, без `failTopics`). Відповідь прив'язується до символу за `req_id`
(`LiquidationMessage.symbol`, `detail` — обрізаний `ret_msg`); відповідь без нашого `req_id` — `ignore`. Відхилений
символ — `liquidation_topic_rejected` (error), решта працює; відхилено всі — `ExchangeUnavailable`.

`parse_liquidation_message` не довіряє числу там, де Bybit обіцяє рядок: `v` і `p` — додатні скінченні десяткові рядки,
`T`/`ts` — невід'ємне ціле в межах 53 біт або рядок із цифр. `Buy` — ліквідація long, `Sell` — short (сторона позиції).
`type = snapshot` — пачка нових подій, не знімок історії і не повтор при підписці. Чужий символ — `ignore`. Зламаний
кадр нашої теми — `unusable`: годину з ним нулем не записують. Порожня `data` — валідна пачка без подій.

`read_liquidation_session` тримає читання і нагляд окремими задачами. Ping — JSON `{"op":"ping"}` кожні
`PING_INTERVAL_MS` (20 с). `receive()` без таймауту: у aiohttp 3.14 таймаут `receive` ставить abnormal closure і ламає
сокет. Тиша понад `STALE_AFTER_MS` (60 с), відповіді не на всі підписки за `SUBSCRIBE_TIMEOUT_MS` (10 с,
`liquidation_subscribe_timeout` з `awaiting`), відхилені всі теми і обрив — `ExchangeUnavailable`. `stop` завершує
сесію без винятку одразу, не чекаючи кадру: після `stop` ping не йде, тож у тихому потоці кадру може не бути
хвилинами. `on_progress` — синхронний сигнал після кожного кадру: БД пише окрема задача колектора, читання її не чекає.
`AiohttpLiquidationConnector` обмежує відкриття з'єднання `HANDSHAKE_TIMEOUT_S` (15 с): `ClientTimeout` сесії не
покриває відповідь на upgrade. Агрегація і процес — `app/data/liquidations.py` і `app/data/collector.py`.

## Rate limiter (`rate_limit.py`, ТЗ §6.5)

Один `RateLimiter` на процес; запити йдуть лише через дескриптори черг із явним хостом Bybit (`BybitHost`, T3.11).
Публічні методи `BybitAdapter` — через `call` публічної черги хоста: `limiter.for_public(host)` → `PublicRateLimiter`
(група `MARKET`, `retry=True`; `api.bybit.com` або `api-testnet.bybit.com`, черги `api-demo` немає — дані Demo з
mainnet). Приватні (T3.2) — теж через `call`, у групі свого ендпоінта (розділ «Приватний Bybit»), але лише в черзі
свого акаунта: `limiter.for_account(account_id, host=...)` → `AccountRateLimiter` (T3.8, рішення 0034).
`RateLimiter.from_settings(settings, role=...)` бере частку з `Settings`, а роль — від точки входу процесу
(`python -m app` — `TRADING`, воркер — `WORKER`, колектор — `COLLECTOR`). З `.env` роль не читається: файл спільний
для трьох процесів, і роль звідти дала б воркеру частку торгового (сума часток понад 100% — бан IP).

- **Віконний token bucket.** Витрачена вага зайнята до `ts + window_ms`, тож у будь-якому вікні місткість не
  перевищується. Так реалізовано token bucket ТЗ §6.5 під ковзне вікно Bybit: плавне поповнення дало б майже
  подвійний сплеск на межі вікна.
- **IP спільний.** Місткість процесу — `IP_REQUESTS * share_pct // 100` (за замовчуванням 50/30/20). Сума
  часток у `Settings` — рівно 100, тож сума `floor` не перевищує ліміт IP. Приватні UID-групи на частку не
  діляться і доступні лише ролі `trading` (ключі є лише в торговому процесі). `MARKET` для воркера і колектора
  дозволений.
- **Пріоритети** `PROTECTION` > `RECONCILE` > `DATA` (ранг — `_PRIORITY_RANK`). Захист забирає наступний вільний
  слот попереду вже поставлених даних і звірки. Якщо не-захисний запит чекає довше за `STARVATION_MS`, найстаріший
  такий отримує слот попереду вищого не-захисного. `DATA` захист не обганяє. Однаковий пріоритет — FIFO.
- **Заголовки** `X-Bapi-Limit`, `X-Bapi-Limit-Status`, `X-Bapi-Limit-Reset-Timestamp` лише стискають групу
  того акаунта, якому прийшла відповідь (`observe`). Публічні market-ендпоінти в таблиці UID відсутні: `MARKET` спершу лише IP, окремий bucket
  з'являється ліниво після перших заголовків. При нульовому залишку група чекає reset, але не довше за своє вікно
  (UID — 1 с): reset — час біржі, і зсув годинника чи сміття в заголовку інакше заморозили б SL у `TRADING_STOP`.
  Reset далі за вікно пишеться в лог як `rate_limit_reset_beyond_window`.
- **429, retCode `10006`, HTTP 403 «access too frequent», retCode `10018`** (`limit_breach_from_response`): 429 і
  `10006` ставлять на паузу чергу свого акаунта (публічного запиту — публічну чергу свого хоста). `PROTECTION`
  черги акаунта цю паузу не чекає (T4.8, рішення 0042, ТЗ §9.2): інакше SL і закриття стоять довше за
  `protection_timeout_s`. Воно й далі чекає вікно UID-групи, IP-вікно частки і паузу хоста. Звірка і дані акаунта
  паузу чекають. IP-бан (`ip_ban`) і `10018` «Exceeded the IP Rate Limit» (`ip_limit`) — усі черги свого
  хоста, включно із захистом (сходинка хоста; 403 з 10018 — бан). Backoff експоненційний із jitter; підлога — `retry_after_ms`, для
  IP-бану ще `IP_BAN_MS` (для `10018` — ні, рішення власника T3.11). І підлога, і сходинка не довші за `BACKOFF_CAP_MS`. Сходинка росте раз на епізод паузи:
  пачка 429 (10018), що прийшла, поки черга (хост) уже стоїть, її не розганяє; успішна відповідь скидає сходинку
  черги лише поза паузою черги (успіх `PROTECTION`, що пройшов повз паузу акаунта, її не скидає — рішення 0042),
  а сходинку хоста — лише поза паузою хоста і для запиту, виданого після початку епізоду (нижче). `call(..., retry=True)` повторює до `MAX_ATTEMPTS`.
  `place_order` і `cancel_order`
  (`NON_RETRYABLE_METHODS`) передають `retry=False`: одна спроба, пауза черги, `RateLimited` не є відмовою.
  Інші винятки backoff не чіпають. Якщо лімітер закрили, поки запит був у мережі, викликач отримує саме
  `RateLimited` без повтору (`penalize` на закритому лімітері нічого не робить). `RateLimiterError` означає лише
  «запит не відправлявся».
- Вага HTTP для IP завжди 1. `weight` (1…`MAX_WEIGHT`) списується лише з UID-групи (batch Bybit — кількість
  ордерів). Якщо IP-вікно процесу не менше за `IP_RESERVE_MIN_CAPACITY`, не-захисні запити лишають
  `ceiling // IP_RESERVE_DIVISOR` слотів (щонайменше один) під `PROTECTION`. Заголовок, що знизив стелю групи,
  не піднімає її назад до рестарту процесу. Час вікон і пауз — `monotonic_ms()` (`app.core.clock`).
- **Черга на акаунт** (T3.8, ТЗ §6.5, §8.1, `docs/decisions/0034-rate-limit-per-account.md`).
  `for_account(account_id, host=PRIVATE_HOSTS[mode])` (UUID `exchange_accounts.id`, лише роль `trading`; акаунт
  прив'язаний до одного хоста, інший — `ValueError`) повертає `AccountRateLimiter` з тим самим інтерфейсом (`acquire`,
  `call`, `observe`, а також `penalize`/`note_success` з необов'язковою `group`; маршрут черги завжди вирішує група).
  Своє в кожного акаунта: UID-групи (і їхнє стискання заголовками),
  пауза на 429 / `10006` (її не чекає `PROTECTION` цього акаунта, рішення 0042), сходинка backoff і її скидання успіхом. Спільне для процесу: IP-вікно частки, резерв під
  `PROTECTION`, відбір за пріоритетом серед усіх черг (`PROTECTION` акаунта B обганяє `DATA` акаунта A). `MARKET` і з
  черги акаунта йде в публічну чергу хоста `PUBLIC_HOST_FOR[host]` (публічні ендпоінти Bybit рахуються на IP; дані
  Demo — з mainnet): її 429 SL акаунтів не зупиняє, а пауза акаунта не зупиняє його публічні дані. Стан черги живе в
  `RateLimiter`, тож два `AccountRateLimiter` одного `account_id` — одна черга; окремого `aclose` у черги акаунта
  немає. Приватна група в публічній черзі (`PublicRateLimiter.acquire/observe`) — `ValueError`; `BybitAdapter` із ключами
  (`credentials` чи `private_client`) без `AccountRateLimiter` — `AdapterConfigError` до мережі. Торговий процес
  створює один лімітер на всю роботу (`app/__main__.py`), стартова перевірка ключів бере чергу кожного акаунта
  (`accounts.bybit_source_factory`).
- **Область IP за хостом Bybit** (T3.11, рішення 0034, «Доповнення T3.11»). Кожна черга знає свій хост:
  `api.bybit.com` (приватний Live, публічні дані Demo і Live), `api-testnet.bybit.com` (приватний і публічний
  Testnet), `api-demo.bybit.com` (приватний Demo). Пауза IP-бану й `10018` — `_HostState` хоста: бан від Testnet чи
  Demo не зупиняє SL Live, бан mainnet зупиняє Live і публічні дані Demo/Live, але не приватний `api-demo`.
  IP-вікно частки процесу — одне на всі хости. Документація v5 називає IP-ліміт лише для `api.bybit.com` і
  регіональних хостів; чи ділять `api-demo` / `api-testnet` лічильник з mainnet, без навмисного бану не перевірити.
  Якщо ділять, кожен хост після бану сам отримає 403 на першому запиті й стане на паузу.
  Сходинку IP-подій хоста скидає лише успіх запиту, виданого після початку останнього епізоду, і лише поза паузою
  хоста (відповідь, що була в польоті до 10018, — ні). Підлога паузи IP-події — лише `Retry-After`: адаптер не
  бере для неї `X-Bapi-Limit-Reset-Timestamp` (reset UID-ліміту ендпоінта). Мережеві тести й експерименти мають
  власні лімітери поза частками: поки працює Live, з того самого IP їх не запускати (рішення 0034).

Числа лімітів, вікон, backoff і часток — константи `rate_limit.py` (єдине джерело; тест
`test_documented_bybit_limits_are_the_single_source` фіксує їх). Звірені з документацією Bybit v5 2026-10-29.

Групи публічних методів уже в `bybit.py`: `fetch_time`, `fetch_instruments`, `fetch_candles`, `fetch_funding_history`,
`fetch_open_interest`, `fetch_premium_index`, `fetch_mark_price_candles`, `fetch_index_price_candles`,
`fetch_long_short_ratio`, `fetch_ticker`, `fetch_close_quote`, `fetch_risk_limit_tier1` → `MARKET`. Приватні методи (читання й запис) — таблиці в розділі «Приватний Bybit».

## `FakeExchangeAdapter` (лише тести)

Детермінований in-memory симулятор, без мережі й `sleep`; час — `app.core.clock` (у тестах `FakeClock`) плюс
`server_time_offset_ms`. Тест `tests/exchange/test_no_fake_in_production.py` гарантує, що жоден модуль `app/**` його
не імпортує.

- Ринок: `add_instrument(instrument, last_price=..., mark_price=...)`, `update_instrument`, `add_candles`,
  `add_funding_rates`, `set_price(symbol, last=..., mark=...)` (перевіряє тригери SL/TP), `set_quote(symbol, bid=...,
  ask=..., funding_rate=...)` і `set_risk_limit(tier)` для `fetch_ticker` / `fetch_risk_limit_tier1` (T4.1; без них
  bid = ask = last, funding 0, тир 1 — `DEFAULT_RISK_LIMIT_VALUE` / `DEFAULT_MAINTENANCE_MARGIN_RATE`, deduction 0);
  інтервал funding тікера — той, що в інструмента, `set_ticker_funding_interval(symbol, minutes | None)` підміняє (T2.31).
  `set_empty_book_sides(symbol, bid=..., ask=...)` — порожні сторони книги: `None` у `fetch_close_quote`,
  `MalformedResponse` у `fetch_ticker` (T4.11). Сирі рядки Bybit поверх фейка — `tests/exchange/raw_quotes.py`.
- Виконання: MARKET і маркетабельний LIMIT — одразу за last (тейкер); немаркетабельний LIMIT GTC стоїть до
  `fill_order(...)` (мейкер) або скасування, немаркетабельний IOC/FOK — `CANCELED`. Свічки — лише закриті за часом
  біржі (`now_ms() + server_time_offset_ms`). Фільтри інструмента, SL/TP відносно ціни, спрощена маржа → `OrderRejected`/`InsufficientMargin`;
  дубль id → `DuplicateClientOrderId`; reduceOnly без позиції → відмова; більший за позицію, що виконується одразу, —
  `qty` ордера урізається до позиції, `FILLED` (як Bybit, рішення 0035); LIMIT, що стоїть, — виконання не більше позиції.
  One-way неттінг: середня ціна, реалізований PnL і комісії в wallet balance.
- Журнал транзакцій (`fetch_transactions`): кожен fill — `TRADE` (комісія, реалізований PnL, `exec_id` fill);
  `transfer(amount)` — переказ на рахунок (> 0) чи з рахунку (< 0), `settle_funding(symbol, amount)` — funding
  («+» отримано); обидва змінюють гаманець. Сума `change` журналу = зміна гаманця, `cash_balance` — гаманець після
  запису. `hold_journal()` / `release_journal()` — журнал відстає від балансу (записи видно лише після release).
- Нативні SL/TP вхідного ордера переходять на позицію і, як на Bybit, видні умовними ордерами біржі
  (`client_order_id=None`, `StopOrderType`, `qty` = позиція, `UNTRIGGERED`) у `fetch_open_orders` і в потоці; зміна
  SL/TP чи розміру позиції — той самий ордер з новими полями; закриття позиції — `DEACTIVATED`,
  `clear_position_protection` — `CANCELED`. Спрацювання — сам умовний ордер `TRIGGERED → FILLED`, обидва одразу — SL
  (рішення 0035).
- Збої: `fail_next(method, Fault.timeout(applied=True), times=n)` тощо — `applied=True` означає «виконано, але
  відповідь втрачено»; `Fault.config_error()` — `AdapterConfigError`; зовнішній ордер можна створити й зі статусом
  `UNKNOWN` (`place_external_order(..., status=...)`); `partial_fill_next(*chunks)`; WS — `ws_drop_next`, `ws_duplicate_next`, `ws_disconnect`;
  публічний потік свічок (T5.2) — `push_kline(candle, confirm=)` (лише підписникам символу й таймфрейму; у REST-історію
  не додає), `kline_drop_next`, `kline_duplicate_next`, `kline_disconnect` (`PublicStreamLost`), `kline_subscribers`;
  збій підписки — `fail_next("subscribe_kline_stream", …)`; `fetch_candle_open` віддає `open` свічки з `add_candles`,
  щойно вона почалась за часом біржі (свічку, що формується, `fetch_candles` не віддає);
  зовнішні дії — `place_external_order`, `open_external_position`, `close_position_externally`,
  `clear_position_protection`.
- Огляд: `calls` / `calls_to(method)` (включно з невдалими викликами) зберігають `priority` (`None` лише в
  `subscribe_private_stream` і `subscribe_kline_stream`; в `args` пріоритет не дублюється), `all_orders()`, `stream_subscribers`,
  `pending_stream_events()`. Фейк лімітер не викликає.
- Id виконання (`exec_id`) глобально унікальний, як `execId` Bybit: `fake-exec-<сіль екземпляра>-<номер>` — тести з
  кількома Fake на одній БД не стикаються на `fills.exec_id UNIQUE`.
- Відмінності від Bybit, про які треба пам'ятати в тестах торгового ядра: `set_margin_mode` у фейка — на символ,
  приймає `CROSS` і з відкритою позицією відмовляє `POSITION_EXISTS`; Bybit (UTA) — на весь акаунт, `CROSS` —
  `AdapterConfigError`. Коди `ZERO_POSITION_CODE` / `POSITION_SIDE_MISMATCH_CODE` (`errors.py`) — однакові.

## Кеш інструментів і округлення (T1.7, ТЗ §8.3, §15)

`InstrumentCache.refresh(reason=)` пише знімок `fetch_instruments` у `instruments`. Мережа — поза транзакцією.
Один `(exchange, mode)` оновлюється по черзі сесійним `pg_advisory_lock` (не lock торгового процесу). Транзакція
lock-а комітиться до мережі, а з'єднання лишається відкритим на час читання — інакше пул закрив би його і відпустив
lock раніше за запис. Знімок, що почав читання раніше, не комітиться після новішого і не повертає бота в `RUNNING`. Лог паузи пишеться після
коміту. `reason`: `startup`, `scheduled` (`refresh_if_due`, коли будь-який відстежуваний символ відсутній, старший за
рівно 24 год або з міткою з майбутнього), `filter_rejection` (`refresh_after_rejection`, нижче). `updated_at_ms` —
початок читання біржі, а не запису. Повний знімок (`symbols=None`),
у якому немає жодного інструмента, кидає `EmptyInstrumentSnapshot` і нічого не пише. Символ, якого в повному
знімку вже немає, лишається в таблиці зі статусом `Absent` (крок, час лістингу зберігаються) і не торгується.
Частковий знімок позначає `Absent` лише запитані символи, у яких уже є рядок.

Торгується лише `Trading`. Неторговий статус додає ботам цього режиму й символу причину `INSTRUMENT_NOT_TRADING`
(`app/trading/instrument_status.py`; з `account_ids` — лише ботам цих акаунтів: торговий процес передає акаунти свого
`HOST_ID`, ботів чужого акаунта не чіпає, T5.1): `RUNNING` стає `PAUSED`, інші статуси не змінюються. Коли інструмент знову
торгується, знімається лише ця причина; `PAUSED` без причин, що лишились, повертається в `RUNNING`. SL не знімається.
Запис — OCC за `bots.version` (дві спроби, далі `InstrumentPauseConflict` відкочує транзакцію знімка). Лог
`instrument_not_trading` / `instrument_trading_resumed`. У Telegram — WARNING (`app/notify/`).

`entry_block` для нового входу: немає рядка — `INSTRUMENT_UNKNOWN`; не `Trading` — `INSTRUMENT_NOT_TRADING`;
`Trading` старший за 24 год або з майбутньою міткою — `INSTRUMENT_RULES_STALE`; біржа відхилила ордер цього акаунта
через правила не раніше, ніж їх почали читати, — `INSTRUMENT_RULES_REJECTED` (T3.14, рішення 0081); свіжий рядок, у якого
`funding_interval_min` не `SUPPORTED_FUNDING_INTERVAL_MIN` (480 хв) або порожній, — `INSTRUMENT_FUNDING_INTERVAL`
(T2.31, рішення 0073). Порядок кодів саме такий, правило однакове для Demo, Testnet і Live. Застарілість, відмова та інтервал
вхід блокують, але паузу не ставлять (таких причин у ТЗ §6.1 немає). Захист і закриття цей код не читають.

**Відмова біржі через правила (T3.14, рішення 0081).** Коди — `INSTRUMENT_REFRESH_REJECTION_CODES`: `10001`, `110003`,
`110017`, `110094`, `110120`, `110121`, `30208`, `30209`, `30228`. Загальний `10001` у переліку, бо ним біржа відповідає
на кількість не за `qtyStep` (Testnet, 2026-12-28); ціну LIMIT не за `tickSize` вона приймає і зводить до кроку, тож
відмови через неї немає. Відмову беруть із журналу ордерів: подія `REJECTED` з таким `reject_code` або
`SUBMISSION_UNKNOWN` з таким `payload.exchange_code` (`rules_rejected_at_ms`), тож вона переживає рестарт.
`refresh_after_rejection()` читає **повний** знімок, якщо відмова не раніша за `updated_at_ms` рядка; викликає її задача
`instrument_rejections:<режим>` торгового процесу кожні 3 с. Після збою — пауза, що росте від 5 с до 5 хв
(`instrument_rejection_refresh_failed`), після знімка — щонайменше 30 с. Лог відмови — `instrument_rules_rejected`.
Кількість виходу за новим `qtyStep` не перераховується (GEN-358), SL за новим `tickSize` — GEN-343.

**Інтервал funding (T2.31).** Бектест, фіча funding і модель витрат рахують виплату раз на 8 год, тож інший інтервал
робить оцінку угоди хибною. Кеш відстає до 24 год, а Bybit змінює інтервал без попередження, тому `RiskGate` звіряє ще й
тікер, який і так читає перед входом. Порожнє чи непідтримуване значення застарілим рядок не робить: `refresh_if_due`
дивиться лише на вік і не питає біржу щотіку. Тому блок за кешем (зокрема коли поле зникло в одному знімку) тримається
до наступного знімка — до 24 год або до рестарту, навіть якщо біржа вже повернула 8 год. Warning `instrument_funding_interval` (`symbol`, `funding_interval_min`, `previous_min`,
`entries_blocked`) — на кожному знімку, де відстежуваний символ має непідтримуване значення або значення змінилося.

`round_entry_qty` округлює кількість вниз до `qtyStep`, за потреби ще вниз до `maxQty`, і повертає `0` з
причиною `ZERO_AFTER_ROUND` / `BELOW_MIN_QTY` / `BELOW_MIN_NOTIONAL`, якщо лот або номінал не дотягують.
Розмір до мінімуму не піднімається. `round_price`: `LIMIT_BUY`, `STOP_SHORT`, `TAKE_PROFIT_LONG` — вниз;
`LIMIT_SELL`, `STOP_LONG`, `TAKE_PROFIT_SHORT` — вгору (стоп ближче до входу, ціль не далі за розрахунок).
Ціна, що після округлення вниз стала б 0, — `ValueError`. Округлення до кроку точне для входу з будь-якою
кількістю цифр (`divmod` у контексті з пасткою `Inexact`, а не `value / step` з 28 знаками); неточний результат —
`ValueError`.

`candle_scan_start_ms` — початок сітки свічок: `max(backfill_start, перша точка кроку ≥ launchTime)`.
Backfill бере найраніший `launch_time_ms` серед режимів одного символу (demo і live ділять таблицю свічок);
немає рядка — лишається `BACKFILL_START_MS`. Funding цей зсув не чіпає.

> Стартовий `refresh` у торговому процесі — T5.1 (є: після переведення ботів у `STARTING`, лише свої акаунти; звірка не
> виходить у `RUNNING`, поки стоїть `INSTRUMENT_NOT_TRADING`). `refresh_if_due` за розкладом — задача `instruments:<режим>` торгового процесу, своя на кожен режим (T3.15, `app/trading/runtime.py`). `refresh_after_rejection` — задача `instrument_rejections` (T3.14); `entry_block` перед входом уже
> читають `RiskGate` (T4.1) і цикл бота (T5.2); T3.2/T4.4 — виставляти і звіряти `PositionSize.leverage`
> (`app/risk/sizing.py`): воно може бути нижче за менше з конфігу та `max_leverage` кешу, бо відстань
> до ліквідації має лишитись не меншою за `min_liq_distance_sl_multiple` відстаней до стопа.

## Ключі й акаунти (`key_check.py`, `accounts.py`, T3.6, ТЗ §6.4, §14, рішення 0002, 0032)

- **Ключі** — лише в `.env`, по парі на режим: `BYBIT_<MODE>_API_KEY` / `_SECRET` (`Settings`, `SecretStr`, маскер
  логів знає значення). Набір акаунта — строго `BYBIT_<MODE>` його режиму (`expected_key_set`): інший `env_key_set` →
  `KEY_MISSING` (`key_set_mismatch`) без мережі, тож ключ demo не потрапить до live-акаунта, а адаптер іншого режиму —
  до ботів акаунта.
- **Комп'ютер:** акаунт з `allowed_host_id ≠ HOST_ID` цей процес не перевіряє й не торгує (`HOST_ID_MISMATCH`).
- **Перевірка при старті** (`run_startup_key_checks`; у `python -m app` її кличе збирання торгового процесу
  `app/trading/runtime.py` паралельно з API, T5.1; `CHECK_FAILED` воно повторює з backoff лише для цих акаунтів —
  параметр `account_ids`): для кожного акаунта цього комп'ютера — `BybitAdapter.fetch_api_key_info()` (`GET /v5/user/query-api`, група лімітера `API_KEY_INFO`,
  пріоритет звірки), класифікація `classify_key_info`, запис `key_check_result`, `key_check_at_ms` і
  `key_check_details` (білий список полів + `key_fingerprint`, без ключа, UID та IP). Мережа — поза транзакціями.
  Збій одного акаунта не зупиняє інших; будь-який збій — не `OK`.
- **Класифікація (fail-closed, саме в цьому порядку):** `Withdraw` у будь-якій категорії → `WITHDRAW_ENABLED`
  (CRITICAL `key_withdraw_enabled`); лише читання → `READ_ONLY`, за будь-яких інших дозволів (T3.13: `UNVERIFIABLE`
  людина могла б підтвердити, а ключ потім перемкнули б у кабінеті на запис); бракує хоча б одного з
  `TRADE_PERMISSIONS` (`ContractTrade: Order`, `ContractTrade: Position`, `Derivatives: DerivativesTrade`; T3.9,
  T3.12) → `TRADE_PERMISSION_MISSING` (`missing_trade_permission:…` з усіма відсутніми); будь-який непорожній дозвіл
  поза `SAFE_PERMISSIONS` → `UNVERIFIABLE` (`unknown_permission:…`); інакше `OK`. Збій відповіді: auth →
  `KEY_INVALID`, незрозуміла відповідь / маршрут недоступний / відмова → `UNVERIFIABLE`, мережа / 5xx / ліміт / інше →
  `CHECK_FAILED`. Попередження, які самі не блокують:
  `master_account_key`, `no_ip_whitelist`, `expires_soon` (≤ `EXPIRY_WARNING_DAYS` = 7 днів), `no_trade_permission`
  (бракує торгового дозволу, а результат уже `WITHDRAW_ENABLED` чи ключ лише на читання), `unknown_permission:…`
  (незнайомий дозвіл за результату `TRADE_PERMISSION_MISSING` чи `READ_ONLY`), `malformed_response` (нижче).
- **Зіпсована відповідь не губить того, що біржа однозначно повідомила** (T3.13): нерозбірне поле дає
  `MalformedKeyInfo` з ознаками `read_only` і `withdraw`. `Withdraw` серед значень `permissions` будь-якої форми →
  `WITHDRAW_ENABLED`, інакше `readOnly = 1` → `READ_ONLY`; в обох випадках попередження `malformed_response`, а в
  `key_check_details` — `read_only` без переліку дозволів. Решта (ключ на запис або зіпсоване саме `readOnly`) —
  `UNVERIFIABLE` (`malformed_response`).
- **Допуск ботів** (`account_trading_block(session, account_id, *, settings, checked_since_ms)`, етап 5 / T4.4; та
  сама функція `_block` у `key_statuses` і в стартовому статусі): `None` лише якщо акаунт цього комп'ютера, набір
  ключів режиму, перевірку зроблено **цим** процесом (`key_check_at_ms ≥ checked_since_ms`), перевірено саме ключ із
  `.env` цього процесу (`current_key_fingerprint` = `key_check_details.key_fingerprint`) і результат `OK` або
  `UNVERIFIABLE` з підтвердженням людини для цього ключа, набору дозволів і ознаки «лише читання». `WITHDRAW_ENABLED`,
  `KEY_INVALID`, `KEY_MISSING` знімає лише інший ключ і перезапуск; `TRADE_PERMISSION_MISSING` — галочки, додані в
  кабінеті тому самому ключу, і перезапуск; `READ_ONLY` — ключ із правом запису (інший або той самий, перемкнений у
  кабінеті) і перезапуск. Підтвердження людини жодного з них не знімає. `CHECK_FAILED` — повторна перевірка
  (торговий процес повторює її сам, з backoff). Захист і закриття позицій від допуску не залежать (рішення 0043).
- **Ручне підтвердження `UNVERIFIABLE`** — `python -m app.keys confirm --account <назва> --reason "…"` (`app/keys.py`):
  лише людиною з TTY і на комп'ютері акаунта (агентам заборонено hook-ом). Запит показує причину, непорожні дозволи,
  назву ключа з кабінету (`note`, ≤ `NOTE_MAX_LEN` = 64 символи; керівні символи прибрано) і відбиток. Відмова, якщо
  результат не `UNVERIFIABLE`, ключ у `.env` має інший відбиток, ніж перевірений, або рядок змінився (час,
  результат, ключ, дозволи), поки людина відповідала: його перечитують `FOR UPDATE` в одній транзакції із записом.
  Запис `audit_log`: `keys.unverifiable_confirmed`, `actor = cli` (`UNVERIFIABLE_CONFIRM_ACTOR`; запис іншого
  `actor` не діє), `confirmed = true`, `target` = `confirmation_target(details, key_check_at_ms)` — відбиток ключа + відбиток
  причини, ознаки «лише читання» (`read_only`) й непорожніх дозволів (порядок і порожні категорії не впливають). Новий
  ключ, новий дозвіл, інша ознака чи інша причина — нове підтвердження. `read_only = true` або перелік
  дозволів без `read_only = false` → `None`: підтвердити не можна, і жоден запис не діє, навіть для рядка
  `UNVERIFIABLE`, записаного до T3.13 (CLI відмовляє як за рядка без відбитка ключа: перезапустити бекенд). Без переліку дозволів від біржі (`malformed_response`, `endpoint_unavailable`,
  `rejected:…`) підтвердження одноразове: у `target` входить `key_check_at_ms`, тож після наступної перевірки
  його треба дати знову. «Лише читання» біржа тоді не показала, і код цього не перевірить:
  людина звіряє в кабінеті, що ключ має «Читання і запис», «Ордери» й «Позиції» (runbook `getting-started.md`). Діє
  одразу, без перезапуску; не відкликається (замінити ключ). Що дію пише лише CLI, перевіряє `tests/test_guard_hook.py`.
- **Статус** — `GET /system/keys` (`key_statuses`, без ключів і відбитка; `app/api/README.md`).
- **Перевірено на Testnet і Demo** (2026-11-19, `tests/exchange/test_key_check_network.py`): `query-api` доступний
  в обох режимах; відповідь містить і порожні категорії (Demo — менший перелік); ключі ботів мають
  `ContractTrade: Order, Position` і `Derivatives: DerivativesTrade` → `OK`.
- **Пара дозволів linear** (Testnet, 2026-11-20, T3.9, `experiments/key_permission_pairs.py`): у кабінеті Bybit
  окремої галочки `DerivativesTrade` немає — ключ лише з «Контракт: Ордери, Позиції» біржа повертає з
  `Derivatives: DerivativesTrade`, і він ставить і скасовує LIMIT linear. Ключа лише з однією парою в кабінеті не
  створити (чи можна через API керування ключами — не перевірялось). `ContractTrade: Position` — окрема галочка: без
  неї SL (`trading-stop`) і плече, ймовірно, не пройдуть (не перевірялось). Тому `TRADE_PERMISSIONS` вимагає всі три
  дозволи; бракує хоча б одного → `TRADE_PERMISSION_MISSING`, боти режиму не стартують (T3.12, рішення 0032).

## Таблиці БД

- `exchange_accounts` — акаунт біржі: `name` (UNIQUE), `exchange`, `mode` (`demo`/`testnet`/`live`), `env_key_set`
  (назва набору змінних `.env`, напр. `BYBIT_DEMO` → `BYBIT_DEMO_API_KEY`/`_SECRET`; самих ключів у БД немає;
  **UNIQUE** — два записи з тими самими ключами означали б один реальний акаунт із розділеними лімітами),
  `allowed_host_id` (`^[a-z0-9]{2}$`, ТЗ §6.4), результат перевірки ключа `key_check_result`
  (`OK` / `WITHDRAW_ENABLED` / `KEY_MISSING` / `UNVERIFIABLE`; `KEY_INVALID` / `READ_ONLY` / `CHECK_FAILED` — міграція
  `0009`, T3.6; `TRADE_PERMISSION_MISSING` — міграція `0022`, T3.12) разом із `key_check_at_ms` і
  `key_check_details`. `UNIQUE (id, mode)` — ціль складених FK: режим бота, ордера, позиції, fill дорівнює режиму
  акаунта.
- `instruments` — кеш правил, PK `(exchange, mode, symbol)` (символ — канонічний CCXT) (на Testnet правила можуть відрізнятися): `tick_size`,
  `qty_step`, `min_qty` (> 0), `min_notional` (≥ 0), `max_qty`, `max_leverage` (≥ 1), `launch_time_ms` (≥ 0, мс UTC;
  міграція `0003` додає колонку і стирає старі рядки кешу — час лістингу вигадати не можна), `status` (як повертає
  біржа, або локальний `Absent`, якщо символ зник із повного знімка; торгується лише `Trading`), `funding_interval_min`
  (хв, > 0 або порожній; міграція `0024` додає колонку, рядків не стирає, а ставить їм `updated_at_ms = 0`, тож
  торговий процес перечитує знімок при старті), `updated_at_ms`.

Схема створюється міграцією `migrations/versions/0001_initial_schema.py`; `launch_time_ms` додає `0003_instrument_launch_time.py`. Обмеження й тригери перевіряють `tests/db/test_constraints.py`, `tests/db/test_guards.py` і `tests/db/test_migrations.py`.

## Тести

`tests/exchange/`: `test_types.py` (strict, інваріанти, орієнтація SL/TP і класифікація `clientOrderId` — у т.ч.
hypothesis), `test_errors.py` (ієрархія, `is_definite_rejection`), `contract.py` + `test_contract_fake.py`
(contract-набір лише через методи протоколу, включно з циклом позиції з нативним SL, підтягуванням SL і reduceOnly-
виходом; T1.3/T3.2 підключать його до Testnet/Demo маркерами — модулю для мережі треба перевизначити autouse-фікстуру
`fake_clock` на `SystemClock`; `ContractMarket.mode` — лише `fake`/`testnet`/`demo`, а наявну позицію за символом набір
не чіпає), `test_fake_faults.py` (кожен тип збою, часткові fills, гонка cancel/fill, SL/TP, WS),
`test_no_fake_in_production.py`, `test_rate_limit.py` (пріоритети, частка IP, 429, заголовки, backoff),
`test_rounding.py` (приклади й hypothesis: кількість кратна кроку, не більша за вхід, додатна лише якщо ≥ `minQty`;
точність для входу з 28+ цифрами біля кратного кроку),
`test_instrument_rules.py` (статус, `entry_block`, початок сітки, коди відхилення), `tests/trading/test_instrument_status.py`
(матриця паузи), `tests/data/test_instrument_cache.py` (знімок, `Absent`, пауза, 24 год, код фільтра, OCC-конфлікт паузи),
`test_bybit_public.py` (записані відповіді v5: закриті свічки, запас остаточності, невирівняний `end_ms`, пагінація,
курсор, `max_qty`, невідомий `retCode`), `test_bybit_ccxt_client.py` (справжній CCXT з підміненою сесією aiohttp: URL
і кодування курсора, паралельні запити без черги, мапінг транспортних збоїв і лог, закриття),
`test_bybit_testnet.py` (`-m testnet`, без ключів; модуль перевизначає autouse `fake_clock` на `SystemClock` і
перевіряє хост testnet до першого запиту), `test_liquidation_messages.py` (кадр `allLiquidation` з документації v5:
`Sell` → short, `Buy` → long, зіпсований кадр, URL; записані з mainnet відмова підписки й pong, `req_id`, таймаут
handshake), `test_bybit_private.py` (записані відповіді приватних методів: тіла запитів, групи й пріоритети лімітера,
курсори й вікна виконань, статуси й `execType`, кожен код allowlist → виняток, `10002` → колбек, повтор читання на збій сервера і без повтору на відмову,
`verify_account_config`, відмова без ключів до мережі), `test_bybit_private_ccxt.py` (справжній CCXT з підміненою
сесією: хости режимів, HMAC перераховується в тесті й збігається з `X-BAPI-SIGN` для GET і POST, курсор закодовано
раз і підписано в цій формі, маршрут і типи значень до мережі, ключ, секрет і підпис не доходять до записів
`logging` і текстів помилок), `test_bybit_private_write.py` (запис: тіла `order/create` з SL/TP `Full` і без,
`cancel`, плече, режим маржі через читання акаунта й відмова `CROSS`, захист з ідемпотентністю читанням, жоден запис
не повторюється після збою, групи й `retry` лімітера, відмова приватного потоку, статична перевірка протоколу),
`test_bybit_transactions.py` (журнал транзакцій: параметри без `category`, вікна, курсор, таблиця типів літералом,
знаки, спот → `TRANSFER`, той самий `id` різних типів, нерозбірне → `MalformedResponse`, збій — не «порожньо»),
`test_bybit_codes.py` (таблиця кодів записана літералом: кожен відомий код ×
кожна операція, лише відмова з переліку — `is_definite_rejection`; статуси, `stopOrderType`, `execType`, режим
маржі), `test_bybit_testnet_contract.py` (`-m testnet`, ключ `BYBIT_TESTNET_API_KEY` / `_SECRET` з `.env` через
`Settings`; немає ключа — тест падає з інструкцією; обидва хости перевіряються до першого запиту, акаунт Testnet
переводиться в `ISOLATED_MARGIN` і проходить `verify_account_config`; далі — увесь `ExchangeAdapterContract`, разом
із приватним потоком: підписка, реконект, події циклу позиції з SL), `test_bybit_private_ws.py` (рукостискання, розбір,
ping і «тиша», fail-closed, секрети, склейка з адаптером), `test_bybit_public_ws.py` (T5.2: хости режимів, тема, розбір
kline і кожне зламане поле, підписка й відмова, таймаут підписки, ping і «тиша», обрив, `fetch_candle_open`, склейка з
адаптером), `test_fake_klines.py` (потік свічок фейка: тема, дубль, пропуск, обрив, збій підписки, `fetch_candle_open`), `test_key_check.py` (класифікація, збої, відбиток,
розбір відповіді), `test_accounts.py` (integration: набір режиму, чужий комп'ютер, запис результату, допуск цим
процесом і ключем із `.env`, підтвердження за ключем і набором дозволів лише від `cli`, збіг `key_statuses` з
`account_trading_block` за кожним результатом, відповідь API без відбитка), `test_keys_cli.py` (integration: `python -m app.keys confirm`
— передумови, зміна часу/результату/дозволів під час відповіді, запис іншого `actor`), `test_keys_cli_unit.py`
(без БД: TTY, текст запиту без ключа й керівних символів, аргументи, `run`/`main`, коди виходу), `test_key_check_network.py` (`-m testnet`, `-m demo`:
дозволи реального ключа, без ордерів; немає ключа — тест падає з інструкцією). Contract-набір на Demo —
`test_bybit_demo_contract.py` (`-m demo`, T3.7; акаунт Demo зі статусом 3 проходить `verify_account_config` за
пробою поведінки, рішення 0033). Експерименти T3.7 над біржею — `apps/backend/experiments/` (`docs/bybit-assumptions.md`).

## Стан реалізації

| Задача | Статус | Що зроблено |
| --- | --- | --- |
| T0.4 | `[x]` | таблиці `exchange_accounts`, `instruments` |
| T1.1 | `[x]` | доменні типи, `ExchangeAdapter`, ієрархія винятків, `FakeExchangeAdapter` з ін'єкцією збоїв |
| T1.2 | `[x]` | `rate_limit.py`: черга з пріоритетами, частка IP, backoff, заголовки Bybit |
| T1.3 | `[x]` | `bybit.py`: `fetch_time`, свічки, інструменти, funding; `category=linear`; група `MARKET` |
| T1.7 | `[x]` | кеш `instruments`, округлення qty/ціни, пауза `INSTRUMENT_NOT_TRADING`, початок скану свічок від `launchTime` |
| T2.31 | `[x]` | інтервал funding у кеші й тікері, код `INSTRUMENT_FUNDING_INTERVAL` (рішення 0073). Захист і закриття за зіпсованого інтервалу — `tests/chaos/test_funding_interval_exits.py` |
| T3.14 | `[x]` | перечитування правил після відмови біржі (`refresh_after_rejection`, `rules_rejected_at_ms`), код `INSTRUMENT_RULES_REJECTED`, `30208`/`30209` на `place` — відмова, `ExchangeOutcomeUnknown.code` (рішення 0081) |
| T3.16 | `[x]` | коди межі ціни `110120`/`110121` на `place` — відмова й привід перечитати правила |
| T2.26 | `[~]` | `trade_archive.py`: публічний архів угод через чергу mainnet; `BybitAdapter.open_trade_archive_day` |
| T1.10 | `[x]` | `liquidations.py`: публічний WS `allLiquidation`, розбір кадру; добовий прогін колектора — за рішенням 0058 |
| T3.2 | `[x]` | приватний REST (ключі, підпис, хости режимів), мапінг кодів, читання, запис, `verify_account_config`; contract-набір пройдено на Testnet |
| T3.4 | `[x]` | `fetch_transactions` (журнал транзакцій акаунта для `ledger`): тип, Bybit, фейк, contract-набір (Testnet) |
| T3.5 | `[x]` | приватний WS Bybit (`bybit_private_ws.py`): auth, підписки, розбір, ping/`ws_stale_s`; contract-набір потоку пройдено на Testnet |
| T3.6 | `[x]` | ключі всіх режимів, `HOST_ID`, перевірка дозволів при старті (`key_check.py`, `accounts.py`), `GET /system/keys`, `python -m app.keys confirm`; перевірено на Testnet і Demo |
| T3.8 | `[x]` | черга лімітера на акаунт (`AccountRateLimiter`): UID-групи, пауза 429 / `10006` і backoff — свої; IP, резерв, пріоритети й IP-бан — спільні; адаптер із ключами вимагає черги акаунта |
| T3.11 | `[x]` | область IP-бану за хостом Bybit (`BybitHost`, бан від Testnet/Demo не зупиняє Live), публічна черга Testnet (`for_public`), `retCode 10018` — пауза хоста з backoff |
| T4.8 | `[x]` | `PROTECTION` черги акаунта не чекає паузу 429 / `10006` цієї черги; вікно групи, IP-вікно і пауза хоста (бан, `10018`) лишаються (рішення 0042) |
| T5.2 | `[~]` | частина 2/5: публічний WS свічок (`bybit_public_ws.py`), `subscribe_kline_stream` і `fetch_candle_open` у протоколі, Bybit і фейку, `PublicStreamLost`; contract-набір доповнено |

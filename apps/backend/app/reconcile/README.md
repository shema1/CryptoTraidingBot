# `app/reconcile` — приватний потік акаунта, стартова й періодична звірка

## Призначення

Звірка стану БД з біржею при старті та періодично, правила розбіжностей (§11.4), обробка розриву приватного
WebSocket. Зараз є супервізор приватного потоку акаунта (`stream.py`, T3.5) і кроки 0–5 стартової звірки
(`startup.py`, T4.4 частина 2/3).

> Заплановано: T4.4 частина 3/3 (кроки 6–10 стартової звірки: позиції, плече, сигнали, підтвердження, вихід зі
> `STARTING`), T4.5 (періодична звірка за тригером `reconcile_requested`; REST-звірка стану відомих ордерів). Запуск
> `AccountStream.run()`, `guard_clock` і стартової звірки в торговому процесі — T5.1.

Архітектура блоку Б1: `docs/architecture/b1-trading-loop.md` (розділи 2–4, 7).

## Розділи ТЗ

- ТЗ §11 — State Reconciliation (§11.2 — приватний WebSocket і його розрив)
- ТЗ §6.1 — статуси бота (`RECONCILING`, рішення 0031)
- ТЗ §4.3 — стрибок годинника як тригер звірки
- ТЗ §6.4 — один акаунт — один комп'ютер (`HOST_ID`)

## Публічний інтерфейс

| Що | Де | Опис |
| --- | --- | --- |
| `AccountStream` | `stream.py` | один на акаунт торгового процесу; `run()` до скасування тримає читач потоку (`subscribe_private_stream`; підключеність і покоління змінює сам і синхронно; реконект з backoff `RECONNECT_BASE_MS` 1 с … `RECONNECT_CAP_MS` 30 с, половина вікна гарантована, половина — jitter; серія спроб скидається лише після з'єднання ≥ `STABLE_CONNECTION_MS` 60 с; недоступність довше `STREAM_DOWN_ALERT_MS` 60 с — CRITICAL `private_stream_down` не частіше разу на 60 с), FIFO-диспетчер подій, окрему чергу REST-дозавантаження fills і `EquityRecorder.run()`. Будь-яке завершення `run()` скидає підключеність і піднімає покоління |
| `generation`, `confirmed_generation`, `connected_at_ms`, `reconcile_requested`, `entries_confirmed` | `stream.py` | покоління звірки акаунта (у пам'яті, рішення 0031): старт процесу — 1 (непідтверджене); кожен тригер — +1 і `reconcile_requested.set()`. `entries_confirmed` — покоління підтверджене цим процесом, супервізор працює, потік підключений, контроль годинника живий (умова `RiskGate`, T4.1) |
| `entry_lock` | `stream.py` | лок входів акаунта для `RiskGate` (Б1 §5, T4.1): у супервізорі, бо він один на акаунт, — кілька екземплярів gate одного акаунта серіалізують входи. Захист, закриття й Emergency Stop його не беруть |
| `begin_reconcile()`, `confirm_reconciled(token)`, `ReconcileToken` | `stream.py` | квиток — до першого запиту звірки; підтвердження — лише якщо покоління не змінилось, потік підключений і підключився не пізніше старту звірки за **монотонним** часом (стрибок системного годинника не впливає; інакше `False`, нічого не змінюється). Кличуть T4.4, T4.5 |
| `trigger(reason)` | `stream.py` | тригер звірки: покоління + 1, боти акаунта `RUNNING`/`PAUSED` → `RECONCILING` (`bot_status.mark_account_reconciling`, до 3 спроб при гонці OCC, `40P01`, `40001`, `55P03`); збій запису — CRITICAL `reconcile_trigger_not_recorded`, винятку немає (входи вже заблоковані поколінням) |
| `run()` двічі паралельно | `stream.py` | `RuntimeError`: один читач на акаунт. Статуси ботів у БД при зупинці не пишуться (входи блокує покоління) — T5.1 сам переводить ботів, якщо зупиняє супервізор без завершення процесу |
| `block_entries(reason)` | `stream.py` | входи акаунта заблоковано до рестарту процесу (`confirm_reconciled` більше не підтверджує) |
| `handle(event)` | `stream.py` | обробка однієї події (диспетчер — по черзі; тести — напряму) |
| `ProtectionHooks`, `EquityRequests`, `ClockRecheck`, `ClockRunner` | `stream.py` | залежності супервізора: задачі PPM символу (`app/protection/manager.ProtectionManager`, T4.3; без переданого — нічого, підключення в торговому процесі — T5.1), знімки капіталу, перевірка годинника |
| `guard_clock(clock, streams)`, `clock_jump_handler(streams)` | `stream.py` | `ClockGuard.run(on_jump=…)`: стрибок — тригер кожного акаунта; завершення `run` не скасуванням — CRITICAL `clock_guard_stopped`, `block_entries` і тригер кожного акаунта, виняток далі |
| `FILL_BACKFILL_OVERLAP_MS`, `FIRST_BACKFILL_LOOKBACK_MS` | `stream.py` | перекриття дозавантаження fills (60 с) і вікно першого дозавантаження акаунта без fills у БД (24 год); ті самі — у стартовій звірці |
| `StartupReconcile(sessions, adapter, *, account_id, settings, account_check, clock, stream, process_started_at_ms, protection=None, sleeper=None).run()` | `startup.py` | стартова звірка акаунта, кроки 0–5 (Б1 §6.3; частина 3/3 додасть 6–10). Кличеться після `bot_status.mark_process_start` і підключення потоку. Повертає `StartupReport`: `blocked` (`StartupBlock`), `anomalies` (`Anomaly`), квитки `clock_ticket` / `stream_token` для кроку 9, `orphans`, `foreign_orders`, `manual_orders`, `not_sent`, `resolutions`; `ok` — кроки пройдено. Винятки біржі й БД летять далі (класифікує частина 3/3) |
| `AccountConfigCheck`, `ReconcileClock`, `ReconcileStream` | `startup.py` | залежності звірки: `verify_account_config` (`BybitAdapter`, не входить в `ExchangeAdapter`), `ClockGuard.begin_reconcile`, `AccountStream` (`connected_at_ms`, `begin_reconcile`) |
| `ORPHAN_BACKFILL_ROUNDS` | `startup.py` | 3 раунди «fill без ордера → імпорт сироти → дозавантаження символу»; далі — аномалія `ORPHAN_FILLS_UNRESOLVED` |

### Стартова звірка, кроки 0–5 (`startup.py`)

| Крок | Що робить | Наслідок |
| --- | --- | --- |
| 0 | `account_trading_block(..., checked_since_ms=process_started_at_ms)`; потік підключений | інакше `StartupBlock.TRADING_BLOCKED` / `STREAM_NOT_CONNECTED`, біржа не опитується, боти лишаються `STARTING` |
| 2 | квитки `ClockGuard.begin_reconcile(str(account_id))` і `AccountStream.begin_reconcile()` — до **першого** запиту до біржі (і до кроку 1) | стрибок чи тригер під час звірки не губиться |
| 1 | `verify_account_config(symbols)` — символи ботів не `STOPPED` і `OPEN`-позицій | **будь-який** виняток — CRITICAL `account_config_invalid`, `StartupBlock.ACCOUNT_CONFIG` (рішення 0033) |
| 3 | `fetch_open_orders` (`RECONCILE`): наш `HOST_ID`, у БД немає — `import_orphan_order` (`REST`, бот символу або `None`), CRITICAL `orphan_order_imported`; чужий `HOST_ID` / `BOT_PREFIX_MALFORMED` — боти акаунта (крім `STOPPED`) `FOREIGN_HOST_ORDERS`, CRITICAL `foreign_host_orders`, ордер не чіпається; ручний — `warning` `startup_manual_order`; умовні TP/SL біржі — пропуск | статус `UNKNOWN`, ордер у БД `CREATED`/`REJECTED`, `clientOrderId` іншого акаунта — аномалія (CRITICAL) |
| 4 | `CREATED`-входи → `submit_order` без допуску (`NOT_SENT`); `CREATED`-виходи — лише `warning` (рішення кроку 6/PPM); `SUBMITTING`/`SUBMISSION_UNKNOWN` → `resolve_unknown(process_restarted=True)` паралельно, `Resolution.retry` — `create_order` + `submit_order(PROTECTION)` | ескалація — аномалія (бот `ERROR` робить `submission`); непередбачений виняток — далі |
| 5 | `backfill_fills` від останнього fill акаунта, записаного **до** `process_started_at_ms` (без нього — 24 год), мінус 60 с; новий fill → `ProtectionHooks.fill_recorded`; `UNKNOWN_ORDER` → `fetch_order_by_client_id` → імпорт `ORPHAN` → дозавантаження символу від найранішого з (створення, fill) мінус 60 с; fill чужого `HOST_ID` — пауза, ручного — `warning` `startup_manual_fill` | `FillIngestError`, fill, що суперечить стану ордера (знайдений після `REJECTED`), fill без ордера на біржі, сироти після 3 раундів — аномалія; збій біржі — виняток |

Повторна звірка нічого не дублює (`client_order_id UNIQUE`, `exec_id UNIQUE`; гонка імпорту — `warning`
`startup_orphan_already_recorded`). Статуси ботів — окремими транзакціями модуля статусів, `system_state` не береться.
Стан **відомих** ордерів (активний у БД, а на біржі вже скасований/виконаний) крок 3 не звіряє — це REST-звірка
ордерів T4.5, яку стартова звірка використає з тими самими кроками.

### Події диспетчера

| Подія | Що робить | Тригер звірки |
| --- | --- | --- |
| `StreamConnected` | статуси ботів, `ClockGuard.request_recheck(reason="private_ws_reconnect")`, дозавантаження fills акаунта в окремій черзі: старт — найраніший неперевірений REST (після успіху — час попереднього запиту; перший раз — останній fill акаунта в БД, без нього — 24 год) мінус перекриття 60 с, і цей старт тримається до першого успіху; невдача — тригер і повтор з backoff окремим таймером (кожні `BACKFILL_ALERT_FAILURES` = 5 невдач поспіль — CRITICAL `fills_backfill_failing`); fills, що не записались, тримають вікно: наступне підключення повторює його від найранішого з них (без циклу повторів) | так (підключення і `ClockGuard.request_recheck` — у читача, синхронно); невдале дозавантаження й аномалії в ньому |
| втрата потоку | читач одразу скидає підключеність і піднімає покоління; диспетчер записує статуси — якщо звірка ще не підтвердила це покоління (інакше запізнілий запис не повертає ботів у `RECONCILING`) | так |
| `FillUpdate` | `ingest_fill(source="WS")`; новий fill — `EquityRecorder.request()` і `ProtectionHooks.fill_recorded` | `UNKNOWN_ORDER`, `contradicts_order_state`, будь-який збій запису |
| `OrderUpdate` | ордер акаунта за id біржі, далі за `clientOrderId`; `OPEN`/`CANCELED` — `transition_order(WS)` з актуальним ref (на першому факті — id біржі; `SUBMITTING` + «Cancelled» — `OPEN → CANCELED`); програна гонка — перечитати й повторити (до 3 разів), застарілий статус — без переходу; `FILLED`/`PARTIALLY_FILLED` стан не змінюють, крім `Filled` reduceOnly-виходу, урізаного біржею до позиції (`qty` біржі < `qty` наміру, fills у БД ≥ `qty` біржі): `→ FILLED` (`WS`, `exchange_qty` у події); fills ще не наздогнали — статус застосовується ще раз після адресного дозавантаження (рішення 0035); `REJECTED` — справа `submission`; ручний ордер з власним id — пропуск. Біржа показує більше виконаного, ніж fills у БД (і для ордера біржі без `orderLinkId` — SL/TP, ліквідація), — після вже чергових подій адресне `backfill_fills` за символом від створення ордера | невідомий ордер з префіксом `tb`; інший символ/сторона/`reduceOnly` (крім ордерів біржі)/id біржі/`clientOrderId`; статус `UNKNOWN`; факт біржі про ордер у `CREATED`/`REJECTED` (CRITICAL; fills такого ордера теж дозавантажуються); лаг fills, що лишився після адресного дозавантаження |
| `PositionUpdate` | `ProtectionHooks.position_updated` | — |
| `BalanceUpdate` | `EquityRecorder.request()` (значення кадру не використовується) | — |
| збій будь-якого обробника | CRITICAL `private_event_handler_failed`, черга йде далі | так |

## Стан реалізації

| Задача | Статус | Що зроблено |
| --- | --- | --- |
| T3.5 | `[x]` | супервізор приватного потоку акаунта: реконект, диспетчер, дозавантаження fills, покоління звірки, годинник |
| T4.4 | `[~]` | Звірка при старті: частина 2/3 — `startup.py`, кроки 0–5 (допуск, квитки, конфігурація акаунта, відкриті ордери й сироти, невизначені ордери, fills); кроки 6–10 — частина 3/3 |
| T4.5 | `[ ]` | Періодична звірка і розрив WS |

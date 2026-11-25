# `app/reconcile` — приватний потік акаунта, стартова й періодична звірка

## Призначення

Звірка стану БД з біржею при старті та періодично, правила розбіжностей (§11.4), обробка розриву приватного
WebSocket. Зараз є супервізор приватного потоку акаунта (`stream.py`, T3.5) і стартова звірка (`startup.py`, T4.4).
Що робити людині з її сповіщеннями — `docs/runbooks/startup-reconcile.md`.

> Заплановано: T4.5 (періодична звірка за тригером `reconcile_requested`; REST-звірка стану відомих ордерів; вихід з
> `RECONCILING` і зі `STARTING`, що лишився після невдалої стартової звірки). Запуск `AccountStream.run()`,
> `guard_clock` і стартової звірки в торговому процесі (і її повтор після `failure = EXPECTED`) — T5.1.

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
| `StartupReconcile(sessions, adapter, *, account_id, settings, account_check, clock, stream, process_started_at_ms, protection=None, sleeper=None).run()` | `startup.py` | стартова звірка акаунта, кроки 0–10 (Б1 §6.3). Кличеться після `bot_status.mark_process_start` і підключення потоку. Винятків не кидає (крім скасування). Повертає `StartupReport`: `blocked` (`StartupBlock`), `anomalies` (`Anomaly`), `failure` (`StartupFailure`: `EXPECTED` — біржа, `OrderConflict`, `BotStatusConflict`, таймаут, `40P01`/`40001`/`55P03`, боти лишаються `STARTING`, повтор за викликачем; `UNEXPECTED` — будь-що інше, CRITICAL `startup_reconcile_crashed` і активні боти акаунта `ERROR`, `errored_bots`), квитки `clock_ticket` / `stream_token`, `orphans`, `foreign_orders`, `manual_orders`, `not_sent`, `resolutions`, `unknown_positions`, `closed_positions`, `closed_externally`, `stopped_bot_positions`, `protection_checks`, `leverage_lowered`, `leverage_mismatch`, `done_signals`, `expired_signals`, `confirmed` (покоління підтверджене), `resumed` (боти, що вийшли зі `STARTING`); `ok` — без блоку, збою й аномалій |
| `AccountConfigCheck`, `ReconcileClock`, `ReconcileStream`, `StartupProtection` | `startup.py` | залежності звірки: `verify_account_config` (`BybitAdapter`, не входить в `ExchangeAdapter`); `ClockGuard` (`begin_reconcile`, `check_drift`, `confirm_reconciled`, `state`); `AccountStream` (`connected_at_ms`, `begin_reconcile`, `confirm_reconciled`); PPM (`ProtectionHooks` + `check_symbol`) |
| `ORPHAN_BACKFILL_ROUNDS` | `startup.py` | 3 раунди «fill без ордера → імпорт сироти → дозавантаження символу»; далі — аномалія `ORPHAN_FILLS_UNRESOLVED` |
| `EXECUTIONS_LAG_MS` | `startup.py` | 10 с — пауза перед `CLOSED_EXTERNALLY`: журнал виконань Bybit відстає від угоди (Demo 5–9 с, T3.7) |

### Стартова звірка (`startup.py`)

| Крок | Що робить | Наслідок |
| --- | --- | --- |
| 0 | `account_trading_block(..., checked_since_ms=process_started_at_ms)`; потік підключений | інакше `StartupBlock.TRADING_BLOCKED` / `STREAM_NOT_CONNECTED`, біржа не опитується, боти лишаються `STARTING` |
| 2 | квитки `ClockGuard.begin_reconcile(str(account_id))` і `AccountStream.begin_reconcile()` — до **першого** запиту до біржі (і до кроку 1) | стрибок чи тригер під час звірки не губиться |
| 1 | `verify_account_config(symbols)` — символи ботів не `STOPPED` і `OPEN`-позицій | **будь-який** виняток — CRITICAL `account_config_invalid`, `StartupBlock.ACCOUNT_CONFIG` (рішення 0033) |
| 3 | `fetch_open_orders` (`RECONCILE`): наш `HOST_ID`, у БД немає — `import_orphan_order` (`REST`, бот символу або `None`), CRITICAL `orphan_order_imported`; чужий `HOST_ID` / `BOT_PREFIX_MALFORMED` — боти акаунта (крім `STOPPED`) `FOREIGN_HOST_ORDERS`, CRITICAL `foreign_host_orders`, ордер не чіпається; ручний — `warning` `startup_manual_order`; умовні TP/SL біржі — пропуск | статус `UNKNOWN`, ордер у БД `CREATED`/`REJECTED` чи термінальний (`FILLED`/`CANCELED`/`EXPIRED`), `clientOrderId` іншого акаунта — аномалія (CRITICAL) |
| 4 | лише ордери попереднього процесу (`created_at_ms < process_started_at_ms`; ордери цього процесу розв'язує й відправляє їхній власник — інакше другий вихід): `CREATED`-входи → `submit_order` без допуску (`NOT_SENT`); `CREATED`-виходи — лише `warning` (рішення кроку 6/PPM); `SUBMITTING`/`SUBMISSION_UNKNOWN` → `resolve_unknown(process_restarted=True)` паралельно, `Resolution.retry` — `create_order` + `submit_order(PROTECTION)` | ескалація — аномалія (бот `ERROR` робить `submission`); непередбачений виняток — далі |
| 5 | `backfill_fills` від останнього fill акаунта, записаного **до** `process_started_at_ms` (без нього — 24 год), мінус 60 с; новий fill → `ProtectionHooks.fill_recorded`; `UNKNOWN_ORDER` → `fetch_order_by_client_id` → імпорт `ORPHAN` → дозавантаження символу від найранішого з (створення, fill) мінус 60 с; fill чужого `HOST_ID` — пауза, ручного — `warning` `startup_manual_fill` | `FillIngestError`, fill, що суперечить стану ордера (знайдений після `REJECTED`), fill без ордера на біржі, сироти після 3 раундів — аномалія; збій біржі — `failure` |
| 6 | входи з fills без позиції (`positions.unlinked_entries`) → `apply_fill` (сирота з ботом — позиція бота, рішення 0039); `fetch_positions` (`RECONCILE`) проти `OPEN`-позицій БД (ТЗ §11.4): **на біржі немає** — дозавантаження fills символу від відкриття, fills закрили → `CLOSED` (`startup_position_closed_by_fills`), ні → пауза `EXECUTIONS_LAG_MS`, ще раз (розворот фіналізується лише тут; розворот при порожній біржі — аномалія `POSITION_FILLS_INCONSISTENT`), ні → свіже читання символу (`fetch_positions(symbols=[…])`: є — звіряється, а не закривається; частина fills не записалась — лишається `OPEN`, аномалія `POSITION_LEFT_OPEN`), інакше → `positions.close_externally` (у тій самій транзакції спершу перерахунок: fill виходу, щойно записаний потоком, закриває позицію fills) (`CLOSED_EXTERNALLY`, `EXTERNAL`, PnL з fills; CRITICAL `position_closed_externally`); після закриття — `check_symbol` (PPM знімає «захист погіршений» порожнього символу, T4.3); **у БД немає** (після повторного усиновлення входів символу й свіжого читання — зникла позиція нічого не змінює) — не усиновлюється, активний бот символу `PAUSED` (`UNKNOWN_POSITION`) і CRITICAL `unknown_position`, бот символу лише `STOPPED` — CRITICAL, символ без ботів — `warning` `startup_manual_position`; **SL є, а в БД не підтверджено** — `check_symbol`; `OPEN`-позиція `STOPPED`-бота — CRITICAL `stopped_bot_position`, активний бот символу `UNKNOWN_POSITION`, без нього бот → `ERROR` (`bot_status.mark_stopped_position_error`; активний бот з'явився між перевіркою й записом — аномалія `STOPPED_BOT_POSITION_UNRESOLVED`); без PPM — CRITICAL `startup_protection_not_connected` раз на прохід | інша сторона (`POSITION_SIDE_MISMATCH`), інший розмір після дозавантаження й перерахунку (`POSITION_SIZE_MISMATCH`; розмір у БД лишається з fills, рішення 0039), немає SL на біржі (`POSITION_WITHOUT_SL`) — CRITICAL і `check_symbol` (PPM негайно); вхід бота поза позицією (`ENTRY_WITHOUT_POSITION`), виходи > входів (`POSITION_FILLS_INCONSISTENT`) |
| 7 | позиції, що збіглися стороною (бот у будь-якому статусі — зниження лише зменшує ризик): плече угоди — найменше `details.leverage` записів `decision_log` `RISK`/`APPROVE` входів позиції; біржа вище → `set_leverage` (`RECONCILE`), `startup_leverage_lowered`; нижче — `startup_leverage_below_trade` (не піднімаємо); плеча угоди немає (сирота) — `startup_leverage_unknown`. `LEVERAGE_MISMATCH` знімається з бота в `STARTING`, плече якого тепер не вище за угоду (або позиції немає) | `set_leverage` впав (будь-який `ExchangeError`) — CRITICAL `leverage_mismatch`, активний бот `PAUSED` (`LEVERAGE_MISMATCH`; не аномалія) |
| 8 | сигнали `NEW`/`EXECUTING` ботів акаунта: вхідний ордер термінальний з виконанням → `DONE`; без виконання → `EXPIRED_UNEXECUTED` + `decision_log` (`ORDER`, `STARTUP_ORDER_<STATE>`); ордер живий — не чіпається; ордера немає й сигнал stale (`entry_is_stale` або від відкриття свічки входу > `DEFAULT_MAX_SIGNAL_AGE_MS`) → `EXPIRED_UNEXECUTED` + `decision_log` (`SIGNAL`, `STARTUP_SIGNAL_STALE`); свіжий — циклу бота (T5.2) | — |
| 9 | лише без аномалій: `ClockGuard.check_drift()` → `confirm_reconciled(clock_ticket)` → `AccountStream.confirm_reconciled(stream_token)`; підтверджено → `system_state.last_reconcile_at_ms` = `max(старе, зараз)` (інші поля не змінюються) | аномалії — CRITICAL `startup_reconcile_not_confirmed`, нічого не підтверджується; покоління змінилось — `startup_reconcile_generation_changed`; немає `system_state` — `NO_SYSTEM_STATE` |
| 10 | `ClockGuard.state(str(account_id)).entries_allowed`; кожен бот у `STARTING` без `SUBMITTING`/`SUBMISSION_UNKNOWN` → `bot_status.resume_from_reconcile` (без причин — `RUNNING`, з причинами — `PAUSED`) | годинник блокує — `startup_clock_blocks_entries`, боти лишаються `STARTING` (вихід — T4.5) |

Повторна звірка нічого не дублює (`client_order_id UNIQUE`, `exec_id UNIQUE`; гонка імпорту — `warning`
`startup_orphan_already_recorded`; позиції й сигнали — OCC / умовний `UPDATE`). Статуси ботів — окремими транзакціями
модуля статусів; позиції — транзакціями з повтором на `40P01`/`40001`/`55P03`/`23505` (гонка з PPM), у порядку
блокувань PPM; `system_state` — окремою транзакцією лише з `last_reconcile_at_ms`. Стан **відомих** ордерів (активний
у БД, а на біржі вже скасований/виконаний без fills, урізаний вихід) крок 3 не звіряє — це REST-звірка ордерів T4.5;
до неї такий ордер лишається «в дорозі» (gate блокує входи консервативніше, Emergency Stop крок 6 чекатиме).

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
| T4.4 | `[x]` | Звірка при старті: `startup.py`, кроки 0–10 (допуск, квитки, конфігурація акаунта, відкриті ордери й сироти, невизначені ордери, fills, позиції за ТЗ §11.4, плече, незавершені сигнали, підтвердження, вихід зі `STARTING`; класифікація збоїв) |
| T4.5 | `[ ]` | Періодична звірка і розрив WS |

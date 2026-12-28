# Блок Б1 · Події біржі, ризик, захист, звірка

**Задача-накидка:** T4.0. **Задачі блоку:** T3.5, T4.1–T4.6 (порядок — розділ 9). **ТЗ:** §4.3, §5.5, §6–§11.
**Рішення:** 0027, 0028, 0029, 0031, 0036, 0038, 0039, 0041.

Документ — контракт між задачами блоку: хто шле події, хто їх обробляє, хто володіє станами, що блокується при
збої. Коду й сигнатур тут немає: назви модулів і функцій — орієнтир, остаточні імена визначає задача.

- Якщо реалізація відходить від документа, документ оновлюється в тій самій задачі.
- Позначка `> Заплановано: T<ID>` знімається, коли задача стає `[x]`.
- Уся поведінка в розділах 3–8 запланована; задача вказана в позначці розділу або в колонці «Задача».

## 1. Межі

- **Процес.** Усе в блоці працює лише в торговому процесі. Він тримає single-instance lock
  (`app/core/instance_lock.py`) і має ключі. Воркер і колектор не торгують.
- **Рівні:**
  - процес — `ClockGuard` (`app/data/time_sync.py`), rate limiter;
  - акаунт (`exchange_accounts`) — приватний потік, покоління звірки, звірка, монітор лімітів, `system_state`,
    Emergency Stop, лок входів;
  - бот — статус, `asyncio.Lock` бота (цикл, T5.1);
  - символ — черга задач PPM.
- **Поза блоком:**
  - T3.6 — `HOST_ID` у `Settings`, ключі, прив'язка «адаптер ↔ акаунт ↔ режим»;
  - T3.8 — черга лімітера на акаунт (виконано, рішення 0034): 429 / `10006` одного UID ставить на паузу лише чергу
    цього акаунта; T4.8 (рішення 0042) — `PROTECTION` цієї черги паузу не чекає, звірка і дані чекають. T3.11 —
    IP-бан і `10018` ставлять на паузу всі черги лише свого хоста Bybit, включно із захистом (бан Testnet чи Demo
    не зупиняє SL Live). Адаптер акаунта будується на `limiter.for_account(account_id, host=PRIVATE_HOSTS[mode])`
    єдиного лімітера торгового процесу;
  - T5.1–T5.4 — життєвий цикл бота, цикл свічки й публічний потік закритих свічок (споживач — T5.2),
    `entry_timeout_s`, `MODEL_SWAP`. Контракт — `docs/architecture/b2-bot.md` (T5.0);
  - T5.6 — Telegram;
  - T6.2 — API небезпечних дій і `MANUAL_TEST`-входи.

## 2. Компоненти

| Компонент | Модуль (орієнтир) | Задача |
| --- | --- | --- |
| Приватний WS Bybit, детектор «тиші» (ping/pong, `ws_stale_s`) → `PrivateStreamLost` | `app/exchange/bybit_private_ws.py` (склейка — `BybitAdapter.subscribe_private_stream`) | T3.5 |
| Супервізор акаунта: потік, диспетчер, покоління звірки, запуск `EquityRecorder.run()` | `app/reconcile/stream.py` | T3.5 |
| Модуль статусів бота (граф §6.1 + OCC) | `app/trading/bot_status.py` | T3.5 |
| `RiskGate` (pre-trade §8.4, допуск входу) | `app/risk/gate.py` | T4.1 |
| Монітор лімітів акаунта (`risk_status`, паузи §8.5) | `app/risk/monitor.py` | T4.2 |
| Position Protection Manager | `app/protection/manager.py` | T4.3 |
| Стартова звірка | `app/reconcile/startup.py` | T4.4 |
| Спільні кроки звірки (3, 4 — невідправлені входи, 5 — допоміжне, 6, 7, 9–10), стан відомих ордерів | `app/reconcile/common.py` | T4.4, T4.5 (є) |
| Правило «стан ордера біржі → БД» (одне для `OrderUpdate` і REST-звірки) | `app/reconcile/orders.py` | T3.5, T4.5 (є) |
| Періодична звірка (є); крок 7а будить виконавця time-stop акаунта (`app/trading/time_stop.py`, T5.3 2/3) | `app/reconcile/periodic.py` | T4.5, T5.3 |
| Emergency Stop | `app/protection/emergency.py` | T4.6 |

Блок змінює `submission.py` у чотирьох місцях (і `order_state.begin_submission` — перевірку статусу акаунта, T4.2):
- допуск gate прокидається в `begin_submission` (`submit_order(..., permit=)`; `order_state.create_order` /
  `begin_submission` вимагають його для входу, T4.1, рішення 0036);
- `_bot_error` переходить на модуль статусів (T3.5);
- тригер `RECONCILING` при `SUBMISSION_UNKNOWN` (T4.5, є: `submit_order(..., reconcile=AccountStream.trigger)`, причина
  `submission_unknown`; збій тригера — CRITICAL, розв'язання йде далі; PPM і стартова звірка передають свій тригер);
- повторна перевірка «Emergency Stop / статус бота / статус акаунта» між write-ahead і `place_order` входу (T4.6, є:
  `_entry_send_block`; акаунт не `NORMAL` теж блокує, збій перевірки — не відправляти, рішення 0041) і скасування з write-ahead `PENDING_CANCEL` (`cancel_order`, T4.6).

Решта наявного коду лише споживається:
- `order_state.py`, `fills.py`, `pnl.py`;
- `app/risk/equity.py`, `ledger.py`, `limits.py`, `sizing.py`;
- `ClockGuard`, `entry_block`.

## 3. Події та маршрутизація

На кожен акаунт відкрита одна підписка `subscribe_private_stream()` (order, execution, position, wallet). Потік
ненадійний за контрактом: події дублюються, губляться й приходять не по порядку. Тому **жодна подія не є єдиним
джерелом стану**: кожна має REST-дублер у звірці.

| Подія | Обробник | Ідемпотентність / дубль | Пропуск ловить |
| --- | --- | --- | --- |
| `StreamConnected` | супервізор: **покоління + 1**, позначка «потік з `connected_at_ms`» (момент підтвердження підписок), REST-звірка | нова звірка | — |
| `FillUpdate` | `fills.ingest_fill(WS)`; `RECORDED` → `EquityRecorder.request()` і задача PPM символу | `exec_id UNIQUE` → `DUPLICATE` | `backfill_fills` після кожного підключення — від REST-горизонту (час попереднього успішного дозавантаження; перший раз — останній fill акаунта в БД) з перекриттям 60 с; адресне — за символом, коли `OrderUpdate` показує більше виконаного, ніж fills у БД |
| `OrderUpdate` | ордер акаунта за id біржі, далі за `clientOrderId`; `exchange_target` → `transition_order(WS)` з актуальним ref лише для `OPEN` і `CANCELED` (`SUBMITTING` + «Cancelled» — `OPEN → CANCELED`); `FILLED`/`PARTIALLY_FILLED` веде `fills` (виняток — `Filled` reduceOnly-виходу, урізаного біржею до позиції: `→ FILLED`, коли fills досягли `qty` біржі, рішення 0035), `REJECTED` — `submission` (повтор виходу, сигнал). Біржа показує більше виконаного, ніж fills у БД (і для ордера біржі без `orderLinkId`), — адресне дозавантаження за символом; лаг лишився — тригер. Невідомий ордер бота; розбіжність символу/сторони/`reduceOnly`/id/`clientOrderId`; статус `UNKNOWN`; факт біржі про ордер у `CREATED`/`REJECTED` — тригер звірки й CRITICAL; ручний з власним id — пропуск | застарілий статус — без переходу; `OrderConflict` — перечитати й повторити | REST-звірка ордерів |
| `PositionUpdate` | задача PPM символу (є `stop_loss`, розмір; `None` — закрито). Кадр без SL для захищеної позиції — лише привід для свіжого REST-читання (6.2, рішення 0072) | читання стану | `fetch_positions` у звірці |
| `BalanceUpdate` | лише `EquityRecorder.request()` | — | `EquityRecorder` щохвилини |
| `PrivateStreamLost` | супервізор: тригер звірки (розділ 4), реконект з backoff + jitter | — | — |

Правила:
- **Обробник лише записує й ставить задачу.** Довгі дії (повтори SL, примусове закриття, розв'язання) виконує задача
  PPM символу або звірки, а не диспетчер. Тому fill одного символу не чекає на SL іншого.
- **Порядок обробки.** FIFO в межах акаунта. Обробник, що впав, ставить акаунт у звірку, а подія не губиться
  мовчки.
- **Аномалії fills** — `FillMismatch`, `FillOverflow`, `UNKNOWN_ORDER`, `FillIngestError`, `contradicts_order_state`:
  тригер звірки й CRITICAL (рішення 0031 п. 7).
- **Fill входу → PPM символу**, з якого б джерела він не прийшов: WS, `backfill_fills` чи fills імпортованого
  `ORPHAN`.
- **Після реконекту:**
  1. `ClockGuard.request_recheck(reason="private_ws_reconnect")`;
  2. `backfill_fills` з перекриттям від REST-горизонту;
  3. повна REST-звірка, яка стартує не раніше `connected_at_ms` (`reconcile_requested`, T4.5).

  `reconcile_requested` ставиться вже на підключенні, тож звірка може стартувати раніше, ніж закінчиться
  дозавантаження (п. 2): тому вона дозавантажує fills сама (розділ 6.3, крок 5).
- **Реалізація (T3.5):** `app/reconcile/stream.py` — `AccountStream` (читач, FIFO-диспетчер, `EquityRecorder.run()`),
  `begin_reconcile()` / `confirm_reconciled()` / `entries_confirmed` для T4.1, T4.4, T4.5, `ProtectionHooks` для T4.3,
  `guard_clock` / `clock_jump_handler` для `ClockGuard.run`. Підключеність і покоління змінює читач синхронно (черга
  диспетчера не відкладає блок входів), REST-дозавантаження — окрема черга, зупинка супервізора блокує входи.
  Запуск у торговому процесі — T5.1 (`app/trading/runtime.py`, під наглядом із перезапуском, b2 §4).

> Реалізовано: T3.5 (потік, супервізор, диспетчер), T4.3 (PPM-задачі: `ProtectionManager` реалізує `ProtectionHooks`),
> T4.5 (звірка за тригером: `PeriodicReconcile` знімає `reconcile_requested` перед проходом). Запуск у процесі — T5.1 (є).

## 4. Стани та їхні власники

| Стан | Де | Хто вмикає | Хто знімає | Блокує | Не блокує ніколи |
| --- | --- | --- | --- | --- | --- |
| Покоління звірки акаунта | пам'ять супервізора | кожен тригер (розрив WS, `StreamConnected`, `SUBMISSION_UNKNOWN`, стрибок годинника, аномалія fills, старт процесу) | успішна звірка, що почалась у тому самому поколінні | нові входи акаунта (`RiskGate`, п. 1) | SL, закриття, Emergency Stop |
| `RECONCILING` | `bots.status` | ті самі тригери, через модуль статусів | звірка (умови нижче) | нові входи | SL, закриття, Emergency Stop |
| `STARTING` | `bots.status` | старт процесу (T4.4) / старт бота (T5.1) | стартова звірка (умови нижче) | нові входи | SL, закриття |
| `PAUSED` + `pause_reasons` | `bots` | монітор (`DAILY_LOSS`, `COOLDOWN`), звірка (`UNKNOWN_POSITION`, `FOREIGN_HOST_ORDERS`, `LEVERAGE_MISMATCH`), `instrument_status` | за таблицею §6.1 | нові входи | SL, закриття |
| `ERROR` | `bots.status` | `submission` (ескалація), PPM (захист не вдався), непередбачений збій звірки | лише вручну (T6.2) | нові входи | SL, закриття |
| `EMERGENCY_STOP` | `bots.status` + `system_state.emergency_run_id` | Emergency Stop, крок 1 | лише вручну (`release_emergency_stop`), після `COMPLETED` і чистої звірки + `audit_log` `emergency.release`; боти → `STOPPED` | усе, крім закриття **і постановки/відновлення SL** (рішення 0031 п. 5) | закриття, SL, верифікацію |
| `risk_status` | `system_state` | монітор лімітів (єдиний писач, статичний тест) | `RESTRICTED` → `NORMAL` на першому знімку нової доби UTC; `HALTED` — лише вручну (`release_halted`) після `RELEASED` Emergency Stop, зі скиданням якорів | `RESTRICTED`, `HALTED`: нові входи; перехід у `HALTED` запускає Emergency Stop | виходи `reduceOnly` |
| `ENTRY_FILLED_UNPROTECTED` | `positions.protection_status` | PPM, перший fill входу | PPM: біржа підтвердила SL | нові входи акаунта | захист, примусове закриття |
| Захист погіршений (SL зник, рух SL не вдався, закриття не вдалося, §9.4) | пам'ять PPM символу; після рестарту — `start()` PPM і звірка | PPM | PPM: SL підтверджено (і цільовий SL підтягування) | нові входи акаунта | повтори SL |
| `SUBMITTING` / `SUBMISSION_UNKNOWN` | `orders.state` | `submission` | `resolve_unknown` | нові входи бота | `reduceOnly`, SL, Emergency Stop |
| Годинник | `ClockGuard` | стрибок/дрейф > 1 с, recheck | вимір і `confirm_reconciled(ticket)` | нові входи | захист, закриття |

**Модуль статусів бота** (рішення 0031):
- Це **єдине місце**, що пише `bots.status` і `pause_reasons`. Переходи задані таблицею, запис — через OCC
  `UPDATE … WHERE version`. Програна гонка — перечитати й повторити.
- **Сила статусів:** `EMERGENCY_STOP` > `ERROR` > `STARTING`/`RECONCILING` > `PAUSED` > `RUNNING`. Слабший тригер не
  перезаписує сильніший статус. Причина паузи дописується за будь-якого статусу. `STOPPED` не змінюють тригери звірки,
  ризику й Emergency Stop: інакше порушиться `uq_bots_account_id_symbol_active`. Єдиний виняток — `OPEN`-позиція
  `STOPPED`-бота (розділ 6.3, крок 6).
- **Тригер звірки:** `RUNNING`/`PAUSED` → `RECONCILING`; `STARTING` і `RECONCILING` лишаються, але покоління росте.
- **Старт процесу (T4.4):** до запуску потоку й циклів `RUNNING`/`PAUSED`/`RECONCILING` → `STARTING` з тими самими
  причинами (`bot_status.mark_process_start`, усі боти акаунта). `ERROR`, `EMERGENCY_STOP` і `STOPPED` не змінюються.
- **Умови виходу** з `RECONCILING` і з `STARTING`. Мають виконуватися всі разом:
  - звірка акаунта пройшла успішно;
  - вона почалась у поточному поколінні, і поки вона йшла, покоління не змінилось;
  - потік підключений, `connected_at_ms` ≤ початок звірки;
  - у бота немає `SUBMITTING` / `SUBMISSION_UNKNOWN`;
  - `ClockGuard.state(account).entries_allowed`.
- **Куди виходить бот** — у попередній статус: `pause_reasons` порожній → `RUNNING`, інакше → `PAUSED`. CHECK-и
  `running_has_no_reason` / «`PAUSED` має причину» роблять це однозначним, окрема колонка не потрібна.
- **Вікно між перевіркою й записом** закриває `RiskGate`: він сам вимагає «підтверджене покоління = поточне»
  (розділ 5, п. 1). Статус у БД — для людини й наступного старту, а не єдиний бар'єр.
- **Хто переходить на модуль у T3.5:** `submission._bot_error` і `instrument_status.py`. T5.1 додає
  `STOPPED → STARTING`, ручні `PAUSED ⇄ RUNNING` і `→ STOPPED`.

> Реалізовано: T3.5 (модуль статусів `app/trading/bot_status.py`, покоління, тригери WS і `ClockGuard.run(on_jump=...)`
> через `guard_clock`; завершення `ClockGuard.run` — блок входів), T4.4 (старт процесу, вихід зі `STARTING` після стартової
> звірки, `OPEN`-позиція `STOPPED`-бота → `ERROR`), T4.5 (тригер `SUBMISSION_UNKNOWN`; вихід із `RECONCILING` і зі
> `STARTING` періодичною звіркою — `_resume` з перевіркою покоління до й після запису кожного бота: тригер між
> перевіркою й комітом повертає бота в `RECONCILING`), T4.6 (`EMERGENCY_STOP`: крок 1 — `mark_account_emergency_stop`,
> вихід у `STOPPED` — `mark_emergency_released` після `RELEASED`). Реалізовано: T4.2 (`risk_status`, `DAILY_LOSS`, `COOLDOWN`), T4.3 (`ENTRY_FILLED_UNPROTECTED`,
> «захист погіршений»).

## 5. `RiskGate`

Єдиний шлях до ордера, що збільшує експозицію. Виходи `reduceOnly`, SL і Emergency Stop через gate не проходять і
ним не блокуються.

**Допуск** (`EntryPermit`, `app/risk/permit.py`, рішення 0036). Gate видає допуск: акаунт, бот, `signal_id`, бік,
розмір, вхід, SL/TP, плече, версія `risk_config`, термін дії (`RISK_PERMIT_TTL_MS` = 5 с, монотонний годинник).
- Допуск лише в пам'яті процесу й одноразовий: `create_order` входу без нього — `PermitError`, нічого не записано;
  ордер звіряється з допуском дослівно (акаунт, бот, сигнал, символ, бік, кількість, SL, TP; ціна limit-входу — не
  гірша за ціну входу допуску; вхід бота — лише з сигналом) і прив'язується до нього; той самий запис пише
  `decision_log` (`RISK`, `APPROVE`). Вихід із переданим допуском не блокується: допуск ігнорується з логом error.
- `begin_submission` вимагає допуск саме цього ордера, не прострочений і не використаний; інакше —
  `SubmissionBlocked` (`no_risk_permit` / `risk_permit_invalid`) і `NOT_SENT`. Після коміту `SUBMITTING` допуск
  гаситься, лок входів звільняється.
- Видає допуск лише gate (`issue_entry_permit` — тільки в `app/risk/gate.py`, статичний тест). Обхідних прапорців
  немає.
- `MANUAL_TEST`-входи (не Live, без сигналу) ідуть через `RiskGate.admit_manual` (T6.2): допуск без сигналу, стоп —
  частка ціни, без take-profit і time-stop. Live відмовляє gate і CHECK БД.

**Локи.** Порядок захоплення: лок бота (цикл, T5.1) → **лок входів акаунта** → рядок бота в БД (`check_entry_allowed`).
- Лок входів (`AccountStream.entry_lock` — у супервізорі, один на акаунт, тож його ділять і кілька екземплярів
  `RiskGate`) тримається від читання біржі до коміту write-ahead (`async with gate.admit(request)`). Під ним:
  1. `fetch_balance` / `fetch_positions` / `fetch_ticker` (котирування й funding; і символів, де БД бачить позиції чи
     входи) / `fetch_risk_limit_tier1` — мережа, поза транзакцією, пріоритет `RECONCILE`, разом не довше
     `max_signal_age_ms`; «зараз» для перевірок віку — після мережі;
  2. читання БД;
  3. рішення;
  4. `create_order` + `begin_submission`.
- `place_order` входу — після звільнення локу, з пріоритетом `RECONCILE` (ніколи не `PROTECTION`: `submit_order`
  входу з `PROTECTION` закриває вхід `NOT_SENT` і кидає `ValueError`, T5.2).
- PPM, закриття, Emergency Stop і диспетчер лок входів **не беруть**.

**Позиції акаунта** — гірше з двох джерел:
- біржа: `fetch_positions` під локом, бо біржа — джерело фактів;
- БД: `OPEN`-позиції + вхідні ордери в дорозі (`CREATED`, `SUBMITTING`, `SUBMISSION_UNKNOWN`, `OPEN`,
  `PARTIALLY_FILLED`, `PENDING_CANCEL`) + вхідні ордери з `filled_qty > 0 AND position_id IS NULL` (PPM пише
  `orders.position_id` входу, коли створює позицію). Останні рахуються ще й як незахищена позиція для п. 3. Ордери
  біржі (`origin = 'EXCHANGE'`: ручні угоди без `orderLinkId`, ліквідації) не рахуються: `position_id` їм не пише
  ніхто, а їхню позицію бачить біржа (рев'ю T4.1).

Ці позиції йдуть у `open_positions` і `current_notional`.

**Перевірки §8.4 у порядку.** Перша відмова — код у `risk_events` і `decision_log`; будь-який виняток — відмова
(`RISK_ERROR`). Перевірки 0 і «покоління підтверджене» робляться ще й до мережі: без них біржа не опитується.

| № | Перевірка | Джерело |
| --- | --- | --- |
| 0 | lock процесу (`ensure_held()`) | `InstanceLock` |
| 1 | бот `RUNNING`; `emergency_run_id` порожній; `risk_status` = `NORMAL`; `HOST_ID` = `allowed_host_id`; покоління звірки акаунта підтверджене **цим процесом** | `bots`, `system_state`, `Settings` (T3.6), супервізор |
| 2 | gate сам читає рядок `signals` за `signal_id`: `decision = ENTER`, статус `NEW`/`EXECUTING`, не stale за ТЗ §5.5 (`entry_is_stale`: `computed_at_ms − entry_candle_open_time_ms` ≤ `max_signal_age_ms`, як у бектесті) і від відкриття свічки входу до рішення ≤ `max_signal_age_ms`, `model_version` = модель бота, `feature_schema_hash` = схема моделі; версії бібліотек і `preprocessing_version` моделі = рантайм (та сама перевірка, що в `assert_runtime`); статус моделі торгує в режимі — зі свіжої сесії, не `LoadedModel.db_status`; немає відкритих `data_gaps` у вікні фіч рядів, які читає модель: свічки — завжди, дериватив моделі — у вікні своєї фічі, невідомий набір джерел — усі ряди (`app/risk/entry_gaps.py`, T4.9, рішення 0061) | `signals`, `models`, `data_gaps` |
| 2а | годинник `ClockGuard.state(str(account_id)).entries_allowed`; інструмент `entry_block`; інтервал funding 480 хв — у кеші й у щойно прочитаному тікері (T2.31, рішення 0073) | `ClockGuard`, `instruments`, `fetch_ticker` |
| 3 | немає `ENTRY_FILLED_UNPROTECTED`, «захист погіршений», виконаних входів без позиції (крім ордерів біржі `EXCHANGE`) і позицій біржі без SL на символах ботів акаунта | `positions`, PPM, `orders`, `fetch_positions` |
| 4 | ліміти §8.2 — `assess_entry` | `limits.py`, `sizing.py` |
| 4а | slippage котирування до ціни сигналу (`check_entry_slippage`); SL/TP — від котирування | `limits.py` |
| 5 | немає `SUBMITTING` / `SUBMISSION_UNKNOWN` | `orders` |
| 6 | `last_reconcile_at_ms` не старший за `max_reconcile_age_s`; знімок капіталу не старший за `equity_snapshot_max_age_s` | `system_state`, `equity_snapshots` |

**Входи `assess_entry`:**
- `total_equity`, `wallet_balance` — живий `fetch_balance`;
- пік і початок дня — з останнього **узгодженого** знімка;
- `check_drawdown` / `check_daily_loss` за живим equity лише **блокують вхід**, статусу не змінюють (розділ 6.1);
- `trades_today` — вхідні fills акаунта від 00:00 UTC;
- `consecutive_losses` і `bars_since_last_loss` — із закритих позицій бота (`next_consecutive_losses`, чистий PnL),
  бари — `check_cooldown` з `limits.py`;
- funding і бік — якщо задано `max_funding_rate_abs`;
- `entry_is_maker = False`;
- MMR і `mm_deduction` — тир 1 (`fetch_risk_limit_tier1`); `max_notional_per_symbol_usd` стискається до межі тиру 1,
  номінал вище неї — `RISK_RISK_LIMIT_TIER`;
- вхід — котирування (лонг ask, шорт bid), SL/TP — від нього за `target_params` моделі; витрати — `cost_model`
  моделі; ATR і опорну ціну сигналу (`open[t]`) дає цикл бота (T5.2) з даних режиму бота;
- `rule_only` у Live — мінімальний легальний лот (`minimum_legal_qty`) з перевіркою ліквідації.

**Інші правила:**
- Немає рядка `system_state` або якорі ≤ 0 → відмова.
- `risk_config` — остання версія акаунта (`model_validate_json`); послаблення — лише з `confirmed_audit_id`.
  Рядок не прочитати → відмова, а будь-яке збереження поверх нього — послаблення (рішення 0079).
- Немає знімка поточної доби UTC (знімок учорашній) → `RISK_EQUITY_STALE`.
- Коди причин: `RISK_LOCK`, `RISK_BOT_NOT_RUNNING`, `RISK_EMERGENCY_STOP`, `RISK_HALTED`, `RISK_RESTRICTED`,
  `RISK_HOST_MISMATCH`, `RISK_RECONCILE_PENDING`, `RISK_SIGNAL_STALE`, `RISK_SIGNAL_INVALID`, `RISK_MODEL_STATUS`,
  `RISK_DATA_GAP`, `RISK_CLOCK`, `RISK_INSTRUMENT`, `RISK_UNPROTECTED`, `RISK_RISK_LIMIT_TIER`,
  `RISK_UNRESOLVED_ORDER`, `RISK_RECONCILE_STALE`, `RISK_EQUITY_STALE`, `RISK_CONFIG`, `RISK_ERROR` і коди
  `assess_entry` (`app/risk/README.md`, розділ «RiskGate»).
- Перевірка 5 — на рівні **акаунта** (будь-який ордер акаунта в `SUBMITTING` / `SUBMISSION_UNKNOWN`), а не лише бота:
  консервативніше за §8.4.

> Реалізовано: T4.1 (`app/risk/gate.py`, `app/risk/permit.py`, `app/risk/config.py`). Викликає gate цикл бота — T5.2;
> «захист погіршений» (`ProtectionState.degraded`) реалізує PPM (`app/protection/manager.py`, T4.3).

## 6. Монітор лімітів, PPM, звірка, Emergency Stop

### 6.1. Монітор лімітів акаунта
> Реалізовано: T4.2 (`app/risk/monitor.py`, міграція 0010, рішення 0038). Запуск у торговому процесі — T5.1 (є,
> `AccountStream(risk_monitor=)`), протокол Emergency Stop — T4.6.

- **Коли працює.** Лише на **узгодженому** знімку `EquityRecorder` (`RECORDED`, журнал наздогнав баланс, якорі —
  `next_anchors`) і **в тій самій транзакції**, що записує знімок: записаний знімок завжди оцінений. `BalanceUpdate` і
  живий баланс статус не змінюють і пік у БД не пишуть. Інакше виведення при `JOURNAL_BEHIND` дало б хибний `HALTED`
  (рішення 0029 п. 4, 8).
- **Статус** — ті самі чисті функції, що в бектесті: `risk_status_at_new_day` (доба знімка пізніша за добу останньої
  зміни статусу), потім `next_risk_status` (`check_drawdown` → `HALTED`, `check_daily_loss` → `RESTRICTED`). У межах доби
  статус лише посилюється. Рядок `system_state` — `FOR UPDATE`, запис з `version + 1`, подія `risk_events`
  `STATUS_CHANGE`.
- **Просадка** → `HALTED`. Emergency Stop (`trigger = RISK_HALTED`) запускається **лише на переході**, а не на кожному
  знімку; активний запуск акаунта (напр. з UI) продовжується, другий не створюється. `risk_status = HALTED`, рядок
  `emergency_runs` і `emergency_run_id` пишуться **в одній транзакції** зі знімком (крок 1 Emergency Stop). Тригер
  `ctb_system_state_guard()` не дає `HALTED` без `emergency_run_id`. Після коміту монітор будить задачу Emergency Stop
  (`EmergencyWaker`, T4.6; до неї — CRITICAL `emergency_stop_requested`). Крок 1 — спільна функція
  `app/protection/emergency.active_or_new_run` (нею ж користується PPM, T4.3).
- **Застарілий знімок** (тривалий `JOURNAL_BEHIND`): якщо живий drawdown досягає ліміту, а узгодженого знімка немає —
  CRITICAL `risk_drawdown_unconfirmed` (не частіше ніж раз на 5 хв). Статус не змінюється, входи заблоковані
  (`RISK_EQUITY_STALE`), позиції під SL. Залишковий ризик: до узгодження `HALTED` і Emergency Stop не спрацюють.
- **Денний ліміт** (`check_daily_loss`) → `RESTRICTED`, боти акаунта (крім `STOPPED`) `PAUSED` (`DAILY_LOSS`) через модуль
  статусів, окремими транзакціями після коміту знімка, **на кожному знімку**: бот, стартований при `RESTRICTED`,
  отримує `DAILY_LOSS` на найближчому знімку (вхід до того блокує gate, `RISK_RESTRICTED`). Примусового закриття
  позицій немає (рішення 0038).
- **Новий день о 00:00 UTC** → `NORMAL` на першому знімку нової доби, `DAILY_LOSS` знімається. `HALTED` сильніший за
  `RESTRICTED`, тож північ його не знімає. Якщо той самий знімок нової доби знову за лімітом, статус лишається
  `RESTRICTED`, але час зміни — нова доба.
- **Наближений початок дня** (через проміжок без знімків) — лише `PAUSED`, без примусового закриття й без `HALTED`
  (рішення 0029 п. 7): виконується автоматично, бо денний ліміт ніколи не закриває позицій (рішення 0038).
- **Серія збитків** (`loss_streak` із закритих позицій бота — як `RiskGate`; `CLOSED_EXTERNALLY` — завжди збиток, рішення
  0040; бари — до відкриття поточного бару) → бот
  `PAUSED` (`COOLDOWN`, область — бот, ТЗ §8.5), подія `LIMIT_TRIGGERED` `RISK_COOLDOWN`. Причину знімає
  `check_cooldown` з барами від закриття збиткової угоди. Перевіряється на кожному знімку (знімок після fill виходу).
- **`ValueError` / `LookupError`** (немає `system_state` чи `risk_config`, зіпсовані якорі) → статус не змінюється, знімок
  записується, `AccountStream.block_entries` (входи акаунта до рестарту) + CRITICAL `risk_monitor_failed`. Збій БД —
  транзакція знімка відкочується (`equity_snapshot_failed`), застарілий знімок блокує входи.
- **Вхід, допущений за мить до `HALTED`/`RESTRICTED`:** `begin_submission` у транзакції write-ahead входу читає
  `system_state` під `FOR SHARE` (монітор пише під `FOR UPDATE`): акаунт не `NORMAL` чи з активним Emergency Stop —
  `SubmissionBlocked` (`risk_restricted` / `risk_halted` / `emergency_stop`), `NOT_SENT`. Інакше вхід уже `SUBMITTING`, і
  Emergency Stop його бачить (§6.4, крок 6).
- **Депозит між знімками** маскував би денний збиток у gate (живий equity з депозитом, початок дня зі знімка): gate
  відмовляє `RISK_EQUITY_STALE` (`wallet_moved_since_snapshot`), поки гаманець біржі ≠ гаманцю останнього знімка.
- **Вихід із `HALTED`** — `release_halted`: лише після `RELEASED` Emergency Stop, з підтвердженим `audit_log`
  `risk.halted.release`; пік і початок дня скидаються на equity біржі (знімок із `confirmed_audit_id`), статус `NORMAL` —
  однією транзакцією. Перезакріплення при `equity_snapshots_stalled` — `reanchor_equity` (`risk.anchors.reset`), статус не
  змінюється. Обидві дії відмовляють, поки гаманець біржі ≠ `cash_balance` останнього запису журналу (`journal_behind`).
  Умови виходу з `HALTED` і перезакріплення дублюють тригери БД (міграції 0010, 0011): вихід — лише без жодного
  не-`RELEASED` запуску акаунта, `emergency_run_id` активного запуску не знімається, перезакріплений знімок — лише з
  піком = початком дня = equity. API — T6.2.
- `adjust_equity_anchors` у живому шляху замінено на `next_anchors` (рішення 0029).

### 6.2. Position Protection Manager
> Реалізовано: T4.3 (`app/protection/manager.py`, `positions.py`, `emergency.py`). Підключення в торговому процесі
> (`AccountStream(protection=)`, `RiskGate(protection=)`, `start()`) — T5.1 (є); виклик `check_symbol` зі стартової звірки — T4.4
> (є), з періодичної — T4.5;
> трейлінгу (стратегії руху SL) немає — лише `tighten_stop_loss` з перевіркою напряму.

- **Черга на символ.** `ProtectionManager` — один на акаунт; на кожен символ — одна черга задач, яку виконує одна
  задача asyncio строго по одній (це і є «лок символу»: окремий `asyncio.Lock` не потрібен). Трейлінг, відновлення,
  перевірка розміру й захист нової позиції йдуть по черзі; довга задача символу не затримує інші символи. Напрям руху
  SL перевіряється до виклику, і SL рухається лише в бік меншого ризику. Задача, що впала з винятком (збій БД тощо),
  — CRITICAL, «захист погіршений» і повторна перевірка символу. **Усі** проблемні повтори символу (збій задачі, біржа
  не бачить позиції, протилежна сторона, розмір ≠ fills, позиція не читається, збій усиновлення входу) — одна серія:
  пауза 250 → 500 → 1000 → … мс до `protection_retry_s`, CRITICAL і тригер звірки — раз на серію; серія скидається,
  лише коли символ знову здоровий (SL підтверджено, позицію закрито, позиції немає). Fills, записані дозавантаженням
  самого PPM, — швидка перевірка символу (вхід без позиції підхопить усиновлення). Прибирання після закриття (залишкові
  умовні ордери) — окрема задача поза чергою. Виклики біржі в черзі поза вікном дедлайну (перевірка, відновлення й рух
  SL, мережева частина дозавантаження fills) обмежені `CALL_BUDGET_MS` (2 с): не вклалися — «не підтверджено» й
  повтор, черга не тримається повільною біржею.
- **Позиція** (`positions.py`).
  - Перший fill входу (з будь-якого джерела, розділ 3) → PPM створює `positions`: `OPEN`,
    `ENTRY_FILLED_UNPROTECTED`, `unprotected_since_ms` = час fill біржі; запізнілий раніший fill входу зсуває відлік
    лише назад.
  - Кеш позиції — лише з fills (`track_position`: fills символу від першого входу, поки нетто не повернеться в 0).
    Писачі позиції — тільки PPM і звірка (статичний тест).
  - PPM записує `orders.position_id` вхідного ордера (`order_state.link_position`) в одній транзакції зі вставкою
    `positions`. Ордер біржі (`EXCHANGE`, спрацювання TP/SL) отримує `position_id` відкритої позиції символу; позицію
    він не відкриває ніколи (невідома експозиція — звірка). Вхід проти відкритої позиції іншої сторони чи бота —
    CRITICAL і тригер звірки.
  - **Запізнілий fill** (знайдений backfill-ом, дедлайн уже минув): перед будь-якою дією — одне REST-читання позиції
    з повним бюджетом `DEADLINE_READ_MS`. Ненульовий `stop_loss` → одразу `PROTECTED`, закриття не потрібне.
  - **Вхід із fills, але без позиції** (збій чи рестарт між записом fill і позиції; предикат той самий, що в `RiskGate`:
    `filled_qty > 0 AND position_id IS NULL`) — `start()` і кожна перевірка символу створюють позицію з fills, далі —
    як для нового fill. Збій одного входу не зупиняє перевірку відкритої позиції символу. Вхід, що не вкладається в
    позицію бота (`ORPHAN` без бота, вхід проти відкритої позиції) — CRITICAL і звірка один раз на ордер. Предикат —
    `positions.unlinked_entries` (спільний для PPM і звірки). Сирота з ботом символу усиновлюється, як вхід бота
    (рішення 0039): SL підтверджується з позиції біржі, ціни SL для постановки в неї немає — інакше примусове закриття.
- **Захист.**
  - Нативний TP/SL — у запиті входу (`tpslMode=Full`, SL за `MarkPrice`).
  - Перша постановка (fallback) — ціна SL з `orders.sl_price` входу. Відновлення зниклого SL — з останнього
    підтвердженого `positions.sl_price`, бо `orders.sl_price` після трейлінгу означав би відсунути SL.
  - Підтвердження — лише ненульовий `stop_loss` позиції з WS/REST.
  - Ідемпотентність `set_position_protection` порівнює ціни, не тип тригера. Після `RateLimited` лімітер повторює
    запис на старому читанні, тому перед кожним записом позиція перечитується.
- **Дедлайн** (рішення 0031 п. 4). Задача захисту нової позиції — це і таймер: `unprotected_since_ms +
  protection_timeout_s`, спрацьовує й без подій (і після рестарту — `start()` перевіряє всі `OPEN`-позиції).
  - До 3 повторів `set_position_protection` (`SL_RETRIES`, backoff 250 → 500 → 1000 мс) вкладаються у вікно до
    `дедлайн − DEADLINE_READ_MS (1 с) − SEND_MARGIN_MS (1,5 с)`; запас — на write-ahead ордера закриття, чергу лімітера
    й розсинхрон годинника до 1 с. Кожен виклик біржі обмежений залишком вікна. Повтори вичерпано раніше — закриття
    раніше. Біржа відхилила запит із TP (ціна могла пройти TP) — далі лише SL.
  - `RequestRejected(ZERO_POSITION)` — лише перечитати позицію; час ідеться в той самий дедлайн.
  - Після вікна — одне REST-читання позиції з бюджетом `DEADLINE_READ_MS` (SL є → `PROTECTED`). Якщо SL немає або
    читання не вдалося, примусове закриття `submit_order(priority=PROTECTION)` відправляється **не пізніше дедлайну**,
    навіть якщо не всі повтори встигли. Таймер не чекає поточної спроби SL: спроба скасовується, а її результат
    визначає читання позиції. Протилежна сторона в окремому читанні вікна — опитування триває; на останньому читанні —
    нічого не відправляється: «захист погіршений», CRITICAL і звірка раз на серію, повторна перевірка за серією.
  - Біржа на дедлайні **не бачить** позиції → закривати нічого (reduceOnly без позиції біржа відхилить), без
    `ERROR`: дозавантаження fills символу й фіналізація (SL/TP спрацював); не зійшлося — повторна перевірка за серією
    (пауза росте до `protection_retry_s`), після 3 разів — звірка (одна на серію).
  - Mark-ціна вже за SL → закриття одразу.
  - Після першої відправки закриття — бот `ERROR`, CRITICAL.
- **Закриття не вдалось.**
  - `ACCEPTED` / `FOUND` не означає «закрито»: позицію PPM читає сам (після прийнятого market-ордера — ще раз через
    `protection_retry_s`).
  - Позиція ще є (пряма відмова з allowlist, `ESCALATED`, виняток) → повтор новим `clientOrderId` кожні
    `protection_retry_s`, усього `1 + CLOSE_RETRIES` (3) відправок.
  - Далі — Emergency Stop акаунта, `trigger = CRITICAL_ERROR` (ТЗ §10.1, `emergency.request_emergency_stop`): крок 1
    своєю транзакцією, після коміту — `EmergencyWaker.wake`. Запускає PPM; далі «захист погіршений» і для цієї позиції
    лише постановка SL кожні `protection_retry_s`, нових закриттів PPM не відправляє (закриває протокол, рішення 0031
    п. 5) — і для незахищеної, і для захищеної позиції (повторне «примусове закриття» після Emergency Stop
    пропускається). Позицію в БД вже закрито іншим шляхом — без Emergency Stop.
  - Читання позиції, що весь час падають, теж ведуть сюди: закриття нічим підтвердити (fail-closed).
- **Кожен fill і кожен `PositionUpdate`**: звірити розмір і SL. Розмір біржі ≠ розміру з fills → дозавантаження fills
  символу; не зійшлося `MISMATCH_RECHECKS` (3) рази поспіль — тригер звірки. Сторона біржі ≠ сторони в БД — CRITICAL,
  «захист погіршений», тригер звірки.
- **SL зник або рух SL не вдався** (§9.4) → «захист погіршений» (блок входів акаунта, `ProtectionState.degraded`),
  повтори кожні `protection_retry_s` до підтвердження, CRITICAL. Підтягування SL, яке не вдалося, повторюється до
  цільової ціни; підтвердженим вважається SL біржі, не гірший за цільовий (ціну до `tickSize` округлює викликач).
- **Кадр WS без SL для захищеної позиції** (T4.10, рішення 0072) — ще не «SL зник»: кадр міг бути знятий до
  підтвердження SL. SL, mark-ціну, сторону й розмір бере свіже REST-читання (до `CALL_BUDGET_MS`, той самий шлях, що
  перевірка символу); за mark-ціною кадру позиція не закривається.
  - SL немає — «SL зник», як вище; mark-ціна читання вже за стопом — примусове закриття.
  - Не прочиталося — «захист погіршений» (`position_unreadable`), CRITICAL і повтори; SL наосліп не ставиться, бо
    такий запис міг би віддалити стоп, підтягнутий вручну.
  - SL є — нічого не змінюється, але потрібне ще одне читання, почате не раніше ніж через `STOP_RECHECK_MS` (2 с) від
    останнього такого кадру: REST міг відставати від WS. Кожен новий кадр без SL починає паузу заново; відкладена
    перевірка на символ лишається одна, а перевірка до кінця паузи (з будь-якої причини) планує її решту.
- **SL біржі далі за підтверджений** (ручне віддалення, застарілий кадр WS) — у `positions.sl_price` не пишеться;
  рішення — за свіжим REST-читанням: віддалення підтвердилось — «захист погіршений» і повернення SL до
  підтвердженого; mark-ціна вже за підтвердженим SL — примусове закриття (ризик більший за розрахований).
- **Позицію закрито** (`PositionUpdate None` / REST 0) → дозавантажити fills символу.
  - Запис `CLOSED`, чистий PnL (`realized_pnl` = реалізований − комісії + funding з `ledger`), `closed_at_ms` —
    **лише коли сума виходів за fills = сумі входу**. Виходи більші за входи — `backfill_fills` і повтор; лишились
    більшими й дозавантаження вдалося — `FLIPPED`, CRITICAL і звірка; дозавантаження не вдалося — позиція лишається
    `OPEN`, повтор. Позиція відкрита в БД, а біржа її не бачить, — повтор, після 3 разів — звірка.
  - Знімок капіталу (`EquityRecorder.request()`: `COOLDOWN` без чекання хвилини, T4.2).
  - Далі (поза чергою) скасувати залишкові умовні ордери біржі (`client_order_id` порожній, `stop_order_type`),
    створені не пізніше закриття, — лише якщо символ порожній і на біржі, і в БД (перевірка до й після читання
    ордерів): TP/SL нової позиції мають той самий вигляд, але з'являються після її входу. TP/SL закритої позиції
    Bybit деактивує сам (рішення 0035).
- **Захисні операції** не оновлюють `bots` в одній транзакції з ордером чи позицією; повтор при `40P01`/`40001`/`23505`.
- **Інваріант** «без підтвердженого SL ≤ `protection_timeout_s`» перевіряє property-тест на Fake
  (`tests/protection/test_invariant_db.py`). Під час Emergency Stop PPM лише ставить або відновлює SL, без трейлінгу
  (`tighten_stop_loss` → відмова; рішення 0031 п. 5).

### 6.3. Звірка
> Реалізовано: T4.4 — старт процесу (`app/reconcile/startup.py`, `StartupReconcile`, кроки 0–10; README модуля;
> runbook `docs/runbooks/startup-reconcile.md`); T4.5, частина 1/3 — спільні кроки обох звірок (`app/reconcile/common.py`)
> і стан відомих ордерів у кроці 3; частина 2/3 — періодична (`app/reconcile/periodic.py`, `PeriodicReconcile`; runbook
> `docs/runbooks/periodic-reconcile.md`); частина 3/3 — повтор time-stop (крок 7а періодичної; з T5.3 2/3 крок лише будить виконавця time-stop акаунта). Запуск обох
> звірок у процесі й повтор стартової — T5.1 (`app/trading/runtime.py`).

Одна процедура на акаунт за таблицею §11.4. Звірка стартує в поточному поколінні й не раніше `connected_at_ms`.

**Старт процесу.** Спершу боти → `STARTING` (розділ 4). Далі (крок 0: `account_trading_block(...) is None` і потік
підключений, інакше біржа не опитується):
1. `verify_account_config(symbols)` (символи ботів не `STOPPED` і `OPEN`-позицій); **будь-який** виняток → боти
   акаунта не стартують (рішення 0033).
2. `ClockGuard.begin_reconcile(str(account_id))` і `AccountStream.begin_reconcile()` → квитки. Беруться **до кроку 1**
   — до першого запиту до біржі.
3. Відкриті ордери (REST `RECONCILE`), класифікація за `client_order_id_origin`:
   - наш `HOST_ID` без запису → `ORPHAN` (`order_state.import_orphan_order`, `bot_id` — активний бот символу або
     порожній, рішення 0039), його fills дозавантажуються й ідуть у PPM;
   - чужий або `BOT_PREFIX_MALFORMED` → усі боти акаунта `PAUSED` (`FOREIGN_HOST_ORDERS`), ордер не чіпати;
   - `NOT_BOT` → не чіпати, сповіщення. Ручний ордер з `orderLinkId` на `tb` ставить ботів на паузу — це пише runbook;
   - ордер біржі без id імпортується з `reduce_only=False` (крім ліквідації та ADL) — це роблять fills (крок 5);
     відкриті умовні TP/SL позиції біржі — не сироти й не ручні;
   - статус `UNKNOWN`, ордер у БД `CREATED`/`REJECTED` чи термінальний → CRITICAL, звірка невдала.
   **Стан відомих ордерів** (T4.5, спільний крок обох звірок): ордер, активний у БД (`OPEN` / `PARTIALLY_FILLED` /
   `PENDING_CANCEL`, створений до знімка відкритих), якого серед відкритих немає, — `fetch_order_by_client_id` і те саме
   правило, що `OrderUpdate` (`app/reconcile/orders.apply_exchange_order`, джерело `REST`, з урізаним виходом). Біржа
   показує більше виконаного, ніж fills у БД, — адресне дозавантаження символу; лаг лишився — аномалія. Біржа ордера
   не знає чи факт суперечить запису — CRITICAL, звірка невдала.
4. Лише ордери попереднього процесу (`created_at_ms` < старту процесу; ордери цього процесу, напр. закриття PPM, що
   стартує до звірки, — справа `submission`): `resolve_unknown(process_restarted=True)` для `SUBMITTING` і
   `SUBMISSION_UNKNOWN`; `Resolution.retry` виконує
   звірка (`create_exit_retry` — лише для позиції, відкритої в БД, — і `submit_order`, `PROTECTION`). Виняток —
   повтор time-stop-виходу: звірка його не пише й не шле, а будить виконавця time-stop (`leave_retry_to_executor`,
   рішення 0052). `CREATED`-входи → `NOT_SENT` (`submit_order` без допуску: допуск
   попереднього процесу не пережив рестарт, рішення 0036). `CREATED`-виходи — рішення звірки або PPM.
   `seen_then_missing` / `intent_mismatch` — runbook для людини.
5. `backfill_fills` від останнього `ts_ms` акаунта, записаного **до старту процесу** (fill, що вже записав потік
   цього процесу, не зсуває вікно повз простій), з перекриттям. Fill входу → PPM. Fill нашого ордера без запису
   (`UNKNOWN_ORDER`) → `fetch_order_by_client_id` → `ORPHAN` → дозавантаження символу від створення сироти (до 3
   раундів); чужого `HOST_ID` — пауза `FOREIGN_HOST_ORDERS`. Ордер, знайдений після `REJECTED`, — лише через fills
   (звірка невдала). Fill, що не записався, не обриває звірку (вона лише не підтверджується).
6. **Позиції — перечитати після кроків 4–5** і звірити за §11.4. Спершу входи з fills без позиції
   (`positions.unlinked_entries`) отримують позицію (`apply_fill`, як у PPM):
   - невідома (у БД немає і після повторного усиновлення входів символу; свіже читання символу її підтверджує) → не
     усиновлюється; активний бот символу
     `PAUSED` (`UNKNOWN_POSITION`); без активного бота — лише CRITICAL (символ без ботів — `warning`, ручна торгівля);
   - зникла → дозавантаження fills символу від відкриття; fills закрили — `CLOSED` (спрацював SL/TP); ні — пауза
     `EXECUTIONS_LAG_MS` (10 с: журнал виконань Bybit відстає, T3.7), ще одне дозавантаження (лише тепер розворот
     фіналізується як `FLIPPED`, а розворот при порожній біржі — аномалія); ні — свіже читання позиції символу (знімок
     міг застаріти: є — звіряти; частина fills не записалась — лишити `OPEN`, звірка невдала); інакше —
     `CLOSED_EXTERNALLY` (`close_reason = EXTERNAL`), PnL із завантажених fills; після закриття — `check_symbol`;
   - інша сторона → CRITICAL, PPM, звірка невдала;
   - інший розмір → дозавантаження fills символу й перерахунок; лишився — CRITICAL, перевірка SL, звірка невдала
     (`positions.qty` лише з fills, рішення 0039);
   - немає SL на біржі → PPM негайно (`check_symbol`) і звірка невдала: бот не виходить зі `STARTING` без SL
     (§11.1 п. 4), вихід — наступною звіркою (T4.5). SL є, а в БД не підтверджено — PPM підтверджує, звірка проходить.
   - `OPEN`-позиція `STOPPED`-бота → CRITICAL. Якщо на символі немає активного бота, бот → `ERROR`, інакше активний
     бот → `UNKNOWN_POSITION`.
   Невідома позиція, пауза `FOREIGN_HOST_ORDERS` / `UNKNOWN_POSITION` / `LEVERAGE_MISMATCH` звірку не зупиняють: бот
   виходить у `PAUSED` з цією причиною.
7. Плече позицій, що збіглися стороною (бот у будь-якому статусі: зниження лише зменшує ризик; паузу — лише
   активному). Плече угоди — найменше `details.leverage` записів
   `decision_log` `RISK`/`APPROVE` входів позиції (`PositionSize.leverage` допуску); біржа вище — знизити до нього,
   нижче — не чіпати (рішення 0039); плеча угоди немає (сирота) — `warning`. Не вдалося знизити (будь-який
   `ExchangeError`) → `PAUSED` (`LEVERAGE_MISMATCH`); успішне виправлення знімає цю причину (лише в `STARTING`). Режим маржі й позицій —
   крок 1.
8. Незавершені сигнали `NEW` / `EXECUTING` (ТЗ §6.3): термінальний вхідний ордер з виконанням → `DONE`; без виконання
   → `EXPIRED_UNEXECUTED` + `decision_log`; живий ордер — за його станом; без ордера: stale → `EXPIRED_UNEXECUTED`
   + `decision_log`, свіжий — циклу бота (T5.2).
9. Лише без аномалій: `check_drift()` → `ClockGuard.confirm_reconciled(ticket)` → `AccountStream.confirm_reconciled`
   (підтвердження покоління); підтверджено → `last_reconcile_at_ms` (лише вперед, окремою транзакцією, `risk_status`
   не змінюється).
10. Вихід зі `STARTING` за умовами розділу 4 (`resume_from_reconcile` кожного бота в `STARTING` без невизначених
   ордерів). Догрузка свічок (§11.1 п. 5) — T5.2.

Збій посеред стартової звірки класифікується так само, як у періодичній (останній пункт нижче): передбачений — боти
лишаються `STARTING`, повтор викликача (T5.1); непередбачений — CRITICAL і активні боти акаунта `ERROR`.

**Періодична** (T4.5, `app/reconcile/periodic.py`).
- Запуск — кожні `reconcile_interval_s` і негайно за тригером (`reconcile_requested` знімається перед проходом).
- Крок 0 (допуск акаунта) і квитки — як у стартовій. Прохід іде й без підключеного потоку (ТЗ §11.2 п. 3), але
  підтвердити його не можна; `StreamConnected` — тригер, новий прохід.
- Крок 1 — лише якщо є боти `STARTING` (стартова звірка не підтвердилась, старт бота): `verify_account_config`;
  будь-який виняток — ці боти зі `STARTING` не виходять (рішення 0033), решта проходу йде.
- Ті самі кроки 3, 5–7 і 9. Крок 4 періодичний: `resolve_unknown` — без `process_restarted`, фоновою задачею на ордер
  (прохід не чекає; одна задача на ордер між проходами); `Resolution.retry` виконує задача (`create_exit_retry`,
  `PROTECTION`, тригер потоку; повтор time-stop-виходу — лише `wake` виконавця time-stop, рішення 0052); розв'язано —
  новий прохід; ескальовано — повтор за інтервалом. `SUBMITTING` не чіпається (відправка цього процесу може бути в
  польоті), старший за `unknown_escalation_s` — CRITICAL раз на ордер. Власний завислий time-stop-вихід у
  `SUBMITTING` розв'язує виконавець time-stop (рішення 0052). Fills — від
  REST-горизонту проходу (перший раз — останній fill акаунта, записаний до старту процесу, як у стартової; T5.1) з
  перекриттям 60 с.
- Крок 6: позиція біржі без позиції в БД на символі, де є вхід бота в дорозі (`CREATED`…`PENDING_CANCEL`), — не
  `UNKNOWN_POSITION` (пауза лише вручну), а дозавантаження fills символу й усиновлення входу; позиції в БД досі немає —
  аномалія `POSITION_ENTRY_IN_FLIGHT` (гонка з живим входом: fill ще не дійшов).
- Крок 7: `LEVERAGE_MISMATCH` знімається в `STARTING`/`RECONCILING` одразу, у `PAUSED` — лише після підтвердженого
  проходу.
- Невдалий прохід при ще підтвердженому поколінні (боти `RUNNING`) — тригер `periodic_reconcile_failed`: боти →
  `RECONCILING`, входи заблоковані (ТЗ §11.4).
- Крок 7а — позиція з віком понад `positions.max_hold_bars` (спільний предикат `time_stop.scan_time_stops`:
  `check_time_stop` від відкриття свічки входу сигналу, без сигналу — `opened_at_ms`, округлений вниз до таймфрейму
  бота) → пробудження виконавця time-stop акаунта (T5.3 2/3, `docs/architecture/b2-bot.md` §6). Сам крок не шле:
  закриття `reduceOnly` market з ознакою `TIME_STOP`, перевірки «вихід у дорозі», Emergency Stop і розміру, розв'язання
  власних невизначених виходів і повтор після `REJECTED` веде виконавець — окрема задача акаунта, що не залежить від
  проходу звірки (§6.6). На підтвердження проходу не впливає, ботів у `ERROR` не переводить.
  `positions.max_hold_bars` пише `protection.positions._create` із сигналу входу (T5.3 1/3, рішення 0046).
- Вхідні `CREATED`-ордери, старші за 15 с (`CREATED_ENTRY_MAX_AGE_MS`), → `NOT_SENT` (той самий шлях, що в
  `submit_order`, спільний зі стартовою кроком 4), бо інакше Emergency Stop чекав би їх вічно.
- Крок 2а (T4.6, є) — після решти проходу, за будь-якого його результату (крок 0 пройшов). Запуск `RUNNING` — лише
  `wake` задачі протоколу на кожному проході (загублене пробудження). Запуск у `COMPLETED`, а свіже точкове читання біржі (`RECONCILE`) на символах цілі розділу 6.4
  бачить позицію чи ордер (крім чужого `HOST_ID`) → той самий запуск повертається на крок 2
  (`emergency.reopen_completed_run`: `RUNNING`, `current_step = 2`, `completed_at_ms` порожній, у журнал — спроба
  кроку 6 `FAILED` `reopened` з попереднім звітом; лічильник закриттів до limit IOC — заново) і звірка будить задачу
  протоколу (`wake`). Активний запуск звірка не дублює: на акаунт
  одна задача Emergency Stop. Збій перевірки прохід не обриває — повтор наступним проходом. Так закривається і пізня
  позиція, і `COMPLETED` на застарілому REST позицій (рев'ю T4.6, Д4).
- Успіх → вихід із `RECONCILING`.
- Невдача лишає `RECONCILING` (рішення 0031 п. 7): входи заблоковані, захист працює. Серія невдалих проходів довше
  `reconcile_escalation_s` — CRITICAL `reconcile_escalated` раз на серію (успіх серію скидає); у Telegram — `app/notify/`.
- **Передбачений збій** — `ExchangeError` і його підкласи, `OrderConflict`, `40P01`, таймаут: це `RECONCILING` і
  повтор. **Непередбачений** — будь-який інший виняток, зокрема збій БД поза повтором і `InvariantViolation`: CRITICAL і
  боти акаунта `ERROR` (як `submission`, рішення 0031 п. 7).

### 6.4. Emergency Stop
> Реалізовано (T4.6, частина 1/3): крок 1 для ботів (`bot_status.mark_account_emergency_stop`), журнал кроків
> (`emergency.begin_step` / `finish_step`, `load_active_run`), скасування з write-ahead (`submission.cancel_order`,
> `emergency.cancel_recorded_order`), перевірка перед `place_order` входу, параметри розділу 9. Частина 2/3: протокол
> `emergency.EmergencyStop` (задача на акаунт, кроки 1–6, продовження з `current_step`, limit IOC, нагадування) і
> «Зупинити все» (`request_emergency_stop_all`). Частина 3/3: повернення `COMPLETED` → крок 2 у періодичній звірці
> (`reopen_completed_run`, розділ 6.3), ручний вихід (`release_emergency_stop`, `stop_released_bots`), runbook
> `docs/runbooks/emergency-stop.md`. Запуск задачі в процесі й передача її монітору лімітів, PPM і
> періодичній звірці — T5.1 (є; смерть задачі — хук `on_task_died`, перезапуск нагляду). Сповіщення в Telegram і команда «Зупинити все» з підтвердженням — `app/notify/` (T5.6). API запуску (без підтвердження) і виходу
> (з підтвердженням) — T6.2 частина 3/4: `POST /system/accounts/{id}/emergency-stop`, `POST /system/emergency-stop`,
> `…/release` (runbook `docs/runbooks/emergency-stop.md`). Прогрес для UI — `GET /system/accounts/{id}/emergency-stop/steps`
> (T6.10): останні 48 спроб активного запуску, довгий текст помилки не віддається.

- **Запуск і тригери.** Запуск `emergency_runs` — на акаунт; «Зупинити все» — по запуску на кожен, зі спільним
  `group_id`.
  - Тригери: `UI` (T6.2), `RISK_HALTED` (T4.2, є), `CRITICAL_ERROR` (PPM, T4.3, є), `TELEGRAM` (T5.6). Крок 1 для
    тригерів поза транзакцією знімка — `app/protection/emergency.request_emergency_stop`; «Зупинити все» —
    `request_emergency_stop_all` (окрема транзакція на акаунт, збій одного не зупиняє решту).
  - Новий тригер при активному (не `RELEASED`) запуску продовжує його; `COMPLETED`-запуск новий тригер повертає на
    крок 2 у своїй транзакції (`active_or_new_run`, T4.6 3/3) — позиція, яку PPM не зміг закрити після `COMPLETED`,
    не чекає звірки.
- **Ціль** (рішення 0031 п. 6): на символах ботів акаунта 0 позицій і 0 відкритих ордерів, **включно з ручними**.
  - Символи ботів — це символи ботів акаунта в будь-якому статусі плюс символи `OPEN`-позицій у БД.
  - Ордери з префіксом `tb` і чужим `HOST_ID` **не входять у ціль**: їх не чіпають, а один CRITICAL на запуск фіксує їх
    (дедуплікація).
- **Кроки.** Кожна спроба — рядок `emergency_steps`:
  1. окремою короткою транзакцією `emergency_runs` + `system_state.emergency_run_id` (для `RISK_HALTED` — у транзакції
     знімка капіталу разом із `risk_status = HALTED`, розділ 6.1). Входи блокуються одразу:
     `RiskGate` п. 1 і повторна перевірка перед `place_order`. Далі окремо, з повторами, боти → `EMERGENCY_STOP`
     через модуль статусів (`STOPPED` не змінюються). Кроки 2–3 на ботів не чекають;
  2. скасувати вхідні й ручні ордери, пріоритет `PROTECTION`: усі відкриті ордери цілі, що не `reduceOnly`. TP/SL
     позиції Bybit показує умовними ордерами біржі (`client_order_id` порожній, `stop_order_type`, `qty` = позиція;
     після закриття позиції — `Deactivated`, рішення 0035) — це не ручні ордери, крок 2 їх не скасовує; `reduceOnly`
     (наші виходи, ручні) експозицію не збільшують і лишаються до кроку 5; TP/SL позиції — без `orderLinkId` і типу
     TP/SL/трейлінг, незалежно від `reduceOnly` (ручний умовний вхід скасовується тут). Наші — `cancel_recorded_order` і факт за
     `clientOrderId` одразу; ручні — адаптером за id біржі; наші, що в БД `CREATED`/термінальні, а на біржі живі, —
     адаптером, CRITICAL і звірка. Вхідні ордери акаунта з БД (`SUBMITTING`…`PENDING_CANCEL`), яких біржа не показала
     серед відкритих, — спершу факт: живий — скасування, термінальний — застосувати, невідомий біржі — чекає крок 6.
     Скасування паралельні; збій кроку не тримає закриття (далі крок 3);
  3. закрити позиції `reduceOnly` market розміром біржі, паралельно по символах (`submit_order(PROTECTION)`; власник
     ордера — `OPEN`-позиція символу, інакше бот символу). SL/TP лишаються, PPM може їх відновити;
  4. REST-верифікація розміру 0. Інакше — повтор кроку 3 до `emergency_max_attempts` (рахуються відправлені закриття,
     окремо для символу), далі агресивний limit IOC і CRITICAL; IOC чергується з market (T4.12, рішення 0083). Ціна IOC — bid × (1 − `emergency_ioc_slippage_pct`/100) для лонга, ask × (1 + …/100) для шорта, до
     `tickSize` (рішення власника 2026-11-26; межа ціни Bybit — `TODO(verify-bybit)`). Ціну дає `fetch_close_quote`
     (T4.11, рішення 0078): потрібна лише сторона книги, у яку закривається позиція, без funding, `last` і `mark`;
     немає її (чи `tickSize`, чи відповіді за 5 с) — у тій самій спробі market. Пауза перед повтором — лише коли її
     потребують усі відкриті символи. Цикл не завершується, поки не досягнуто цілі або не зроблено ручний release;
  5. позиція знову є — крок 3 (SL не знімається); інакше скасувати решту захисних і умовних ордерів і перевірити: 0.
     TP/SL позиції скасовуються, лише коли входів у дорозі немає і свіже читання символу після паузи — 0: вхід, що
     виконався після читання позицій, не лишається без SL (зазвичай TP/SL уже `Deactivated`);
  6. **лише коли** на акаунті немає вхідних ордерів у `CREATED` / `SUBMITTING` / `SUBMISSION_UNKNOWN` / `OPEN` /
     `PARTIALLY_FILLED` / `PENDING_CANCEL`, усі не-`STOPPED` боти в `EMERGENCY_STOP` і повторна верифікація (після
     відкладених дозавантажень fills і паузи) дає 0/0 — дозавантаження fills (`RECONCILE`), звіт
     (`emergency_runs.report`) і CRITICAL-сповіщення (той самий звіт у Telegram, `app/notify/`), `COMPLETED` разом зі спробою кроку однією
     транзакцією. Інакше — пауза (1 → 10 с) і новий прохід: крок 1 (боти, ідемпотентно), далі 2–6.
- **Пізній вхід.** Вхід, що застряг після write-ahead (черга лімітера, вікно `recv_window`), не може «вистрілити» після
  `COMPLETED`:
  - перед `place_order` він бачить `emergency_run_id` і не відправляється — розв'язується як невизначений (ТЗ §7.2
    п. 1);
  - якщо він уже на біржі, крок 6 чекає його розв'язання;
  - якщо позиція з'явилася після `COMPLETED`, періодична звірка повертає запуск на крок 2.
- **Рестарт.** Після рестарту — продовження з `current_step`, не чекаючи звірки. Кожен крок спершу читає факти біржі,
  тож повтор не дає подвійних дій (тест: «kill -9» перед кожним викликом біржі й одразу після нього,
  `tests/protection/test_emergency_stop_db.py`).
- **Збої.** Збій біржі чи БД у кроці — спроба `FAILED`, пауза 500 мс × 2ⁿ до 30 с з jitter і повтор того самого кроку
  (кроки 1–2 не повторюються, а ведуть далі: боти й скасування не тримають закриття);
  CRITICAL `emergency_stop_reminder` не частіше ніж раз на `emergency_alert_interval_s`.
- **Що Emergency Stop не блокує.** Його не блокують ні `RiskGate`, ні `RECONCILING`, ні годинник, ні невизначені
  ордери. Біржа недоступна → backoff і нагадування кожні `emergency_alert_interval_s`. Не оновлює `bots` в одній
  транзакції з ордером чи позицією; повтор при `40P01`. Точкові запити за символом; «SL є» — лише з позиції.
- **Вихід.** Лише вручну (`emergency.release_emergency_stop`; API — T6.2). Умови: запуск `COMPLETED`; підтверджений
  `audit_log` `emergency.release` цього акаунта, зроблений не раніше `completed_at_ms` і не використаний; жоден бот
  не в `STARTING`/`RUNNING`/`PAUSED`/`RECONCILING`; прохід звірки, що завершився після `completed_at_ms`
  (`last_reconcile_at_ms` пишеться наприкінці проходу, тож вихід сам ще раз читає БД і біржу); у БД немає
  нетермінальних ордерів і `OPEN`-позицій
  акаунта (невідправлені `CREATED`, старші за 15 с, — спершу `NOT_SENT` через `submission.abandon_created`: так
  закривається й вихід, який «kill -9» залишив між `create_order` і `begin_submission` у кроці 3, рев'ю 2/3, Д8);
  свіже читання біржі на символах цілі — 0/0 (крім чужого `HOST_ID`). Одна транзакція: `system_state` `FOR UPDATE` → запуск (досі `COMPLETED` з тим самим `completed_at_ms`)
  → `RELEASED` → `emergency_run_id` порожній. Після коміту боти `EMERGENCY_STOP` → `STOPPED` окремими транзакціями
  (розділ 11 п. 1); бот, якого не вдалося зупинити, лишається `EMERGENCY_STOP` з CRITICAL (повтор —
  `stop_released_bots`). `HALTED` не знімається: потім — `release_halted`.
- **Одна задача на акаунт.** Новий тригер, рестарт або звірка лише будять наявну задачу Emergency Stop акаунта, а не
  запускають другу. Так кроки не конфліктують на `UNIQUE (run_id, step_no, attempt)`.

## 7. Збої: що блокується, а що ні

> Заплановано: кожен рядок реалізує задача відповідного компонента (розділи 3–6).

| Збій | Стан | Блокує | Ніколи не блокує |
| --- | --- | --- | --- |
| Розрив WS або «тиша» > `ws_stale_s` | покоління + 1, `RECONCILING`, recheck годинника | входи акаунта | SL, закриття, Emergency Stop (REST) |
| Дубль події | — (`exec_id`, OCC) | — | — |
| Пропуск або неправильний порядок події | ловить REST-звірка | — | — |
| Аномалія fills | покоління + 1, `RECONCILING`, CRITICAL | входи акаунта | захист |
| Дрейф > 1 с / `10002` | `CLOCK_DRIFT` / `CLOCK_UNVERIFIED` | входи | захист; вихід повторюється новим підписом |
| Стрибок годинника > 1 с | покоління + 1, `RECONCILING`, `CLOCK_JUMP_UNRECONCILED` | входи до звірки | захист |
| `SUBMISSION_UNKNOWN` | покоління + 1, бот `RECONCILING`; > `unknown_escalation_s` → `ERROR` | входи | `reduceOnly`, SL, Emergency Stop |
| Звірка не вдається | `RECONCILING` лишається; > `reconcile_escalation_s` — CRITICAL | входи | захист, біржовий SL |
| SL не підтверджено до дедлайну | закриття не пізніше дедлайну → `ERROR` | входи акаунта | закриття |
| Примусове закриття не вдалося | повтори → Emergency Stop `CRITICAL_ERROR` | усе, крім закриття й SL | закриття, SL |
| 429 / `10006` | пауза звірки і даних черги акаунта (T3.8, T4.8, рішення 0042) | REST звірки і даних цього акаунта на час паузи | SL, закриття і Emergency Stop цього акаунта (у межах вікна групи, IP-вікна і паузи хоста); біржовий SL на біржі; REST інших акаунтів |
| IP-бан (HTTP 403), `retCode 10018` | пауза всіх черг того хоста Bybit, що повернув (T3.11; бан — ≥ 10 хв, `10018` — backoff) | REST цього хоста на час паузи | біржовий SL на біржі; REST акаунтів інших хостів |
| Втрата advisory lock, збій БД > 5 с, збій API (рішення 0007) | процес завершується | усе до рестарту | біржовий SL; старт — через звірку |
| Рестарт процесу | боти → `STARTING`, нове покоління | входи до звірки цього процесу | SL, закриття, Emergency Stop |
| `40P01` | повтор транзакції | — | — |
| `JOURNAL_BEHIND`, застарілий знімок | — | входи (`RISK_EQUITY_STALE`) | захист |
| Денний ліміт | `RESTRICTED`, `PAUSED` (`DAILY_LOSS`) | входи акаунта | SL, закриття |
| Просадка (узгоджений знімок) | `HALTED` → Emergency Stop | усе, крім закриття й SL | закриття, SL |
| Рестарт посеред Emergency Stop | продовження з `current_step` | — | закриття |

## 8. Транзакції, мережа, конкурентність

> Заплановано: правила обов'язкові для всіх задач блоку.

- Мережевий виклик ніколи не йде у відкритій транзакції. Write-ahead `SUBMITTING` комітиться до `place_order`.
- **OCC:**
  - `bots.version` — модуль статусів;
  - `orders.version` — `transition_order`;
  - `positions.version` — PPM і звірка;
  - `system_state.version` — монітор і Emergency Stop.

  Програна гонка — перечитати й повторити.
- **Вкладеність локів:** бот → акаунт (входи) → рядок бота в БД. Лок символу PPM — окремо, ніколи разом із локом
  входів акаунта.
- **Порядок блокувань рядків БД** (T4.2), однаковий для всіх писачів, інакше `40P01`:
  - write-ahead входу (`begin_submission`): рядок бота (`FOR NO KEY UPDATE`) → `system_state` (`FOR SHARE`), обидва
    з тайм-аутом `ENTRY_LOCK_TIMEOUT_MS` (довше — `bot_locked` / `risk_state_locked`, `NOT_SENT`);
  - транзакція знімка з монітором лімітів: advisory-лок обліку акаунта → `system_state` (`FOR UPDATE`) →
    `emergency_runs`; рядки `bots` у ній не беруться (паузи ботів — окремими транзакціями після коміту);
  - PPM і звірка, що пишуть позицію (T4.3, T4.4/T4.5): рядок `positions` (`FOR UPDATE`) → рядок `orders`
    (`link_position`); fills ордера (`ingest_fill`) беруть лише `orders` — окремою транзакцією;
  - звірка (T4.4/T4.5) і Emergency Stop (T4.6): не брати `system_state`, а потім `bots` в одній транзакції; статуси
    ботів — окремими транзакціями (модуль статусів). Emergency Stop бере рядки в тому самому порядку, що монітор:
    `system_state` (`FOR UPDATE`) → `emergency_runs` (напр., вихід: `system_state` → запуск `RELEASED` →
    `emergency_run_id = NULL` в одній транзакції).
- **Пріоритети лімітера:**
  - `PROTECTION` — SL, закриття, скасування Emergency Stop;
  - `RECONCILE` — звірка, баланс, вхід;
  - `DATA` — дані.
- Перед дією, що збільшує експозицію, — `ensure_held()`. Захист і Emergency Stop lock не перевіряють: процес без lock
  завершується сам.

## 9. Параметри й порядок задач

> Заплановано: параметр додає задача з колонки «Задача», разом із `.env.example`, довідкою й тестом діапазону.

| Параметр | За замовч. | Джерело | Задача |
| --- | --- | --- | --- |
| `ws_stale_s` | 30 | ТЗ §11.2 | T3.5 |
| `protection_timeout_s` | 5 (3…30) | ТЗ §9.2; межі — власник, 2026-11-23 | T4.3 (є) |
| `protection_retry_s` | 5 (1…60) | власник, 2026-11-18; межі — 2026-11-23 | T4.3 (є) |
| `reconcile_interval_s` | 20 (15…30) | ТЗ §11.2 | T4.5 (є) |
| `reconcile_escalation_s` | 60 (30…600) | ТЗ §11.2; межі — власник, 2026-11-25 | T4.5 (є) |
| `max_reconcile_age_s` | 60 (40…600; валідатор ≥ 2 × `reconcile_interval_s` — T4.5, є) | власник, 2026-11-18 | T4.1 (є) |
| `equity_snapshot_max_age_s` | 180 (3 інтервали знімка; 120…900) | власник, 2026-11-18 | T4.1 (є) |
| `emergency_max_attempts` | 5 (1…20) | власник, 2026-11-18; межі — план T4.6, 2026-11-26 | T4.6 (є) |
| `emergency_alert_interval_s` | 300 (60…3600) | власник, 2026-11-18; межі — план T4.6, 2026-11-26 | T4.6 (є) |
| `emergency_ioc_slippage_pct` | 1 % (0,5…5) | власник, 2026-11-26 | T4.6 (є) |

`unknown_escalation_s` і `recv_window_ms` уже є.

**Порядок:**
1. **T3.5** — потік, супервізор, модуль статусів;
2. **T4.1** — `RiskGate`;
3. **T4.2** — монітор лімітів;
4. **T4.3** — PPM;
5. **T4.4** — стартова звірка;
6. **T4.5** — періодична звірка;
7. **T4.6** — Emergency Stop.

**Тимчасові прогалини між задачами:**
- закрито T5.1: PPM підключений до потоку, стартову й періодичну звірки запускає торговий процес.

Обидві безпечні, бо до T5.2 жоден вхід не відправляється.

**Ті, хто читає документ:** T3.7 (Testnet/Demo), T5.0. Chaos на `FakeExchangeAdapter` (T4.7) — `tests/chaos`, звіт `docs/chaos/2026-11-26-fake-scenarios.md`.

## 10. Пункти «Передано з попередніх задач» — де лягають

Пункти лишаються в задачах; тут лише місце в схемі.

| Задача | Джерело → місце |
| --- | --- |
| T3.5 | T1.6 recheck → §3; T3.3 ref/OCC `OrderUpdate` → §3; T3.4 `ingest_fill` / `backfill_fills` / аномалії → §3, `EquityRecorder.run()` → §2 (супервізор) |
| T4.1 | T2.11 статус моделі зі свіжої сесії, `rule_only` → §5 п. 2, «Входи»; T1.1/T3.1 допуск → §5; T1.6, T1.7 → §5 п. 2а; T2.2 `assess_entry`, котирування, `check_entry_slippage`, серіалізація, ордери в дорозі, `entry_is_maker`, `RiskLimits` JSON, funding, тир 1, `ValueError`, `risk_events` → §5; T3.4 свіжість знімка → §5 п. 6 |
| T4.2 | T0.4 немає `system_state` / якорі 0 → §5; T2.2 пік, статус з `check_drawdown`/`check_daily_loss`, `HALTED` зі скиданням якорів, серія → §6.1 (`adjust_equity_anchors` замінено на `next_anchors`, рішення 0029); T3.4 `next_anchors`, `equity_snapshots_stalled`, 0029 п. 7 → §6.1 |
| T4.3 | T0.4 `40P01` → §6.2; T0.6, T0.7 зупинка процесу → §7; T3.2 черга символу, напрям SL, повтор лімітера на старому читанні, ідемпотентність за цінами, `ZERO_POSITION` → §6.2; T1.1 «SL є» з позиції → §6.2; T3.3 `submit_order(PROTECTION)`, `ACCEPTED` ≠ закрито, `ESCALATED`, allowlist, `order_request_invalid` → §6.2; T3.4 кеш з fills, `position_id` ордера біржі → §6.2 |
| T4.4 | T0.4 знайдений після `REJECTED` — лише fills, `IntegrityError`, позиція `STOPPED`-бота → §6.3 кроки 5–6; T1.1 `client_order_id_origin`, runbook → крок 3; T1.6 квиток → кроки 2, 9; T2.2 плече угоди → крок 7; T3.3 `process_restarted=True`, `retry`, `CREATED`, runbook → крок 4; T3.4 `UNKNOWN_ORDER`, `ORPHAN`, ордер без id → крок 3 |
| T4.5 | T1.6 квиток → §6.3; T3.3 `resolve_unknown` без рестарту, `retry`, дедуплікація CRITICAL, `cancelled` → §6.3 «Періодична» |
| T4.6 | T0.4 продовження запуску, `40P01` → §6.4; T1.1 точкові запити, «SL є» → §6.4 |
| T5.1 (забирає блок) | T0.4 попередній статус після `RECONCILING` → §4 (виводиться з `pause_reasons`); T1.6 `on_jump` → §4 (T3.5); T3.3 `RECONCILING` після `SUBMISSION_UNKNOWN` → §4 (T4.5) |
| Поза блоком | T3.6 `HOST_ID`, адаптер ↔ акаунт ↔ режим; T3.8 черга на акаунт (виконано, передумова T5.2); T5.6 Telegram; T5.2/T5.3 тайм-аут входу, свічки при старті, публічний потік свічок; T6.2 `MANUAL_TEST` і ручні виходи зі статусів |

## 11. Затверджено власником (2026-11-18)

Документ затверджено разом із пропозиціями, на які він посилався:

1. Після виходу з Emergency Stop боти переходять у `STOPPED`; наступний старт іде через `STARTING` і звірку.
2. Значення за замовчуванням без джерела в ТЗ (розділ 9, «власник, 2026-11-18») затверджено.

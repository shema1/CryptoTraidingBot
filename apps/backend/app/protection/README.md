# `app/protection` — Position Protection Manager

## Призначення

Гарантує біржовий SL для кожної позиції: нативні TP/SL, fallback `set_position_protection`, стан `ENTRY_FILLED_UNPROTECTED` з примусовим закриттям після `protection_timeout_s`. Протокол Emergency Stop (ТЗ §10).

> Реалізовано: T4.3 (PPM — `manager.py`, позиція з fills — `positions.py`, крок 1 Emergency Stop — `emergency.py`),
> T4.6 2/3 (протокол Emergency Stop, кроки 1–6, — `EmergencyStop` у `emergency.py`).
> Заплановано: T4.6 3/3 (повернення `COMPLETED` → крок 2 у періодичній звірці, `release_emergency_stop`), T5.1
> (підключення PPM і `EmergencyStop` у торговому процесі). Стартова й періодична звірка (T4.4, T4.5) кличуть
> `check_symbol` і `close_externally`.

Архітектура блоку Б1 (T4.3, T4.6): `docs/architecture/b1-trading-loop.md`.

## Розділи ТЗ

- ТЗ §9 — Position Protection Manager
- ТЗ §10 — Протокол Emergency Stop

## Публічний інтерфейс

### `positions.py` — позиція з fills (T4.3, Б1 §6.2)

Писачі `positions` — лише цей пакет і звірка (`app/reconcile/`, T4.4/T4.5; статичний тест
`tests/protection/test_track_position.py`). Розмір, середня ціна й PnL — лише з `fills`.

- `track_position(side, legs)` — чиста функція: позиція — fills символу від першого входу, поки нетто-кількість не
  повернеться в 0; `PositionTrack` (`qty`, `opened_qty`, `entry_price`, `realized_pnl`, `fees`, `closed_at_ms`,
  `flipped`). Перший fill не в бік позиції — `ValueError`.
- `apply_fill(session, account_id=, order_id=, finalize_flip=False)` — після запису fill (`fills.ingest_fill`):
  - перший fill **входу** (`reduce_only = False`, походження не `EXCHANGE`) без відкритої позиції → `positions`
    `OPEN`, `ENTRY_FILLED_UNPROTECTED`, `unprotected_since_ms` = час першого fill біржі, і `orders.position_id` входу
    (`order_state.link_position`) — в одній транзакції;
  - вхід, вихід чи ордер біржі при відкритій позиції символу → прив'язка ордера й перерахунок з fills;
  - ордер біржі (`EXCHANGE`: SL/TP позиції, ліквідація, ручна угода без id) позиції **не відкриває**: без відкритої
    позиції — `None` (невідома експозиція — звірка, ТЗ §11.4);
  - вхід проти відкритої позиції іншої сторони чи іншого бота, вхід без бота — `PositionAnomaly` (нічого не записано;
    викликач — CRITICAL і звірка).
- `unlinked_entries(account_id)` — `SELECT orders.id` виконаних входів акаунта без позиції (`filled_qty > 0`,
  `position_id IS NULL`, не `EXCHANGE`) — той самий предикат, що «вхід без позиції» в `RiskGate` (п. 3). Fill записано,
  а позицію — ні (збій чи рестарт між транзакціями, сирота після імпорту): позицію створить `apply_fill`. Ним
  користуються PPM (`start()`, перевірка символу) і звірка (T4.4/T4.5). Вхід-сирота (`ORPHAN`) з ботом символу
  усиновлюється так само, як вхід бота; без бота — `PositionAnomaly` (рішення 0039).
- `refresh_position` — перерахунок з fills (`load_position_legs`: fills символу від початку позиції, крім ордерів
  іншої позиції). Сума виходів = сумі входів → `CLOSED`, `realized_pnl` = реалізований − комісії + funding з
  `ledger` (`(opened_at_ms, closed_at_ms]`), `closed_at_ms` — час fill, що закрив, `qty` — розмір угоди,
  `close_reason` — `EXIT` (ордер бота), `EXCHANGE` (ордер біржі), `FLIPPED` (`EXTERNAL` — лише `close_externally`). Виходи **більші** за входи —
  позиція не закривається (`needs_backfill=True`: найімовірніше, fill входу ще не дійшов); після дозавантаження
  `finalize_flip=True` → `FLIPPED` і CRITICAL. Запізнілий ранній fill входу зсуває `opened_at_ms` і відлік дедлайну
  лише назад.
- `close_externally` — біржа позиції не бачить, а fills (після дозавантаження й паузи на лаг журналу виконань) її не
  закривають (ТЗ §11.4 «позиція в БД, на біржі немає»; кличе звірка, T4.4/T4.5): `CLOSED_EXTERNALLY`,
  `close_reason = EXTERNAL`, `closed_at_ms` — час звірки, `qty` — розмір угоди, `realized_pnl` — реалізований за
  виходами, що є у fills, − комісії + funding з `ledger` до закриття (частина без виходу в PnL не потрапляє). Fills, що
  закривають позицію, — `ValueError` (це `refresh_position`). Викликач — CRITICAL.
- `mark_protected` — біржа підтвердила SL (ненульовий `stop_loss`): `PROTECTED`, `sl_price` — підтверджене значення
  (з нього відновлюється зниклий SL).
- Порядок блокувань: рядок позиції `FOR UPDATE` → рядок ордера; `positions.version + 1` на кожному записі (OCC зі
  звіркою). Рядок `bots` не чіпається.
- Залишковий ризик: funding, якого ще немає в журналі на момент закриття, у `realized_pnl` не потрапляє.

### `manager.py` — `ProtectionManager` (T4.3, ТЗ §9, Б1 §6.2)

Один на акаунт. Реалізує `ProtectionHooks` супервізора потоку (`fill_recorded`, `position_updated` — синхронні, лише
ставлять задачу) і `ProtectionState.degraded` для `RiskGate`. Залежності — у конструкторі: фабрика сесій, адаптер
акаунта, `ProtectionPolicy.from_settings(settings)`, `SubmissionPolicy`, `HOST_ID`, `sleeper` (час; у тестах —
віртуальний), `EquityRecorder` (`request()`), тригер звірки (`AccountStream.trigger`), `EmergencyWaker` (T4.6).

| Метод | Що робить |
| --- | --- |
| `start()` / `stop()` / `idle()` | перевірити всі `OPEN`-позиції акаунта (рестарт: незахищені — за своїм дедлайном) / зупинити черги / дочекатися порожніх черг |
| `fill_recorded`, `position_updated` | задача в чергу символу; подія чужого акаунта — error і ігнор |
| `check_symbol(symbol, reason=)` | перевірити захист символу (звірка: «немає SL → PPM негайно») |
| `degraded(account_id)` | «захист погіршений» хоч на одному символі — `RiskGate` блокує нові входи (п. 3) |
| `tighten_stop_loss(symbol, sl)` | рух SL лише в бік меншого ризику (LONG — вгору, SHORT — вниз), не за mark-ціною, не під Emergency Stop; `True` — біржа підтвердила |

Поведінка (повністю — docstring модуля і Б1 §6.2):
- черга символу — одна задача asyncio, задачі строго по одній; довга задача не затримує інші символи; задача, що
  впала, і всі інші проблемні повтори символу — одна серія: пауза від `SL_BACKOFF_MS` до `protection_retry_s`, CRITICAL
  і звірка — раз на серію, скидання — коли символ знову здоровий; виклики біржі в черзі поза вікном дедлайну — до `CALL_BUDGET_MS` (2 с); прибирання після
  закриття — поза чергою; аномалія входу (`ORPHAN` без бота тощо) — CRITICAL і звірка раз на ордер;
- `start()` і перевірка символу підхоплюють виконані входи без позиції (`filled_qty > 0`, `position_id IS NULL`);
- нова позиція: читання (`PROTECTION`) → SL є — `PROTECTED`; немає — fallback `set_position_protection` з
  `orders.sl_price` входу, до `SL_RETRIES` (3) повторів з backoff `SL_BACKOFF_MS` (250 мс, подвоєння), кожен виклик
  обмежений залишком вікна (вікно = `timeout − DEADLINE_READ_MS 1 с − SEND_MARGIN_MS 1,5 с`); відмова з TP — далі
  лише SL; `ZERO_POSITION` — перечитати; mark за SL — закриття одразу; далі останнє читання з повним бюджетом (і коли
  дедлайн уже минув), примусове закриття `reduceOnly` market не пізніше дедлайну → бот `ERROR`;
- закриття не підтверджено → повтор новим ордером кожні `protection_retry_s`, `1 + CLOSE_RETRIES` (3) відправок, далі
  Emergency Stop `CRITICAL_ERROR`, далі для цієї позиції — лише постановка SL;
- захищена позиція: SL зник — відновлення з `positions.sl_price` кожні `protection_retry_s` («захист погіршений» до
  підтвердження); розмір ≠ fills — дозавантаження, після `MISMATCH_RECHECKS` (3) — звірка;
- SL біржі далі за підтверджений — не записується, SL повертається до підтвердженого;
- позицію закрито — дозавантаження fills, фіналізація з fills (`FLIPPED` — лише після вдалого дозавантаження), знімок
  капіталу, залишкові умовні ордери біржі, створені не пізніше закриття (лише коли символ порожній і на біржі, і в БД).

Тести: `tests/protection/test_manager_db.py` (усі гілки на `FakeExchangeAdapter`, віртуальний час
`tests/protection/harness.py`), property-тест інваріанту `tests/protection/test_invariant_db.py` (`slow`).

### `emergency.py` — Emergency Stop: крок 1, журнал, скасування, протокол (T4.3, T4.6)

- `active_or_new_run(session, account_id=, trigger=, ts_ms=, group_id=None)` — у транзакції, що вже тримає
  `system_state` `FOR UPDATE`: активний запуск продовжується (його `group_id` не переписується), інакше новий. Ним
  користуються монітор лімітів (`RISK_HALTED`) і PPM.
- `request_emergency_stop(sessions, account_id=, trigger=, reason=, waker=, group_id=None)` — власна транзакція:
  `system_state` `FOR UPDATE` → запуск → `emergency_run_id` (`version + 1`; `risk_status` не змінюється). Після коміту —
  `waker.wake`; без нього — `LogOnlyEmergency` (CRITICAL `emergency_stop_requested`); збій `wake` — CRITICAL
  `emergency_wake_failed`, id запуску повертається (запуск записано). Повтор при `40P01`/`40001`/`23505`.
- `request_emergency_stop_all(sessions, trigger=, reason=, wakers=, account_ids=None)` — «Зупинити все»: по запуску на
  кожен акаунт (`account_ids=None` — усі з рядком `system_state` локальної БД; викликач T6.2/T5.6 передає акаунти цього
  комп'ютера), окремими транзакціями, новим запускам — спільний `group_id`. Збій одного акаунта не зупиняє
  решту (CRITICAL `emergency_stop_all_account_failed`), після всіх — `EmergencyStopAllIncomplete` (`failed`, `started`).
- `EmergencyWaker` (Protocol), `LogOnlyEmergency(trigger)`.
- Журнал (ТЗ §10.4, T4.6): `load_active_run(sessions, account_id)` → `ActiveRun | None` (не `RELEASED`; `COMPLETED` —
  теж активний); `begin_step(sessions, run_id, step_no, details=)` → `StepRef` — власна транзакція (лише `emergency_runs`
  `FOR UPDATE` і `emergency_steps`): спроба `STARTED` з `attempt` = попередня + 1, `current_step = step_no`; спроба,
  яку перервав рестарт (лишилась `STARTED`), — `FAILED` (`interrupted`); запуск не `RUNNING` — `EmergencyRunNotRunning`;
  `finish_step(sessions, step, ok=, details=, error=)` — `SUCCEEDED`/`FAILED` (уже закриту спробу не перезаписує, лог
  `emergency_step_already_closed`). `details` нормалізуються до запису (`Decimal`, `UUID` → рядок; NaN/нескінченність чи
  інший тип — `ValueError` без запису). Повтор при `40P01`/`40001`/`23505`.
- `cancel_recorded_order(sessions, adapter, order_id, account_id=, reason=, priority=PROTECTION)` → `RecordedCancel` —
  `submission.cancel_order` (write-ahead `PENDING_CANCEL`); `NOT_ACTIVE` з фактом біржі — `apply_exchange_order` (`REST`;
  `FILLED` лишає `fills` — `UNCHANGED`); ордер іншого акаунта — `ValueError` без запиту. `NOT_ACTIVE` / `APPLIED` не
  означають «ордера на біржі немає» (для `SUBMITTING`/`SUBMISSION_UNKNOWN` біржа може створити його пізніше) — викликач
  перевіряє факт; `ANOMALY` — тригер звірки за викликачем.
- `EmergencyPolicy(max_attempts, alert_interval_ms, ioc_slippage_pct)` (`from_settings`: `emergency_max_attempts`,
  `emergency_alert_interval_s` × 1000, `emergency_ioc_slippage_pct`).
- `EmergencyStop(sessions, adapter, account_id=, host_id=, policy=, submission_policy=, sleeper=, reconcile=, rng=None)`
  — протокол одного акаунта, реалізує `EmergencyWaker`. **Одна задача на акаунт:** `start()` (повторний — нічого;
  одразу перевіряє активний запуск — продовження після рестарту з `current_step`, без звірки), `wake(account_id=,
  run_id=)` лише ставить подію (чужий акаунт — лог error), `wait_idle()` (лише після `start()`), `stop()`; задача, що
  завершилась не через `stop()`, — CRITICAL `emergency_stop_task_died`. `run_active()` — один прохід до `COMPLETED`
  під `asyncio.Lock` (паралельний виклик чекає й не дублює кроків; запуск `COMPLETED`/`RELEASED` не чіпає). Ціль — символи ботів акаунта в будь-якому
  статусі + символи `OPEN`-позицій у БД; виклики біржі — `PROTECTION` (крім дозавантаження fills — `RECONCILE`), точково
  за символом. Кроки (кожна спроба —
  рядок `emergency_steps`, кожен крок спершу читає факти біржі):
  1. боти → `EMERGENCY_STOP` (`bot_status.mark_account_emergency_stop`, окрема транзакція з повтором); збій — далі;
  2. паралельно скасувати відкриті ордери цілі, що не `reduceOnly`: наші — `cancel_recorded_order` і перечитування
     факту за `clientOrderId` (`PENDING_CANCEL` не висить до WS; `ANOMALY` — тригер звірки; виконано більше, ніж fills
     у БД, — дозавантаження символу відкладається на крок 6); ручні й наші без запису — `adapter.cancel_order` за id
     біржі; наші, які БД вважає `CREATED`/термінальними, а біржа живими (факт за `clientOrderId` підтверджує: список
     відкритих REST відстає), — теж адаптером, CRITICAL
     `emergency_order_state_contradicts_exchange` і тригер звірки. Не чіпаються: TP/SL позиції (`client_order_id`
     порожній, тип `TAKE_PROFIT`/`STOP_LOSS`/`TRAILING_STOP` — незалежно від `reduceOnly`; ручний умовний вхід — не
     TP/SL),
     `reduceOnly` (наші виходи, ручні) — до кроку 5; `tb` чужого `HOST_ID` / зіпсований префікс — CRITICAL
     `emergency_foreign_host_order` раз на ордер за запуск. Вхідні ордери акаунта з БД у `SUBMITTING`…`PENDING_CANCEL`,
     яких біржа не показала, — спершу факт за `clientOrderId`: живий — скасування, термінальний — застосувати, невідомий
     біржі — нічого (крок 6 чекає розв'язання). Будь-який збій кроку чи одного скасування — далі до кроку 3;
  3. паралельно по символах закрити кожну ненульову позицію цілі `reduceOnly` market розміром біржі (`create_order` +
     `submit_order(PROTECTION, reconcile=)`); власник ордера — `OPEN`-позиція символу тієї самої сторони, інакше бот
     символу (спершу не `STOPPED`). SL/TP лишаються. У звіт «закрито» йдуть лише прийняті біржею закриття. Після
     `max_attempts` спроб, що **відправили** закриття (дійшли до `submit_order`; `details.sent` журналу), — limit IOC за
     bid × (1 − X/100) вниз / ask × (1 + X/100) вгору до `tickSize` (кеш `instruments`) і CRITICAL
     `emergency_close_escalated_ioc` (`TODO(verify-bybit)`: межа ціни ордера);
  4. пауза 500 мс і REST-верифікація розміру 0; інакше — крок 3 (після `max_attempts` — з паузою);
  5. позиції знову є — крок 3 (SL не знімається); інакше скасувати решту ордерів цілі (крім чужих) і перевірити: 0.
     TP/SL позиції — лише коли входів у дорозі немає і свіже читання символу після паузи 500 мс — 0 (інакше SL позиції,
     що з'явилась після читання, — крок 3); вхід у дорозі — TP/SL лишаються, далі крок 6;
  6. відкладені дозавантаження fills, пауза 500 мс; у БД немає вхідних ордерів акаунта в `CREATED`…`PENDING_CANCEL`,
     усі не-`STOPPED` боти в `EMERGENCY_STOP`, біржа 0/0 → `backfill_fills` символів цілі (`RECONCILE`),
     звіт (`emergency_runs.report`: символи, закриття, fills і комісії, закриті позиції й PnL, позиції БД ще `OPEN`,
     спроби кроків, помилки, чужі ордери), `COMPLETED` (+ `completed_at_ms`) разом зі спробою кроку однією транзакцією,
     CRITICAL `emergency_stop_completed`; інакше — пауза 1 → 10 с і новий прохід із кроку 1.
  Збій біржі чи БД у кроці — спроба `FAILED`, пауза 500 мс × 2ⁿ до 30 с (jitter ±20 %) і повтор того самого кроку;
  CRITICAL `emergency_stop_reminder` не частіше ніж раз на `alert_interval_ms`. Протокол пише журнал (`emergency_*`),
  статуси ботів (крок 1, окремі транзакції модуля статусів), ордери й fills (через `order_state` / `submission` /
  `fills` / `apply_exchange_order`); `system_state` не бере (порядок блокувань Б1 §8). Паралельні гілки (`gather`)
  при збої однієї скасовуються.

Тести Emergency Stop: `tests/protection/test_emergency_db.py` (крок 1), `test_emergency_steps_db.py` (журнал,
скасування), `test_emergency_stop_db.py` (протокол на `FakeExchangeAdapter`: ціль, IOC, недоступна біржа, пізній вхід,
ізоляція акаунтів, задача й пробудження, «Зупинити все», регресії рев'ю: SL позиції, що з'явилась на кроці 5; ручний
умовний вхід; наш ордер, живий на біржі при `CREATED` у БД; збій скасування не тримає закриття; бот, стартований під час
запуску; паралельний `run_active`; `slow` — «kill -9» перед кожним викликом біржі й одразу після нього, продовження
новою інстанцією без подвійних закриттів і скасувань).


## Стан реалізації

| Задача | Статус | Що зроблено |
| --- | --- | --- |
| T4.3 | `[x]` | PPM (`manager.py`), позиція з fills (`positions.py`), крок 1 Emergency Stop (`emergency.py`), `order_state.link_position`, параметри `protection_timeout_s` / `protection_retry_s` |
| T4.4 | `[x]` | предикат «вхід без позиції» — `positions.unlinked_entries` (PPM і звірка); `close_externally` (`CLOSED_EXTERNALLY`, `EXTERNAL`) для стартової звірки |
| T4.6 | `[~]` | 1/3: журнал кроків, `cancel_recorded_order`, параметри `emergency_*`; 2/3: `EmergencyStop` (кроки 1–6, рестарт, limit IOC, нагадування), «Зупинити все»; 3/3 — повернення `COMPLETED` → крок 2, вихід |

# `app/trading` — Цикл бота, order manager, машина станів ордера

## Призначення

Статуси бота, цикл на закритті свічки, машина станів ордера (граф ТЗ §7.1, write-ahead `SUBMITTING`), розв'язання `SUBMISSION_UNKNOWN`, fills і PnL з fills (облік капіталу акаунта — `ledger` і `equity_snapshots` — у `app/risk`), входи/виходи, перемикання моделі. Пауза, коли інструмент не торгується, — `instrument_status.py` (T1.7).

> Заплановано: T5.1, T5.2, T5.3, T5.4. Зараз є моделі БД (T0.4), пауза `INSTRUMENT_NOT_TRADING` (T1.7), машина станів ордера (T3.1), відправка ордера з розв'язанням `SUBMISSION_UNKNOWN` (T3.3), запис fills і PnL з fills (T3.4), модуль статусів бота `bot_status.py` (T3.5). Споживач `ingest_fill` з приватного WS — `app/reconcile/stream.py` (T3.5); кеш позиції з fills (`positions.qty`/`entry_price`/`realized_pnl`) — T4.3/T4.4.

## Розділи ТЗ

- ТЗ §6 — торговий рушій
- ТЗ §7 — машина станів ордера та ідемпотентність

## Публічний інтерфейс

| Що | Де | Опис |
| --- | --- | --- |
| `Bot`, `Signal`, `Order`, `OrderEvent`, `Fill`, `Position`, `DecisionLog` | `models.py` | таблиці торгового ядра |
| `BOT_STATUSES`, `PAUSE_REASONS`, `SIGNAL_STATUSES`, `ORDER_STATES`, `ORDER_TERMINAL_STATES`, `ORDER_ORIGINS`, `POSITION_STATUSES`, `PROTECTION_STATUSES`, `CLOCK_TOLERANCE_MS` | `models.py` | набори значень як у ТЗ §6.1, §6.3, §7.1, §9, §11.4; допуск годинника `CLOCK_TOLERANCE_MS` = `CLOCK_DRIFT_LIMIT_MS` (1000 мс, `app/core/clock.py`, §4.3; міграція 0001 має його літералом — зміна ліміту потребує нової міграції). Формат `clientOrderId` для CHECK — `CLIENT_ORDER_ID_RE` з `app/exchange/types.py` (T1.1) |
| `ALLOWED_TRANSITIONS`, `TRANSITION_SOURCES`, `check_transition`, `InvariantViolation`, `OrderConflict` | `order_state.py` | граф станів ордера — єдине місце (ТЗ §7.1 + рішення 0027, 0028; `CREATED → REJECTED` «не відправлено» — лише `LOCAL`): ребро → дозволені джерела події (факти біржі, зокрема `OPEN → EXPIRED`, — `WS`/`REST`; рішення бота — `LOCAL`; `SUBMISSION_UNKNOWN → REJECTED` — обидва); тайм-аут входу — скасування через `PENDING_CANCEL`; інше — `InvariantViolation` і лог `order_invariant_violation` (error); програна гонка OCC — `OrderConflict` (лог `order_version_conflict`) |
| `NewOrder`, `OrderRef`, `create_order`, `transition_order`, `begin_submission`, `EXCHANGE_ID_EDGES` | `order_state.py` | `create_order` — `CREATED` з новим `clientOrderId` (`new_client_order_id(host_id)`, 36 символів) і подією `None → CREATED` (числа — додатні скінченні `Decimal`); **вхід** (`reduce_only = False`) — лише з допуском `RiskGate` (`permit=EntryPermit`, рішення 0036, T4.1): без допуску, з використаним, простроченим чи не тим — `PermitError`, нічого не записано; ордер звіряється з допуском (акаунт, бот, сигнал, символ, бік, кількість, SL, TP; ціна limit-входу не гірша за ціну входу допуску; `BOT` — лише з сигналом, `MANUAL_TEST` — допуск без сигналу), допуск прив'язується до ордера, а `decision_log` (`RISK`, `APPROVE`, `order_id`) пишеться тим самим savepoint; вихід із допуском — `ValueError`; `transition_order` — `UPDATE … WHERE id AND version AND state AND clientOrderId` (OCC; чужий `clientOrderId` у ref — `ValueError`, відсутній ордер — `LookupError`, обидва з логом error) і подія в `order_events` в одному savepoint (падіння запису події відкочує стан), коміт — за викликачем; `payload` перевіряється до запису (`Decimal` → рядок); `reject_code` — рівно для `→ REJECTED`; `exchange_order_id` — лише з подією біржі й обов'язковий на першому факті біржі (`EXCHANGE_ID_EDGES`), змінити записаний не дасть тригер; `begin_submission(sessions, ref, permit=)` — write-ahead `CREATED → SUBMITTING` у власній транзакції, закомічений до повернення (мережевий виклик — лише після і поза транзакцією; будь-який виняток — не відправляти); вхід — лише з допуском цього ордера, інакше `SubmissionBlocked` (`no_risk_permit` — зокрема після рестарту, `risk_permit_invalid`); у тій самій транзакції — статус акаунта: `system_state` під `FOR SHARE` (монітор лімітів пише під `FOR UPDATE`), акаунт не `NORMAL` чи з активним Emergency Stop — `SubmissionBlocked` (`risk_restricted`, `risk_halted`, `emergency_stop`, `risk_state_missing`; T4.2), тож вхід, допущений gate за мить до `HALTED`, не стає `SUBMITTING`; після коміту допуск гаситься й звільняє лок входів акаунта |
| `check_entry_allowed`, `SubmissionBlocked`, `UNRESOLVED_SUBMISSION_STATES`, `ENTRY_LOCK_TIMEOUT_MS` | `order_state.py` | чи можна починати новий **вхід** бота (ТЗ §7.2 крок 1, рішення 0028): рядок бота `FOR NO KEY UPDATE` у транзакції викликача, очікування ≤ 5 с у savepoint (довше — `"bot_locked"`); бот не `RUNNING` (`reason="bot_not_running"`) або має інший ордер у `SUBMITTING`/`SUBMISSION_UNKNOWN` (`"unresolved_order"`) — `SubmissionBlocked` і лог `entry_blocked`; `begin_submission` повторює перевірку для входу. Виходи `reduceOnly` не блокуються |
| `submit_order`, `resolve_unknown`, `order_request`, `SubmissionPolicy`, `SubmitOutcome`, `ResolutionOutcome` | `submission.py` | відправка ордера `CREATED` і розв'язання `SUBMISSION_UNKNOWN` (ТЗ §7.2, рішення 0028): запит з рядка БД → write-ahead → `place_order` поза транзакцією; вхід — не пізніше `created_at_ms + ENTRY_SEND_TIMEOUT_MS` (15 с), старіший — `CREATED → REJECTED` (`NOT_SENT`, як і заблокований чи некоректний вхід; сигнал `EXPIRED_UNEXECUTED` + `decision_log`); ack → `OPEN`, відмова з allowlist → `REJECTED`, решта (зокрема `10002`) → `SUBMISSION_UNKNOWN` → `resolve_unknown`. Розв'язання: ≥ 3 відповіді «не знайдено» з паузою 2–3 с, остання — не раніше `якір + recv_window_ms + 1 с + FINAL_CHECK_MARGIN_MS` (2 с, рішення 0035; якір — подія `→ SUBMISSION_UNKNOWN`, відлік — монотонний); будь-який збій перевірки не рахується; кожна перевірка ≤ `CHECK_TIMEOUT_S` 25 с і не довша за залишок до ескалації (не менше `CHECK_TIMEOUT_MIN_S` 1 с); запис результату відправки — під `shield` (скасування задачі не лишає `SUBMITTING`); знайдений ордер — id біржі одразу в БД (`record_exchange_order_id`), далі він ніколи не «не знайдено»; вхід при позиції за символом, ордер, бачений раніше, невідповідність наміру (символ, сторона, `reduceOnly`, `qty`; для виходу допустима `qty` біржі ≤ наміру — Bybit урізає reduceOnly до позиції, рішення 0035), статус `UNKNOWN` — ескалація; вхід не повторюється, вихід — новим `clientOrderId` при відкритій позиції (≤ `MAX_EXIT_RETRIES` 3); недоступність довше `unknown_escalation_s` — CRITICAL `submission_unknown_escalated` і бот `ERROR` (не з `EMERGENCY_STOP`); збій БД чи непередбачений виняток — CRITICAL і спроба `ERROR`. `SUBMITTING` — лише з `process_restarted=True` (стартова звірка). Споживачі: цикл бота (T5.2), PPM (T4.3), звірка (T4.4/T4.5) — контракт у рішенні 0028 |
| `record_exchange_order_id` | `order_state.py` | id ордера біржі, побаченого під час розв'язання, — у `SUBMISSION_UNKNOWN` без переходу і без події (OCC, лише коли id ще порожній; лог `order_seen_on_exchange`): факт «бачили на біржі» переживає виклик і рестарт |
| `link_position` | `order_state.py` | `orders.position_id` (T4.3): вхід — у транзакції PPM, що створює чи оновлює позицію; ордер біржі — до відкритої позиції символу. Ідемпотентно (та сама позиція — `False` без запису), інша позиція — `InvariantViolation`; не перехід: `version` не змінюється, подія не пишеться, лог `order_position_linked` |
| `exchange_target` | `order_state.py` | статус ордера біржі → стан (`NEW`/`UNTRIGGERED`/`TRIGGERED` → `OPEN`, `CANCELED`/`DEACTIVATED` → `CANCELED`, `UNKNOWN` → немає переходу); застосування статусів, що «перестрибують» стан або застаріли, — T3.3/T3.4 |
| `truncated_exit_filled` | `order_state.py` | `Filled` reduceOnly-виходу бота, `qty` якого біржа урізала до позиції (`qty` біржі < `qty` наміру), коли fills у БД ≥ `qty` біржі — підстава для `→ FILLED` з `filled_qty < qty` (рішення 0035); одне правило для потоку (`app/reconcile/stream.py`) і REST-звірки (T4.4/T4.5) |
| `record_fill`, `ingest_fill`, `backfill_fills`, `load_fill_legs`, `FillOutcome`, `FillResult`, `FillMismatch`, `FillIngestError`, `BackfillResult`, `INGEST_ATTEMPTS` | `fills.py` | запис виконання біржі (ТЗ §7.2, §11.2, T3.4). Дедуплікація — БД (`exec_id UNIQUE`, `ON CONFLICT DO NOTHING`): повтор — `DUPLICATE` без запису, той самий `exec_id` з іншим змістом — `FillMismatch`. Ордер — за id біржі в межах акаунта, далі за `clientOrderId`; рядок ордера `FOR UPDATE` до вставки fill (конкурентні fills одного ордера рахуються по черзі). Немає ордера і немає `clientOrderId` — ордер біржі (`import_exchange_order`: `EXCHANGE`, `FILLED`, `bot_id` активного бота символу, `reduce_only` лише для ліквідації/ADL, `LIMIT` з ціною fill для мейкера); є `clientOrderId`, але ордера немає — fill не пишеться (`UNKNOWN_ORDER`, CRITICAL `fill_unknown_order`, рішення за звіркою); розбіжність акаунта/символу/сторони/id — `FillMismatch` (CRITICAL `fill_mismatch`). Після вставки — кеш `sync_filled_qty` і стан від fill через `transition_order` з `WS`/`REST`: `SUBMITTING → OPEN → PARTIALLY_FILLED/FILLED`, `SUBMISSION_UNKNOWN`/`OPEN`/`PENDING_CANCEL` → `PARTIALLY_FILLED/FILLED`, `PARTIALLY_FILLED → FILLED` (id біржі — на кожному ребрі першого факту, навіть якщо його вже записав `record_exchange_order_id`); застарілий fill — без переходу; fill ордера в `CREATED`/`REJECTED` або `FILLED` за сумою для `CANCELED`/`EXPIRED` — пишеться, CRITICAL `fill_contradicts_order_state` і `FillResult.contradicts_order_state = True` (викликач — у звірку). `ingest_fill` — власна транзакція, повтор при `40P01` і `23505` (гонка імпорту ордера біржі) до `INGEST_ATTEMPTS` = 3; інший збій — CRITICAL `fill_ingest_failed` і виняток. `backfill_fills` — `fetch_executions` (пріоритет `RECONCILE`) і запис кожного, невдалий fill не зупиняє решту (`FillIngestError` наприкінці), `on_recorded` — якщо записано новий fill (знімок капіталу); `on_result` — кожен **новий** fill з результатом (PPM символу, T3.5/T4.3); `on_unknown` — кожен fill `UNKNOWN_ORDER` (стартова звірка шукає й імпортує ордер-сироту, T4.4); `contradictions` — скільки записаних fills суперечать стану ордера (викликач — у звірку); `last_ts_ms` — найбільший `ts_ms` отриманих fills. Позицію й `bots` модуль не чіпає. Пише в `fills` лише цей модуль (тест) |
| `import_orphan_order`, `OrphanOrderImport` | `order_state.py` | ордер-сирота (ТЗ §11.4 рядок 1, T4.4): ордер біржі з нашим `clientOrderId` (`tb` + **наш** `HOST_ID`, `client_order_id_origin = BOT`), якого немає в БД. `origin = 'ORPHAN'`, стан — `exchange_target` статусу біржі, подія `None → стан` з `WS`/`REST`, лог `orphan_order_imported`; `filled_qty` = 0 — кеш і стан далі ведуть fills (`record_fill` знаходить ордер за `clientOrderId`), ціна — лише для `LIMIT`. `bot_id` — активний бот того самого акаунта й символу або `None` (рішення власника 2026-11-24, `docs/decisions/0039-startup-reconcile.md`): вхід-сирота з ботом усиновлює PPM, без бота — `PositionAnomaly` (невідома позиція). Відмови до запису: id не нашого формату чи без id, статус `UNKNOWN`, джерело `LOCAL` — `ValueError`; чужий `HOST_ID`, `HOST_ID` ≠ `allowed_host_id` акаунта, бот іншого акаунта/символу чи `STOPPED` — `InvariantViolation`; повтор — `IntegrityError` (`client_order_id UNIQUE`) |
| `import_exchange_order`, `ExchangeOrderImport`, `sync_filled_qty`, `FilledQty`, `FillOverflow` | `order_state.py` | ордер біржі з першого fill (`origin = 'EXCHANGE'`, без `clientOrderId`, одразу `FILLED`, подія `None → FILLED` з `WS`/`REST`, лог `exchange_order_imported`); кеш `filled_qty` = сума `fills.qty` (і `qty = max(qty, filled_qty)` для `EXCHANGE`) без зміни стану й `version` — це кеш, не перехід; сума fills ордера бота більша за `qty` — `FillOverflow` до запису (CRITICAL `fill_overflow`) |
| `fills_pnl`, `FillLeg`, `FillsPnl`, `SETTLE_CURRENCY` | `pnl.py` | позиція, середня ціна входу, комісії й реалізований PnL лише з fills (ТЗ §7.2, §15): one-way неттінг у порядку `(ts_ms, exec_id)` — доливання з середньозваженою, закриття за середньою, розворот за ціною fill; `net_pnl(funding)` = реалізований + funding − комісії; комісія не в `USDT`, дубль `exec_id`, не-`Decimal` — `ValueError`; власний контекст `Decimal` (`app.risk.numbers.fixed_context`) |
| `BotState`, `ALLOWED_STATUS_TRANSITIONS`, `BOT_STATUS_STRENGTH`, `AUTO_EXIT_REASONS`, `check_status_transition`, `reconcile_trigger`, `process_start`, `resume_after_reconcile`, `escalate_error`, `with_pause_reason`, `without_pause_reason`, `mark_reconciling`, `mark_account_reconciling`, `mark_process_start`, `resume_from_reconcile`, `mark_error`, `add_pause_reason`, `remove_pause_reason`, `BotStatusChange`, `BotStatusConflict`, `BotStatusViolation` | `bot_status.py` | **єдиний писач** `bots.status` і `pause_reasons` (рішення 0031 п. 3, T3.5; тест). Граф ТЗ §6.1 — таблиця `ALLOWED_STATUS_TRANSITIONS` (поза нею — `BotStatusViolation`); `BotState` — ті самі умови, що CHECK-и `bots` (`RUNNING` без причин, `PAUSED` з причиною, відомі коди; інакше `ValueError`). Сила `EMERGENCY_STOP` > `ERROR` > `STARTING` = `RECONCILING` > `PAUSED` > `RUNNING`: тригер (звірка, `ERROR`, пауза) статус не послаблює, `STOPPED` не змінює. Тригер звірки — `RUNNING`/`PAUSED` → `RECONCILING` (`mark_account_reconciling` — усі боти акаунта, за id); старт процесу (T4.4) — `RUNNING`/`PAUSED`/`RECONCILING` → `STARTING` з тими самими причинами (`mark_process_start` — усі боти акаунта, до запуску потоку й циклів), `ERROR`/`EMERGENCY_STOP`/`STOPPED` лишаються; вихід зі звірки — `RECONCILING`/`STARTING` → `RUNNING` без причин, `PAUSED` з причинами (умови виходу — викликач, T4.4/T4.5); `ERROR` — з `STARTING`/`RUNNING`/`PAUSED`/`RECONCILING`, причини лишаються; причина паузи дописується за будь-якого статусу (`RUNNING` → `PAUSED`); автоматично знімається лише `AUTO_EXIT_REASONS` (ТЗ §6.1), решта — `ValueError` (вручну, T6.2). Запис — `UPDATE … WHERE id AND version` у транзакції викликача; програна гонка — перечитати й повторити до `attempts` (за замовчуванням `STATUS_WRITE_ATTEMPTS` = 5), далі `BotStatusConflict`; без змін — `None` і без нового `version`. Коміт і лог — за викликачем. Ребра життєвого циклу (T5.1) і `EMERGENCY_STOP` (T4.6) уже в графі, операції додають ці задачі |
| `instrument_pause_transition`, `apply_instrument_pauses`, `INSTRUMENT_NOT_TRADING`, `InstrumentPauseConflict` | `instrument_status.py` | додати/зняти причину `INSTRUMENT_NOT_TRADING` через `bot_status` (`add_pause_reason` / `remove_pause_reason`, дві спроби OCC; далі `InstrumentPauseConflict` — підклас `BotStatusConflict` — відкочує знімок); `RUNNING` ↔ `PAUSED` лише через неї; `RUNNING` з причиною (неможливий рядок) — `ValueError` |

## Таблиці БД

- `bots` — `account_id` + `mode` (складений FK на `exchange_accounts (id, mode)`), `symbol`, `timeframe`, `status`
  (`STOPPED`, `STARTING`, `RUNNING`, `PAUSED`, `RECONCILING`, `ERROR`, `EMERGENCY_STOP`), `pause_reasons TEXT[]`
  (лише коди ТЗ §6.1), `model_version`, `pending_model_version` (FK на `models`, різні), `config`, `version` (OCC).
  Частковий **`UNIQUE (account_id, symbol) WHERE status <> 'STOPPED'`**; `PAUSED` має ≥ 1 причину, `RUNNING` — жодної
  (інші статуси можуть зберігати причини). Тригер `ctb_bots_guard()`: `account_id`, `mode`, `symbol` незмінні;
  перехід у `STOPPED` відхиляється, поки в бота є `OPEN`-позиція або нетермінальні ордери (ТЗ §6.2).
  Тригер `ctb_bot_children_guard()` на вставці ордера (і `UPDATE OF bot_id`) та позиції бере `FOR SHARE` на рядок
  бота: паралельна зупинка чекає на коміт вставки й бачить її (тест `tests/db/test_concurrency.py`). Вхідний ордер
  для `STOPPED` бота відхиляється; виходи (`reduce_only`) і позиції — ні.
  Попередній статус після `RECONCILING` не зберігається окремо: його відновлює `bot_status.resume_after_reconcile` за
  `pause_reasons` (рішення 0031 п. 1). Статус і причини пише лише `bot_status.py`.
  Пауза інструмента (T1.7, `instrument_status.py`): неторговий статус додає `INSTRUMENT_NOT_TRADING` і з `RUNNING`
  переводить у `PAUSED`; інші статуси (`EMERGENCY_STOP`, `ERROR`, `STOPPED`, `STARTING`, `RECONCILING`, уже `PAUSED`)
  лишаються, причина лише дописується. Повернення в `Trading` знімає лише цю причину; `PAUSED` без причин, що
  лишились, стає `RUNNING`. SL не знімається. T5.1 не має виходити в `RUNNING`, поки причина стоїть
  (CHECK `running_has_no_reason`), а стартовий `refresh` має йти лише після переведення ботів у `STARTING`:
  інакше модуль поверне `PAUSED` лише з цією причиною в `RUNNING` до стартової звірки (ТЗ §11.1). Лог `instrument_not_trading` / `instrument_trading_resumed`; Telegram — T5.6.
- `signals` — **`UNIQUE (bot_id, entry_candle_open_time_ms)`**; `features_candle_open_time_ms <
  entry_candle_open_time_ms` (look-ahead), `computed_at_ms ≥ entry_candle_open_time_ms − 1000` (допуск годинника); `primary_signal`
  `LONG`/`SHORT`, `prediction` `LONG`/`SHORT`/`NONE`, `probability` ∈ [0, 1], `expected_edge_atr`, `decision`
  `ENTER`/`SKIP`, `status` `NEW`/`EXECUTING`/`DONE`/`EXPIRED_UNEXECUTED`.
- `orders` — **`client_order_id UNIQUE`** у форматі `^tb[a-z0-9]{2}[0-9a-f]{32}$` (порожній лише для
  `origin = 'EXCHANGE'`); `state` — 10 станів ТЗ §7.1;
  `reduce_only`, `qty > 0`, `0 ≤ filled_qty ≤ qty` (кеш суми `fills`), `price` для `LIMIT`; `UNIQUE (account_id,
  exchange_order_id)`. Частковий **`UNIQUE (signal_id) WHERE NOT reduce_only`** — один вхід на сигнал (виходів з тим
  самим сигналом може бути кілька). `origin`:
  - `BOT` — цикл бота; вхід (не `reduce_only`) — лише з сигналом, у **кожному** режимі;
  - `MANUAL_TEST` — `[Test Long]`/`[Test Short]` (ТЗ §16), лише не в Live, без сигналу;
  - `ORPHAN` — ордер з нашим `HOST_ID`, знайдений при звірці (ТЗ §11.4); `bot_id` може бути порожнім;
  - `EXCHANGE` — створений біржею (спрацювання TP/SL позиції, ліквідація, ADL): без `clientOrderId`, але його
    fills записуються (PnL — лише з `fills`).
  `ORPHAN`/`EXCHANGE` — без сигналу, з `exchange_order_id` і ніколи не в `CREATED`/`SUBMITTING`.
  Тригер `ctb_orders_guard()`: ідентичність ордера незмінна (акаунт, режим, `origin`, символ, сторона, тип,
  `reduce_only`, `qty` — у `EXCHANGE` лише зростає; `client_order_id`, `signal_id`; `bot_id` і
  `exchange_order_id` — після заповнення), з
  термінального стану переходів немає, DELETE/TRUNCATE заборонені; `filled_qty`, `position_id`, `price` змінні.
  Обмежень на поєднання стану й `filled_qty` немає: fill з WS може прийти раніше за відповідь REST.
- `order_events` — **append-only** (тригер): `from_state` (NULL лише для першого запису), `to_state`, `source`
  `WS`/`REST`/`LOCAL`, `reason`, `payload`, `ts_ms`. Граф переходів у БД не дублюється — T3.1 (`order_state.py`).
- `fills` — **`exec_id UNIQUE`** (дедуплікація WS/REST, `ON CONFLICT DO NOTHING`), `price > 0`, `qty > 0`, `fee`
  (може бути від'ємною), `fee_currency`, `is_maker`, `ts_ms`, `mode`; FK `(order_id, account_id, mode, symbol, side)`
  — символ і сторона fill дорівнюють ордеру. Fill на ордер у `SUBMITTING` чи термінальному стані дозволений.
  Пише лише `fills.py` (T3.4).
- `positions` — `side` `LONG`/`SHORT`, `status` `OPEN`/`CLOSED`/`CLOSED_EXTERNALLY`, `protection_status`
  `ENTRY_FILLED_UNPROTECTED`/`PROTECTED` (обов'язковий для `OPEN`; для `ENTRY_FILLED_UNPROTECTED` потрібен
  `unprotected_since_ms`), SL/TP і тригери, `entry_atr`, `max_hold_bars`, `realized_pnl`, `version`. Частковий
  **`UNIQUE (account_id, symbol) WHERE status = 'OPEN'`** (one-way mode); `closed_at_ms` заданий ⇔ не `OPEN`
  (порядок `opened_at_ms`/`closed_at_ms` не перевіряється: час відкриття може бути локальним, закриття — біржовим).
  Відкриту позицію видалити не можна (`ctb_positions_guard()`).
- `decision_log` — `stage` `SIGNAL`/`RISK`/`ORDER`/`RESULT`, `decision`, `reason_code`, `probability`,
  `expected_edge_atr`, `slippage_atr`, `details`, `ts_ms`; сигнал і ордер — того самого бота (складені FK).
- Узгодженість: складені FK `(bot_id, account_id, mode) → bots`, `(signal_id, bot_id) → signals`,
  `(order_id, account_id, mode, symbol, side) → orders`, `(position_id, account_id, mode) → positions` — акаунт і
  режим не можуть розійтися; `signal_id` без `bot_id` заборонений (інакше FK з NULL не перевірявся б). Символ у
  всіх таблицях — канонічний CCXT (`app.core.db.SYMBOL_RE`, напр. `BTC/USDT:USDT`).

Схема створюється міграцією `migrations/versions/0001_initial_schema.py`; обмеження й тригери перевіряють `tests/db/test_constraints.py`, `tests/db/test_guards.py` і `tests/db/test_migrations.py`.


## Стан реалізації

| Задача | Статус | Що зроблено |
| --- | --- | --- |
| T0.4 | `[x]` | таблиці `bots`, `signals`, `orders`, `order_events`, `fills`, `positions`, `decision_log` |
| T1.7 | `[x]` | пауза `INSTRUMENT_NOT_TRADING`: `RUNNING` ↔ `PAUSED`, інші статуси не знімаються |
| T3.1 | `[x]` | машина станів ордера: граф з джерелом події, OCC, write-ahead (рішення 0027) |
| T3.3 | `[x]` | відправка ордера й розв'язання `SUBMISSION_UNKNOWN`, блок входів, `CREATED → REJECTED` (`NOT_SENT`) (рішення 0028) |
| T3.4 | `[x]` | запис fills з дедупом WS/REST, ордери біржі, стан ордера від fill, PnL з fills (`ledger` і `equity_snapshots` — `app/risk`) |
| T3.5 | `[x]` | модуль статусів бота `bot_status.py` (граф §6.1, сила, OCC); на нього переведено `submission._bot_error` і `instrument_status.py`; `backfill_fills` повідомляє про кожен новий fill і суперечності (споживач — `app/reconcile/stream.py`) |
| T4.4 | `[~]` | частина 1/3: `import_orphan_order` (сирота з нашим `HOST_ID`, рішення 0039), `mark_process_start` (старт процесу → `STARTING`); стартова звірка — `app/reconcile/startup.py` (частини 2–3) |
| T5.1 | `[ ]` | Статуси бота, OCC, блокування |
| T5.2 | `[ ]` | Цикл бота на закритті свічки |
| T5.3 | `[ ]` | Входи, виходи, time-stop |
| T5.4 | `[ ]` | Перемикання моделі |

---
description: Правила для торгового ядра — ордери, машина станів, бот, звірка, Emergency Stop
paths:
  - "apps/backend/app/trading/**"
  - "apps/backend/app/reconcile/**"
  - "apps/backend/app/exchange/**"
---

# Торгове ядро (ТЗ §6, §7, §10, §11)

## Машина станів ордера
- Дозволені переходи — лише з таблиці ТЗ §7.1, зберігаються **в одному місці** (словник/таблиця переходів), а не розкидані `if`-ами.
- Кожен перехід: `UPDATE orders ... WHERE id = :id AND version = :v` (OCC) + запис у `order_events` (append-only, з джерелом WS/REST/LOCAL) в **одній транзакції**.
- Write-ahead: `CREATED → SUBMITTING` комітиться до мережевого виклику. Мережевий виклик ніколи не виконується всередині відкритої DB-транзакції.
- Вхід (`reduce_only = False`) — лише з допуском `RiskGate`: `create_order(..., permit=)` і `begin_submission(..., permit=)` / `submit_order(..., permit=)` (рішення 0036). `begin_submission` у транзакції write-ahead входу ще раз перевіряє статус акаунта (`system_state` `FOR SHARE`: не `NORMAL` чи активний Emergency Stop — `SubmissionBlocked`, T4.2). Допуск живе лише в пам'яті процесу: `CREATED`-вхід після рестарту — `NOT_SENT`. Виходи допуску не мають.
- Таймаут / обрив / 5xx → `SUBMISSION_UNKNOWN`, а не `REJECTED`. Після «не знайдено → REJECTED»: вхідний ордер **не повторюється**, вихід `reduceOnly` — новим ордером з новим `clientOrderId`; з термінальних станів переходів немає. Розв'язання — строго за алгоритмом ТЗ §7.2 (до 3 перевірок за `clientOrderId`, ескалація через `unknown_escalation_s`).
- Поки в бота є ордер у `SUBMISSION_UNKNOWN` або `SUBMITTING` — нові **входи** цього бота не відправляються (`order_state.check_entry_allowed` / `SubmissionBlocked`; заблокований вхід — `CREATED → REJECTED`, `NOT_SENT`, сигнал `EXPIRED_UNEXECUTED`). Виходи `reduceOnly`, SL і Emergency Stop не блокуються (рішення 0028). Відправка, скасування **записаних** ордерів (`orders`) і розв'язання — лише `app/trading/submission.py` (`submit_order`, `cancel_order` з write-ahead `PENDING_CANCEL`, `resolve_unknown`); ордери біржі без запису в БД (залишкові умовні TP/SL після закриття — PPM, ручні — Emergency Stop) скасовуються адаптером напряму.
- `PENDING_CANCEL → FILLED/PARTIALLY_FILLED` — легальний перехід (ордер встиг виконатись). Не трактувати як помилку.
- `OPEN/PARTIALLY_FILLED/SUBMISSION_UNKNOWN → CANCELED` — скасування біржею без запиту бота (рішення 0027), лише з подією `WS`/`REST`. Джерело події задане для кожного ребра (`order_state.TRANSITION_SOURCES`): факт біржі з `LOCAL` — помилка інваріанта.
- `OPEN → EXPIRED` — лише факт біржі; тайм-аут входу `entry_timeout_s` — скасування через `PENDING_CANCEL`, не локальний `EXPIRED` (інакше живий на біржі ордер вибуде з активних і новий вхід дасть подвійну позицію). `SUBMISSION_UNKNOWN → REJECTED` — локально («не знайдено») або з біржі («знайдено відхиленим»).
- Fills (T3.4): лише `app/trading/fills.py` — дедуп за `exec_id` у БД, ордер за id біржі/`clientOrderId` під `FOR UPDATE`, стан від fill через `transition_order` (`WS`/`REST`), ордер біржі без id — `import_exchange_order`; fill невідомого ордера з `clientOrderId` не пишеться (CRITICAL, звірка). Обробник fills не чіпає рядок `bots` і позицію; при `40P01` транзакція повторюється.
- Код: `app/trading/order_state.py` — `transition_order` (OCC за `id`/`version`/`state`/`clientOrderId` + подія в одному savepoint, коміт за викликачем; `payload` перевіряється до запису; `exchange_order_id` — лише з подією біржі й обов'язковий на першому факті; виняток — `record_exchange_order_id`: id ордера, побаченого під час розв'язання, записується в `SUBMISSION_UNKNOWN` без переходу, рішення 0028), `begin_submission` (write-ahead у власній транзакції з комітом до повернення; виняток — `place_order` не викликати), `OrderConflict` (програна гонка) ≠ `InvariantViolation` (поза графом). Писати в `orders`/`order_events` інше місце не може (тест).

## Цикл бота
- `asyncio.Lock` на бота; advisory lock на процес; `version` (OCC) у `bots`.
- Порядок кроків — ТЗ §6.3. Кожен крок ідемпотентний: `UNIQUE(bot_id, entry_candle_open_time_ms)` для сигналів, `UNIQUE(signal_id)` для вхідного ордера.
- Відновлення після падіння між сигналом і ордером — ТЗ §6.3 (статуси `NEW → EXECUTING → DONE | EXPIRED_UNEXECUTED`).
- При відкритій позиції сигнал лише логується: ні розвороту, ні доливання.
- SL/TP множники — лише з `model_metadata.target_params`; `max_hold_bars ≤ horizon_bars`.
- Усі виходи — `reduceOnly`.

## Статуси
- `RUNNING` — єдиний статус, у якому дозволені нові входи. `RECONCILING`, `PAUSED`, `ERROR`, `EMERGENCY_STOP`, `STARTING` — ні, але захист і закриття дозволені (у `EMERGENCY_STOP` — закриття і постановка/відновлення SL без трейлінгу, рішення 0031). Після T3.5 статус бота пише лише модуль статусів (`app/trading/bot_status.py`); вихід із `RECONCILING` — у попередній статус (за `pause_reasons`).
- Вихід з `EMERGENCY_STOP` та `HALTED` — лише вручну через API з підтвердженням.
- `PAUSED` завжди має одну чи кілька причин (`pause_reasons`); правила автоматичного/ручного виходу — лише за таблицею ТЗ §6.1. Бот виходить з паузи, коли знято **всі** причини. Не додавай автоматичний вихід для причин, позначених «лише вручну».
- Бот не стартує, якщо поточний `HOST_ID` не дорівнює `allowed_host_id` його акаунта (ТЗ §6.4).

## Звірка
- Старт: боти не стають `RUNNING` до повної звірки ТЗ §11.1.
- Розбіжності — строго таблиця ТЗ §11.4. Невідома позиція **не усиновлюється** автоматично. Ордер з префіксом `tb` і чужим `HOST_ID` → усі боти акаунта `PAUSED` (`FOREIGN_HOST_ORDERS`), ордер не чіпати.
- Розрив приватного WS → `RECONCILING` для всіх ботів акаунта + негайна REST-звірка.

## Emergency Stop
- Не атомарний, але ідемпотентний і відновлюваний: кожен крок пишеться в `emergency_steps`; після рестарту цикл продовжується з потрібного кроку.
- SL/TP не знімаються, доки позиція не підтверджена закритою.
- Область дії — один акаунт або «Зупинити все» (по запуску на кожен акаунт).
- Ціль — 0 позицій і 0 ордерів на символах ботів акаунта, включно з ручними; ордери з чужим `HOST_ID` не чіпати (рішення 0031). Не `COMPLETED`, поки є вхідні ордери в дорозі.
- `COMPLETED`, а на символах цілі знову позиція чи ордер — періодична звірка повертає той самий запуск на крок 2 (`emergency.reopen_completed_run` + `wake`). Вихід — лише `emergency.release_emergency_stop` (`COMPLETED`, чиста звірка після `completed_at_ms`, порожні БД і біржа, підтверджений `audit_log` `emergency.release`): `RELEASED` і `emergency_run_id = NULL` однією транзакцією, боти → `STOPPED` окремо; `HALTED` знімається окремо (`release_halted`).
- Архітектура блоку Б1 (події, власники станів, збої) — `docs/architecture/b1-trading-loop.md`.

## Rate limiter
- Усі REST-виклики — через єдиний rate limiter з пріоритетами: захист/аварійні > звірка > дані.
- Backfill ніколи не блокує захисні виклики.
- Один лімітер на торговий процес; приватні запити — лише через чергу акаунта на хості його режиму `limiter.for_account(account_id, host=PRIVATE_HOSTS[mode])` (T3.8), публічні — через `limiter.for_public(PUBLIC_HOSTS[mode])` (T3.11): 429 / `10006` одного акаунта не зупиняє SL іншого і не зупиняє `PROTECTION` свого (T4.8, рішення 0042: паузу чекають звірка і дані; вікно групи та IP-вікно — ні); IP-бан і `10018` зупиняють усі черги свого хоста Bybit, включно із захистом (бан Testnet/Demo не зупиняє Live).

## Заборонено
- `asyncio.sleep` як «синхронізація» замість перевірки стану.
- Мовчазне проковтування винятків у торговому циклі.
- Логіка, що залежить від режиму (`if mode == "demo"`) поза адаптерами. Виняток — політика, якої прямо вимагає ТЗ, як іменована константа режимів із посиланням на розділ (напр. `CORRIDOR_STOP_MODES`, ТЗ §5.7: коридор зупиняє лише Demo/Live).

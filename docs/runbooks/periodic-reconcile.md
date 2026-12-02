# Періодична звірка і розрив WS: що означають сповіщення і що робити

Поки торговий процес працює, кожен акаунт звіряється з біржею кожні `RECONCILE_INTERVAL_S` (20 с) і одразу після
тригера: розрив чи нове підключення приватного WebSocket, `SUBMISSION_UNKNOWN`, аномалія fills, стрибок годинника
(ТЗ §11.2, §11.4; код — `apps/backend/app/reconcile/periodic.py`, кроки — `apps/backend/app/reconcile/README.md`;
архітектура — Б1 §6.3). Після тригера боти акаунта в `RECONCILING`: **нові входи заборонені, біржовий SL і закриття
працюють**. Успішна звірка повертає їх у попередній статус: без причин паузи — `RUNNING`, з причинами — `PAUSED`.

Звірку запускає торговий процес (`app/trading/runtime.py`, T5.1) одразу після стартової. Задача звірок, що впала,
перезапускається з backoff (розділ «Задача акаунта впала» нижче).

> Заплановано: T5.6 — сповіщення в Telegram (зараз — лише лог
> `logs/backend/`, рівень `critical`); T6.2 — кнопки в UI. Основне закриття за time-stop на свічці в циклі бота — T5.3
> (звірка — його страховка, розділ «Time-stop» нижче).

Розбіжності, спільні зі стартовою звіркою (сирота, ордери іншого комп'ютера, невідома позиція, розмір, сторона, SL,
плече, `CLOSED_EXTERNALLY`), мають ті самі сповіщення з префіксом `periodic_` замість `startup_` — що робити, див.
`docs/runbooks/startup-reconcile.md`, розділ «Сповіщення й рішення людини».

## Розрив приватного WebSocket (ТЗ §11.2)

1. Розрив виявлено (ping/pong, тиша довше `WS_STALE_S`) — лог `private_stream_lost`, `reconcile_triggered`.
2. Усі боти акаунта → `RECONCILING` (причини паузи лишаються).
3. Паралельно з реконектом іде REST-звірка: ордери, fills, позиції. Без потоку вона нічого не підтверджує
   (`periodic_reconcile_started … stream_connected=false`).
4. Потік підключився (`private_stream_connected`) — новий прохід; успіх — боти в попередній статус.
5. Звірка не вдається довше `RECONCILE_ESCALATION_S` (60 с) — CRITICAL `reconcile_escalated` (раз на серію). Позиції
   весь час під біржовим SL.

## Як читати лог

| Що в лозі | Що зі статусом бота | Що робити |
| --- | --- | --- |
| `periodic_reconcile_resumed` | `RUNNING`, або `PAUSED` з причинами | нічого |
| `periodic_reconcile_not_confirmed` (`anomalies=[…]`) | лишається `RECONCILING` | знайти попередні CRITICAL цього `account_id`; після усунення — наступний прохід |
| `periodic_reconcile_generation_changed` | лишається `RECONCILING` | під час проходу був тригер або потік не підключений; буде новий прохід. Довго — дивитися `private_stream_down` |
| `periodic_reconcile_failed` (warning) | лишається `RECONCILING` | збій біржі (мережа, 429) чи гонка в БД; прохід повториться |
| `periodic_reconcile_crashed` (CRITICAL) | активні боти акаунта → `ERROR` | дефект або несумісні дані в БД: зберегти лог, повідомити розробника; вихід з `ERROR` — лише вручну |
| `reconcile_triggered … reason=periodic_reconcile_failed` | `RUNNING` → `RECONCILING` | звичайний прохід знайшов розбіжність: входи заблоковано до успішної звірки; причина — у CRITICAL перед ним |
| `reconcile_escalated` (CRITICAL) | `RECONCILING` | звірка не вдається довше 60 с: перевірити мережу й доступність Bybit, `private_stream_down`, `error_type` у `periodic_reconcile_failed`, аномалії. `reconcile_recovered` — минуло |
| `periodic_reconcile_blocked` (CRITICAL) | — | ключ не перевірено цим процесом або акаунт іншого комп'ютера (`/system/keys`, getting-started §7) |
| `periodic_account_config_invalid` | бот лишається `STARTING` | акаунт Bybit не UTA 2.0 / не isolated / не one-way (CRITICAL) — виправити в кабінеті (рішення 0033); `warning` — біржа не відповіла, повтор |
| `periodic_submitting_stuck` (CRITICAL) | бот лишається `RECONCILING` | ордер завис у `SUBMITTING` довше `UNKNOWN_ESCALATION_S`: перевірити ордер на біржі за `client_order_id`; ордер попереднього процесу розв'яже стартова звірка (перезапуск), інакше — розробнику |
| `periodic_time_stop_close` (warning) | не змінюється | позиція старша за `max_hold_bars`: звірка відправила `reduceOnly` market (розділ «Time-stop»); нічого |
| `periodic_time_stop_rejected` (CRITICAL) | не змінюється | біржа відхилила закриття: позиція під біржовим SL, наступний прохід (≤ 20 с) шле новий ордер. Повторюється — перевірити позицію й причину відмови (`reject_code` в `order_events`) на біржі; закрити вручну, якщо треба |
| `periodic_time_stop_escalated` (CRITICAL) | не змінюється | доля закриття невідома: ордер лишився `SUBMISSION_UNKNOWN`, його розв'язує фонове розв'язання (не знайдено — новий вихід); поки воно йде, time-stop нового ордера не шле |
| `periodic_time_stop_exit_in_flight` (info, кожен прохід) | не змінюється | на символі вихід бота ще в дорозі: чекаємо його. Довго — знайти ордер у `orders` (`reduce_only`, стан не термінальний) і перевірити на біржі за `client_order_id` |
| `periodic_created_exit_stale` (CRITICAL, раз на ордер) | не змінюється | вихід лишився `CREATED` (відправку обірвано до write-ahead): на біржу він не пішов; time-stop його не чекає. Розробнику — як ордер лишився `CREATED` |
| `periodic_time_stop_size_mismatch` (warning) | `RECONCILING` | розмір позиції на біржі ≠ розміру з fills (`POSITION_SIZE_MISMATCH`): time-stop не закриває чужу частину; рішення — runbook стартової звірки, «розмір» |
| `periodic_time_stop_failed` (warning) / `periodic_time_stop_crashed` (CRITICAL) | crashed — боти акаунта `ERROR` | збій закриття: передбачений (мережа) — повтор наступним проходом; непередбачений — зберегти лог, розробнику |
| `periodic_time_stop_check_failed` (CRITICAL раз на позицію) | не змінюється | свічка входу позиції в майбутньому (збій годинника чи даних): time-stop не рахується, перевірити `signals.entry_candle_open_time_ms` / `positions.opened_at_ms` і годинник |
| `periodic_time_stop_left_to_emergency` (warning) | — | активний Emergency Stop закриває позиції сам; нічого |
| `submission_unknown_escalated` (CRITICAL, повторюється кожні 20 с) | бот `ERROR` | невизначений ордер не вдалося розв'язати: перевірити на біржі за `client_order_id` (runbook стартової звірки, «невизначений ордер») |
| `periodic_position_of_entry_in_flight` (warning) | лишається `RECONCILING` | біржа вже показує позицію входу, а fill ще не записано (журнал виконань відстає): нічого, наступний прохід |
| `periodic_resume_undone` (warning) | знову `RECONCILING` | тригер прийшов під час виходу зі звірки; наступний прохід |
| `periodic_clock_blocks_entries` | лишається `RECONCILING` | годинник ОС розходиться з біржею ≥ 1 с — увімкнути синхронізацію часу ОС |

## Time-stop (ТЗ §6.6, §11.4)

Позиція з `max_hold_bars`, чий вік (від відкриття свічки входу сигналу; без сигналу — від відкриття бару, у якому
позицію відкрито) дійшов до межі, а позиція на біржі ще є (та сама сторона й розмір), закривається звіркою
`reduceOnly` market з новим `clientOrderId` (пріоритет захисту, фоновою задачею). Нового ордера немає, поки на символі
вихід бота ще в дорозі (`periodic_time_stop_exit_in_flight`) або в акаунта активний Emergency Stop. Відхилене закриття
повторюється наступним проходом. Весь цей час позиція під біржовим SL. На підтвердження звірки time-stop не впливає.

`max_hold_bars` позиції бота береться із сигналу входу (`min(bots.config["max_hold_bars"], horizon_bars моделі)`,
T5.3, рішення 0046). Позиції без нього — відкриті до міграції 0013, ручні тестові входи, сироти без сигналу або
позиція, для якої не вдалося прочитати горизонт моделі (CRITICAL `position_max_hold_bars_unknown`), — time-stop не
закриває: вони лише під біржовим SL.

`CLOSED_EXTERNALLY` (позицію закрито поза ботом, fill виходу не знайдено) у серії збитків рахується **збитком** за будь-якого
PnL (рішення 0040): після такого закриття бот може зайве піти в `COOLDOWN` — це очікувано.

## Задача акаунта впала (T5.1)

Кожна задача акаунта в торговому процесі під наглядом (`apps/backend/app/trading/runtime.py`, b2 §4 «Ізоляція»).
Смерть задачі одного акаунта не зупиняє захист цього акаунта й інші акаунти.

| Що в лозі | Що зі статусом бота | Що робити |
| --- | --- | --- |
| `runtime_task_died` (CRITICAL, `task=stream` / `reconcile` / `emergency` / `protection:<символ>`) | активні боти акаунта → `RECONCILING` | нічого негайно: входи акаунта заблоковано, задача перезапуститься. Зберегти лог і повідомити розробника — це дефект. Тип помилки: для `stream` / `reconcile` — `error_type` цієї події, для `emergency` — `emergency_stop_task_died`, для `protection:<символ>` — `protection_worker_died` перед нею |
| `runtime_task_restart_scheduled` (`deaths`, `delay_ms`) | `RECONCILING` | пауза перед перезапуском росте 1 с … 60 с; задача, що прожила 60 с, починає серію заново. Часті повтори — дефект, що повторюється: розробнику |
| `runtime_task_restarted`, далі `entries_released` | `RECONCILING`, потім `RUNNING` / `PAUSED` | блок знято, але входи відкриє лише звірка, підтверджена після зняття (`periodic_reconcile_resumed`) |
| `runtime_task_died` з `task=supervisor:<назва>` або `task=restart:<назва>` | `RECONCILING` до рестарту | упав сам нагляд чи перезапуск компонента (дефект): входи акаунта заблоковано до перезапуску процесу; задачу, яку не вдалося перезапустити (напр. Emergency Stop), ніхто не перезапустить. Захист інших задач працює. Перезапустити процес у зручний момент |
| `protection_start_failed` (CRITICAL) | `STARTING` | стартова перевірка символів PPM не пройшла: входи акаунта заблоковано до перезапуску процесу, символи перевірить стартова звірка |

# Періодична звірка і розрив WS: що означають сповіщення і що робити

Поки торговий процес працює, кожен акаунт звіряється з біржею кожні `RECONCILE_INTERVAL_S` (20 с) і одразу після
тригера: розрив чи нове підключення приватного WebSocket, `SUBMISSION_UNKNOWN`, аномалія fills, стрибок годинника
(ТЗ §11.2, §11.4; код — `apps/backend/app/reconcile/periodic.py`, кроки — `apps/backend/app/reconcile/README.md`;
архітектура — Б1 §6.3). Після тригера боти акаунта в `RECONCILING`: **нові входи заборонені, біржовий SL і закриття
працюють**. Успішна звірка повертає їх у попередній статус: без причин паузи — `RUNNING`, з причинами — `PAUSED`.

Звірку запускає торговий процес (`app/trading/runtime.py`, T5.1) одразу після стартової. Задача звірок, що впала,
перезапускається з backoff (розділ «Задача акаунта впала» нижче).

Події рівня `critical` (лог `logs/backend/`) надходять і в Telegram, якщо задано `TELEGRAM_*`
(`apps/backend/app/notify/README.md`).

Зняття причин «лише вручну» — кнопка «Зняти» на «Огляді» (`DELETE /bots/{id}/pause-reasons/{reason}`, T6.11).
Live просить підтвердження. Що робити з розбіжністю до зняття — абзац «Рішення людини через API» в
[`startup-reconcile.md`](startup-reconcile.md).

Ордери, на які посилаються сповіщення нижче (`SUBMITTING`, `SUBMISSION_UNKNOWN`, вихід за time-stop), видно у вкладці
«Ордери» (група «Торгівля», T6.16, лише перегляд): призначення «Вихід», причина «За часом», стан словами,
`clientOrderId` для пошуку на біржі. Вкладка нічого не змінює.

Закриття за time-stop веде виконавець time-stop акаунта (`app/trading/time_stop.py`, T5.3 2/3), а не звірка: крок 7а
лише будить його (розділ «Time-stop» нижче).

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
| `periodic_submitting_stuck` (CRITICAL) | бот лишається `RECONCILING` | ордер завис у `SUBMITTING` довше `UNKNOWN_ESCALATION_S`: перевірити ордер на біржі за `client_order_id`; ордер попереднього процесу розв'яже стартова звірка (перезапуск); власний time-stop-вихід (`exit_reason = TIME_STOP`) виконавець time-stop розв'яже сам (T5.12, рішення 0052, подія `time_stop_resolving_exit` з `stale_submitting=true`); інакше — розробнику |
| `time_stop_close` (warning) | не змінюється | позиція старша за `max_hold_bars`: виконавець time-stop відправив `reduceOnly` market з ознакою `TIME_STOP` (розділ «Time-stop»); нічого |
| `time_stop_rejected` (CRITICAL, раз на серію) / `time_stop_rejected_again` (warning) | не змінюється | біржа відхилила закриття: позиція під біржовим SL, новий ордер — після паузи backoff позиції (15 с, ×2, до 5 хв, jitter ±20 %; свічка бота й крок 7а паузу не обходять, T5.12). Серія закінчується, коли вихід прийнято або позиція вже не на time-stop; після рестарту процесу — знову CRITICAL (перезапуск виконавця наглядом серію не скидає). Повторюється — перевірити позицію й причину відмови (`reject_code` в `order_events`) на біржі; закрити вручну, якщо треба |
| `time_stop_escalated` (CRITICAL) | не змінюється | доля закриття невідома: ордер лишився `SUBMISSION_UNKNOWN`; його розв'язує крок 4 звірки або сам виконавець після `UNKNOWN_ESCALATION_S` (не знайдено — новий вихід з тією самою ознакою); поки ордер невизначений, нового time-stop немає |
| `time_stop_resolving_exit` / `time_stop_exit_resolved` (warning / info) | — | виконавець розв'язує власний time-stop-вихід: попереднього процесу, невизначений довше `UNKNOWN_ESCALATION_S` або (`stale_submitting=true`, T5.12) завислий у `SUBMITTING` довше `UNKNOWN_ESCALATION_S` без задачі, що його відправляє; нічого. `stale_submitting=true` — ще й шукати поруч `submission_record_failed` (збій БД) |
| `time_stop_exit_in_flight` (info) | не змінюється | на символі вихід ще в дорозі (свій time-stop, PPM, Emergency Stop): чекаємо його. Довго — знайти ордер у `orders` (`reduce_only`, стан не термінальний) і перевірити на біржі за `client_order_id` |
| `time_stop_created_exit_abandoned` (CRITICAL) | не змінюється | власний time-stop-вихід лишився `CREATED` (відправку обірвано до write-ahead): знято `NOT_SENT`, виконавець шле новий. Розробнику — як ордер лишився `CREATED` |
| `time_stop_created_exit_stale` (CRITICAL, раз на ордер) | не змінюється | чужий вихід (PPM, Emergency Stop) лишився `CREATED`: на біржу він не пішов; time-stop його не чекає і не знімає. Розробнику — як ордер лишився `CREATED` |
| `time_stop_size_mismatch` (warning) | `RECONCILING` (крок 6) | розмір позиції на біржі ≠ розміру з fills (`POSITION_SIZE_MISMATCH`): time-stop не закриває чужу частину; рішення — runbook стартової звірки, «розмір» |
| `time_stop_exit_exists` (info) | — | живий time-stop-вихід цієї позиції вже є (частковий UNIQUE): другий не шлеться; нічого |
| `exit_retry_superseded` (warning) | — | повтор time-stop-виходу не створено: інший живий time-stop-вихід тієї самої позиції вже є; нічого |
| `periodic_time_stop_retry_left_to_executor` / `startup_time_stop_retry_left_to_executor` (info) | — | крок 4 звірки розв'язав time-stop-вихід, а повтор віддав виконавцю time-stop (time-stop-ордери шле лише він, T5.12, рішення 0052); `executor_woken=false` — виконавець підхопить позицію на своєму тіку (15 с); нічого |
| `exit_retry_skipped_position_closed` (warning) | — | повтор виходу (крок 4 звірки, `submit_order` чи виконавець time-stop) не створено: позицію виходу в БД уже закрито, а на біржі за символом — інша позиція тієї самої сторони (T5.12); її не чіпаємо — її розбирає крок 6 звірки (невідома позиція); нічого |
| `time_stop_failed` (warning) | не змінюється | передбачений збій виконавця (мережа, гонка): повтор на наступному проході |
| `time_stop_crashed` (CRITICAL) + `runtime_task_died` (`task=time_stop`) | `RECONCILING` до нової звірки | непередбачений збій виконавця: входи акаунта заблоковано, виконавця перезапущено з backoff (розділ «Задача акаунта впала»); зберегти лог, розробнику |
| `time_stop_check_failed` (CRITICAL раз на позицію, далі warning) | не змінюється | свічка входу позиції в майбутньому (збій годинника чи даних): time-stop не рахується, перевірити `signals.entry_candle_open_time_ms` / `positions.opened_at_ms` і годинник. Звірка пише те саме як `periodic_time_stop_check_failed` (warning) |
| `time_stop_left_to_emergency` (warning) | — | активний Emergency Stop закриває позиції сам; нічого |
| `periodic_time_stop_executor_missing` (CRITICAL, раз) | — | звірка без виконавця time-stop (дефект збирання): позиції на time-stop лише під біржовим SL — розробнику |
| `submission_unknown_escalated` (CRITICAL, повторюється кожні 20 с) | бот `ERROR` | невизначений ордер не вдалося розв'язати: перевірити на біржі за `client_order_id` (runbook стартової звірки, «невизначений ордер») |
| `periodic_position_of_entry_in_flight` (warning) | лишається `RECONCILING` | біржа вже показує позицію входу, а fill ще не записано (журнал виконань відстає): нічого, наступний прохід |
| `periodic_resume_undone` (warning) | знову `RECONCILING` | тригер прийшов під час виходу зі звірки; наступний прохід |
| `periodic_clock_blocks_entries` | лишається `RECONCILING` | годинник ОС розходиться з біржею ≥ 1 с — увімкнути синхронізацію часу ОС |

## Time-stop (ТЗ §6.6, §11.4)

Позиція з `max_hold_bars`, чий вік (від відкриття свічки входу сигналу; без сигналу — від відкриття бару, у якому
позицію відкрито) дійшов до межі, а позиція на біржі ще є (та сама сторона й розмір), закривається **виконавцем
time-stop акаунта** (`app/trading/time_stop.py`, T5.3 2/3): `reduceOnly` market з новим `clientOrderId`, ознакою
`TIME_STOP` (`orders.exit_reason`) і пріоритетом захисту. Будять його закриття свічки бота і крок 7а звірки, а сам він
прокидається кожні 15 с. Звірці для цього проходити не треба: прохід, що впав або зупинився на допуску (ключ ще
перевіряється), time-stop не скасовує.

Нового ордера немає, поки на символі вихід ще в дорозі (`time_stop_exit_in_flight`) або в акаунта активний Emergency
Stop. Один живий time-stop-вихід на позицію тримає й БД (частковий UNIQUE). Відхилене закриття повторюється
новим ордером після паузи backoff позиції (15 с, ×2, до 5 хв; T5.12). Свічка бота будить виконавця з межею свічки за
часом біржі ще до докачування даних: позиція, чия межа — ця свічка, закривається на ній, навіть якщо локальний
годинник трохи відстає (до 1 с). Власний невизначений вихід виконавець розв'язує сам: попереднього процесу —
одразу, цього — після `UNKNOWN_ESCALATION_S` (і `SUBMISSION_UNKNOWN`, і завислий без задачі `SUBMITTING`, T5.12).
Повтор виходу після «не знайдено» пишеться лише для позиції, відкритої в БД (T5.12). Весь цей час позиція під біржовим SL. На підтвердження звірки time-stop
не впливає.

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
| `runtime_task_died` (CRITICAL, `task=stream` / `reconcile` / `time_stop` / `emergency` / `protection:<символ>`) | активні боти акаунта → `RECONCILING` | нічого негайно: входи акаунта заблоковано, задача перезапуститься. Зберегти лог і повідомити розробника — це дефект. Тип помилки: для `stream` / `reconcile` / `time_stop` — `error_type` цієї події (для `time_stop` ще й `time_stop_crashed` перед нею), для `emergency` — `emergency_stop_task_died`, для `protection:<символ>` — `protection_worker_died` перед нею |
| `runtime_task_restart_scheduled` (`deaths`, `delay_ms`) | `RECONCILING` | пауза перед перезапуском росте 1 с … 60 с; задача, що прожила 60 с, починає серію заново. Часті повтори — дефект, що повторюється: розробнику |
| `runtime_task_restarted`, далі `entries_released` | `RECONCILING`, потім `RUNNING` / `PAUSED` | блок знято, але входи відкриє лише звірка, підтверджена після зняття (`periodic_reconcile_resumed`) |
| `runtime_task_died` з `task=supervisor:<назва>` або `task=restart:<назва>` | `RECONCILING` до рестарту | упав сам нагляд чи перезапуск компонента (дефект): входи акаунта заблоковано до перезапуску процесу; задачу, яку не вдалося перезапустити (напр. Emergency Stop), ніхто не перезапустить. Захист інших задач працює. Перезапустити процес у зручний момент |
| `runtime_task_died` з `task=instruments:<режим>`, `instrument_rejections:<режим>` або `market_data` | не змінюється | задача процесу (дефект), сама не перезапускається; входи одразу не блокуються. Без `instruments:<режим>` входи цього режиму закриються, коли правилам пар виповниться 24 год; без `market_data` не докачуються свічки. Захист працює. Зберегти лог, перезапустити процес |
| `protection_start_failed` (CRITICAL) | `STARTING` | стартова перевірка символів PPM не пройшла: входи акаунта заблоковано до перезапуску процесу, символи перевірить стартова звірка |

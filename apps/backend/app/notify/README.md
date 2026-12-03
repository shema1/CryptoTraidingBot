# `app/notify` — сповіщення оператора

## Призначення

Що, коли й скільки разів надсилати в Telegram (ТЗ §12). Транспорт — `app/core/telegram.py`. Модуль не приймає
торгових рішень і не стоїть на шляху ордерів чи захисту: недоступний Telegram затримує лише самі сповіщення.
Окремий пакет, а не `app/core/`, — `docs/decisions/0048-notify-module.md`.

## Розділи ТЗ

ТЗ §12 (Telegram: рівні, повтори CRITICAL, «Підтвердити»), ТЗ §10.1 (команда Emergency Stop з Telegram),
ТЗ §10.3 п. 6 і §10.4 (звіт і нагадування Emergency Stop), ТЗ §14 (секрети не потрапляють у тексти).

> Заплановано: T5.6 (3/3) — кнопка «Підтвердити» і команда «Зупинити все». Доти CRITICAL, стан якого не знімає
> подія, повторюється кожні `critical_repeat_s` до рестарту торгового процесу.

## Звідки беруться сповіщення (торговий процес)

| Джерело | Модуль | Що |
| --- | --- | --- |
| structlog-записи процесу | `router.py` (`LogRouter` — `LogTap` з `app/core/logging.py`) + `catalog.py` | CRITICAL і WARNING за каталогом; події, що знімають стан |
| таблиця `positions` | `trades.py` (`TradeNotifier`, раз на `TRADES_POLL_MS`) | INFO «угоду відкрито / закрито», лише читання |

Збирає й зупиняє все `service.py` (`Notifications`): `app/__main__.py::_work` створює його перед торговим процесом і
зупиняє після нього. Без `TELEGRAM_*` нічого не підключається (`telegram_disabled`). Збій підключення —
`telegram_start_failed`, смерть задачі — `telegram_task_died`: торгівля працює далі, нагляду й перезапуску задач
сповіщень немає.

Зупинка: після торгового процесу, паралельно з API. Недоставлені CRITICAL досилаються не довше `FLUSH_TIMEOUT_MS` і
лише якщо остання доставка не впала; усе разом — у межах `STOP_BUDGET_MS` від початку зупинки процесу (менше за
`BODY_STOP_TIMEOUT_MS`). CRITICAL, записані після цього (напр. під час довгої зупинки API), лишаються лише в лозі.

Лише торговий процес: воркер, колектор і команди в Telegram не пишуть. Записи сторонніх бібліотек (stdlib
`logging`) не маршрутизуються.

### Каталог (`catalog.py`)

- Запис рівня CRITICAL — сповіщення **завжди**, зокрема подія, якої немає в каталозі (ключ — назва й
  `account_id` / `bot_id` / `order_id` / `position_id` / `symbol` / `task`).
- WARNING — лише події каталогу з `warning=True`: статус `RESTRICTED`, годинник (`clock_drift_exceeded`,
  `clock_jump_detected`, `clock_recheck_requested`), `instrument_not_trading`, прогалини (`data_gap`,
  `bot_data_gap`), розриви потоків (`private_stream_lost`, `kline_stream_lost`). Drift моделі — T5.8.
- `key` — назва події й ідентифікатори стану, без часу й лічильників. `SUBMISSION_UNKNOWN` — за `order_id`,
  `emergency_stop_requested` — за запуском, стартова звірка — за акаунтом.
- `RESOLVERS` — які події знімають стан (напр. `submission_unknown_resolved`, `emergency_stop_completed` /
  `emergency_stop_released`, `risk_status_changed` → `NORMAL`, `startup_reconcile_done`, `position_protected` /
  `protection_recovered` / `position_closed`, `private_stream_connected`). `protection_degraded` знімають лише
  `protection_recovered` і `position_closed`: підтверджений SL ще не означає, що символ вийшов із деградації.
  CRITICAL без такої пари — зокрема кожен поза каталогом — повторюється, доки його не підтвердять.
- `once` (доставити один раз): `emergency_stop_completed` — звіт (`report` = `emergency_runs.report`), ключ — за
  запуском; `emergency_stop_reminder` — частоту задає сам протокол (`emergency_alert_interval_s`, ТЗ §10.4), тож
  кожен його запис — одне повідомлення. Повтори за `critical_repeat_s` (ТЗ §12) несе `emergency_stop_started`.
- Нова подія, що має дійти до людини не з CRITICAL, або нова пара «стан → знято» — додається в каталог; тест
  перевіряє, що кожна назва каталогу є в коді.

### Угоди (`trades.py`)

Читаються позиції акаунтів із `allowed_host_id = HOST_ID`. Позиція, відкрита до старту процесу, як нова не
оголошується (її закриття — оголошується); те, що сталося, поки процес не працював, не відновлюється. Відкрита й
закрита між двома опитуваннями дає обидва повідомлення.

## Центр (`center.py`)

| Що | Опис |
| --- | --- |
| `Severity` | `INFO`, `WARNING`, `CRITICAL` |
| `Alert(severity, key, text)` | подія; `key` — її тотожність для дедуплікації і `resolve` |
| `AlertCenter(sender, repeat_s=, scrub=, max_pending=, send_interval_ms=, jitter=)` | стан сповіщень у пам'яті процесу; `sender` — напр. `TelegramClient`; `repeat_s` — `Settings.critical_repeat_s`; `scrub` — маскування секретів перед відправкою |
| `publish(alert)` | синхронно й миттєво записати подію; для CRITICAL повертає `alert_id`. Викликати з потоку циклу подій |
| `resolve(key)` | стан минув: повтори припиняються (недоставлене ще буде доставлене один раз) |
| `acknowledge(alert_id)` | «Підтвердити»: лише зупиняє повтори; `False` — такого сповіщення немає |
| `active_critical()` | CRITICAL, що ще не минули (`ActiveAlert`) |
| `failing` | остання спроба доставки не вдалася |
| `run()` / `step()` | задача відправки / один крок (не більше одного повідомлення), повертає паузу до наступної роботи, мс |
| `dropped` | скільки INFO / WARNING відкинуто |

## Правила доставки

Числа — константи `center.py`.

- **CRITICAL.** Один `key` — одне сповіщення; повторні події лише оновлюють текст і лічильник. Повтор кожні
  `repeat_s`, доки не `resolve` і не `acknowledge`. Подія без `resolve` повторюється, доки її не підтвердять.
  Недоставлене не відкидається.
- **Після «Підтвердити»** той самий `key` мовчить, доки подія повторюється; якщо вона не з'являлась
  `QUIET_INTERVALS` × `repeat_s`, наступна поява — нове сповіщення.
- **INFO / WARNING.** Одне повідомлення; той самий `key` протягом `repeat_s` приглушується. Черга —
  `MAX_PENDING_NOTICES`, переповнення відкидає найстаріше; старше `NONCRITICAL_TTL_MS` відкидається. Кількість
  відкинутих — рядком у наступному повідомленні.
- **Порядок.** CRITICAL раніше за INFO / WARNING, ще жодного разу не доставлений — раніше за повтори; між
  повідомленнями щонайменше `SEND_INTERVAL_MS`.

## Маршрутизація не заважає торгівлі

- Перехоплення стоїть у ланцюжку structlog перед фільтром `LOG_LEVEL` і маскує запис до передачі; рівень логу на
  сповіщення не впливає.
- Виклик логера лише ставить колбек у цикл подій (`call_soon_threadsafe`): мережі не чекає, з будь-якого потоку.
- Збій перехоплення — `log_tap_failed` у stderr, збій каталогу чи центру — `telegram_route_failed`; запис логу й
  викликач не страждають.

## Збої доставки

| Збій | Реакція |
| --- | --- |
| мережа, тайм-аут, 5xx, непередбачений виняток | пауза всієї черги з backoff `BACKOFF_BASE_MS` … `BACKOFF_MAX_MS` + jitter |
| 429 | пауза всієї черги на `retry_after` |
| інший 4xx, CRITICAL | повтор цього сповіщення через `REJECTED_RETRY_MS`; решта не чекає |
| інший 4xx, INFO / WARNING | відкидається |
| збій маскування | замість тексту — заглушка; немаскований текст не надсилається |

Тайм-аут після того, як Telegram прийняв повідомлення, дає дубль: доставка «щонайменше один раз».

У лог пишуться `telegram_send_failed` (раз на серію збоїв), `telegram_send_recovered`, `telegram_alert_dropped`,
`telegram_scrub_failed`, `telegram_loop_failed`, `telegram_route_failed`, `telegram_trades_poll_failed`,
`telegram_task_died`, `telegram_start_failed`, `telegram_close_failed` — рівнем нижче CRITICAL; події `telegram_*`
ніколи не маршрутизуються, щоб збій Telegram не став сповіщенням у Telegram.

## Інваріанти

- `publish` не чекає мережі: торговий цикл не залежить від Telegram.
- «Підтвердити» зупиняє лише повтори — жодної дії над торгівлею чи захистом.
- Стан не зберігається в БД: після рестарту стан, що триває, сповіщається знову (рішення власника, T5.6).

## Тести

`tests/notify/` (`test_alert_center.py`, `test_catalog.py`, `test_router.py`, `test_service.py`, `test_trades.py`;
критерій T5.6 «збій Telegram не впливає на цикл бота» — `test_trading_isolation.py`), `tests/test_telegram_client.py`,
`tests/test_main.py`.

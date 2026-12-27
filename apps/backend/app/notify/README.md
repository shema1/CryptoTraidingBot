# `app/notify` — сповіщення оператора

## Призначення

Що, коли й скільки разів надсилати в Telegram (ТЗ §12) і дві вхідні дії: «Підтвердити» та «Зупинити все».
Транспорт — `app/core/telegram.py`. Модуль не приймає торгових рішень і не стоїть на шляху ордерів чи захисту:
недоступний Telegram затримує лише самі сповіщення й команди. Єдина дія над торгівлею — крок 1 Emergency Stop за
підтвердженою командою людини.
Окремий пакет, а не `app/core/`, — `docs/decisions/0048-notify-module.md`.

## Розділи ТЗ

ТЗ §12 (Telegram: рівні, повтори CRITICAL, «Підтвердити»), ТЗ §10.1 (команда Emergency Stop з Telegram),
ТЗ §10.3 п. 6 і §10.4 (звіт і нагадування Emergency Stop), ТЗ §14 (секрети не потрапляють у тексти).

## Звідки беруться сповіщення (торговий процес)

| Джерело | Модуль | Що |
| --- | --- | --- |
| structlog-записи процесу | `router.py` (`LogRouter` — `LogTap` з `app/core/logging.py`) + `catalog.py` | CRITICAL і WARNING за каталогом; події, що знімають стан |
| таблиця `positions` | `trades.py` (`TradeNotifier`, раз на `TRADES_POLL_MS`) | INFO «угоду відкрито / закрито», лише читання |
| таблиці `drift_checks` і `jobs` (`drift_check` `FAILED`) | `drift.py` (`DriftNotifier`, раз на `DRIFT_POLL_MS`) | drift моделі (T5.8 2/3): рахує воркер, який у Telegram не пише; лише читання |

Вхідні дії — `commands.py` (розділ «Вхідні дії» нижче).

## Вигляд повідомлення (`display.py`, T5.15)

- **Перший рядок** — рівень і комп'ютер: `🔴 CRITICAL — 💻 u1 · Mykola1` (`HOST_ID` і ім'я ОС без домену; лише
  `[A-Za-z0-9._-]`, до 40 символів; ім'я недоступне — лише `HOST_ID`). Так само в повторах, INFO і WARNING. Рядок
  додає `AlertCenter` (`origin=`, `origin_label(host_id)` у `service.py`), тож джерела текстів його не повторюють.
- **Час** — локальний час комп'ютера (часовий пояс ОС процесу) зі зсувом: `2026-12-12 00:11:03 EET (UTC+02:00)`
  (`local_time`). Зсув — на дату події, з літнім часом. Пояс ОС неправильний — це видно за зсувом; виправляється в ОС.
  Усередині бота час не змінюється: `int` мс UTC (інваріант 2), локальний — лише в тексті для людини.
- **Запис логу** (`catalog.py`): `Час:` — момент запису (`ts_ms`); поле `*_ms` зі значенням-моментом
  (≥ 10^12 мс, `is_epoch_ms_field`) — локальним часом, тривалості (`down_ms`, …) — числом; `hint` — останнім рядком
  `Підказка: …`.
- **Угода** (`trades.py`): `Час:` — час відкриття (`opened_at_ms`) або закриття (`closed_at_ms`).
- **Drift** (`drift.py`): `Доба (UTC): 2026-12-11` — доба перевірки за визначенням UTC (`day_ms`), тож без
  переведення в локальний час.
- Відповіді на команди (`commands.py`) рядка комп'ютера не мають: повідомлення про старт називає `HOST_ID`, а
  один бот обслуговує один комп'ютер.

Збирає й зупиняє все `service.py` (`Notifications`): `app/__main__.py::_work` створює його перед торговим процесом і
зупиняє після нього. Без `TELEGRAM_*` нічого не підключається (`telegram_disabled`). Збій підключення —
`telegram_start_failed`, смерть задачі — `telegram_task_died`: торгівля працює далі, нагляду й перезапуску задач
сповіщень немає. `Notifications.center` віддає центр в API (`serve_api(alerts=)`, T6.1): `GET /system/alerts` і «Підтвердити» з UI; без `TELEGRAM_*` центру немає, і ці ендпоінти відповідають 503. Той самий знімок `active_critical()` читає канал `alerts` (`UiFeed`, T6.3): таблиці `alerts` немає, після рестарту список порожній, доки стан не сповістять знову.

Зупинка: після торгового процесу, паралельно з API. Спершу припиняється прийом команд і чекається вже підтверджене
«Зупинити все» (щонайменше `CLOSE_TIMEOUT_MS`; не встигло — CRITICAL `emergency_stop_command_interrupted` у лог,
скасуванню дається `CANCEL_WAIT_S`).
Далі недоставлені CRITICAL досилаються не довше `FLUSH_TIMEOUT_MS` і
лише якщо остання доставка не впала; усе разом — у межах `STOP_BUDGET_MS` від початку зупинки процесу (менше за
`BODY_STOP_TIMEOUT_MS`). CRITICAL, записані після цього (напр. під час довгої зупинки API), лишаються лише в лозі.

Лише торговий процес: воркер, колектор і CLI-команди в Telegram не пишуть. Записи сторонніх бібліотек (stdlib
`logging`) не маршрутизуються.

### Каталог (`catalog.py`)

- Запис рівня CRITICAL — сповіщення **завжди**, зокрема подія, якої немає в каталозі (ключ — назва й
  `account_id` / `bot_id` / `order_id` / `position_id` / `symbol` / `task`).
- WARNING — лише події каталогу з `warning=True`: статус `RESTRICTED`, годинник (`clock_drift_exceeded`,
  `clock_jump_detected`, `clock_recheck_requested`), `instrument_not_trading`, прогалини (`data_gap`,
  `bot_data_gap`), `bot_position_closed_in_future` (T5.20: час закриття позиції — у майбутньому, бот не входить, доки
  свічка його не мине; ключ `position_id`), розриви потоків (`private_stream_lost`, `kline_stream_lost`), `no_own_accounts` (T5.16: акаунти
  в БД є, але жоден не цього `HOST_ID`; ключ `host_id`; T5.17: торговий процес пише його warning лише на релізному
  комп'ютері з `HEARTBEAT_URL` або з чужим Live-акаунтом чи невідомим режимом, на машині розробки — info,
  сповіщенням не стає), `live_account_without_heartbeat` (T5.17: свій Live-акаунт на комп'ютері без
  `HEARTBEAT_URL`, на кожному старті; ключ `account_id`), `backup_stale` (T5.21: повної резервної копії немає понад
  26 год; ключ `reason`, повтор раз на 6 год задає `app/jobs/backup_watch.py`). `heartbeat_withheld` свідомо без правила: коротка тиша й `no_accounts` — лише лог, тиша понад 5 хв — CRITICAL `heartbeat_not_sent`. Коридор моделі (T5.8 1/3): CRITICAL
  `model_underperforms` (ключ `bot_id`), `corridor_trade_unmeasurable` (ключ `position_id`) і
  `corridor_evaluation_failed` (ключ `bot_id`, знімає `corridor_evaluation_restored`); спробу моделі позначено
  недійсною (T2.32, рішення 0077): CRITICAL `model_trial_invalidated` (ключ `trial_id`, поля `models` і `bots`), стан
  нічим не знімається — повтори до «Підтвердити»; drift — не через каталог, а `drift.py` (розділ «Drift моделі» нижче).
- `key` — назва події й ідентифікатори стану, без часу й лічильників. `SUBMISSION_UNKNOWN` — за `order_id`,
  `emergency_stop_requested` — за запуском, стартова звірка — за акаунтом.
- `RESOLVERS` — які події знімають стан (напр. `heartbeat_restored` (dead-man's switch, `app/core/heartbeat.py`), `submission_unknown_resolved`, `emergency_stop_completed` /
  `emergency_stop_released`, `risk_status_changed` → `NORMAL`, `startup_reconcile_done`, `position_protected` /
  `protection_recovered` / `position_closed`, `private_stream_connected`). `protection_degraded` знімають лише
  `protection_recovered` і `position_closed`: підтверджений SL ще не означає, що символ вийшов із деградації.
  `position_closed_externally` (звірка) знімає тривоги захисту позиції, але не `protection_degraded`.
  CRITICAL без такої пари — зокрема кожен поза каталогом — повторюється, доки його не підтвердять.
- `once` (доставити один раз): `emergency_stop_completed` — звіт (`report` = `emergency_runs.report`), ключ — за
  запуском; `emergency_stop_reminder` — частоту задає сам протокол (`emergency_alert_interval_s`, ТЗ §10.4), тож
  кожен його запис — одне повідомлення. Повтори за `critical_repeat_s` (ТЗ §12) несе `emergency_stop_started`.
- Нова подія, що має дійти до людини не з CRITICAL, або нова пара «стан → знято» — додається в каталог; тест
  перевіряє, що кожна назва каталогу є в коді.

### Угоди (`trades.py`)

Читаються позиції акаунтів із `allowed_host_id = HOST_ID`. Позиція, відкрита до старту процесу, як нова не
оголошується (її закриття — оголошується); те, що сталося, поки процес не працював, не відновлюється. Відкрита й
закрита між двома опитуваннями дає обидва повідомлення. Угода механічного артефакту (рішення 0065) має рядок
«Механічний бот: перевірка механіки, не модель»; для ручного тестового входу, де моделі в позиції немає, дивимось
модель бота.

### Drift моделі (`drift.py`)

Перевірку drift рахує й записує воркер (`app/jobs/drift.py`); торговий процес раз на `DRIFT_POLL_MS` (60 с) читає
нові рядки `drift_checks` і невдалі задачі `drift_check` і публікує сповіщення в центр напряму:

| Рядок | `key` | Рівень |
| --- | --- | --- |
| `paused` (третє порушення поспіль і далі) | `model_drift_paused\|<model_version>` | CRITICAL, повтори до «Підтвердити» |
| `paused` (третій `UNMEASURABLE` поспіль і далі або `UNMEASURABLE` одразу після серії порушень, T5.8 4/4) | `model_drift_unmeasurable_paused\|<model_version>` | CRITICAL, повтори до «Підтвердити» |
| порушення без паузи | `model_drift_warning\|<model_version>\|<day_ms>` | WARNING |
| `UNMEASURABLE` | `model_drift_unmeasurable\|<model_version>\|<day_ms>` | WARNING |
| задача `drift_check` `FAILED` | `drift_check_failed\|<job_id>` | WARNING |
| до 06:00 UTC (`DRIFT_MISSING_AFTER_MS`) у моделі бота немає рядка доби, задача доби не `FAILED` | `drift_check_missing\|<day_ms>` | WARNING, раз на добу |

Перевірка без порушення — без сповіщення. Після старту процесу оголошуються й рядки за останню добу
(`DRIFT_NOTIFY_LOOKBACK_MS`): запис, зроблений, поки торговий процес не працював, не губиться, а повтор після
рестарту — ціна цього. Пауза `DRIFT` від сповіщення не залежить: вона вже в БД.

## Вхідні дії (`commands.py`, `stop_all.py`)

Long polling `getUpdates` (`POLL_TIMEOUT_S`), лише оновлення `message` і `callback_query`.

**Права.** Приймається лише чат `TELEGRAM_CHAT_ID`; інші не отримують навіть відповіді (у лозі раз на процес
`telegram_command_foreign_chat`). У груповому чаті права має **кожен учасник**, тому для керування — приватний чат.

| Дія | Як | Що робить |
| --- | --- | --- |
| «Підтвердити» | inline-кнопка під кожним CRITICAL, який повторюється (`callback_data` = `ack:<alert_id>`) | лише `AlertCenter.acknowledge`: повтори припиняються. Захист, ордери й статуси — без змін. Сповіщення, якого вже немає, — відповідь «неактуальне» |
| «Зупинити все», крок 1 | текст `/stop_all` (приймається й будь-який суфікс `@…`: так команду пише Telegram у групах) або «Зупинити все» | нічого не запускає: надсилає запит із кнопками «Так, зупинити все» / «Скасувати» |
| крок 2 | кнопка підтвердження | `stop_all_own_accounts` → `request_emergency_stop_all(trigger="TELEGRAM")` для акаунтів з `allowed_host_id = HOST_ID`; відповідь називає акаунти: запущено / записано, але позиції не закриваються / не запущено |
| `/start`, `/help` | текст | підказка |

- Nonce одноразовий, лежить у пам'яті й діє `CONFIRM_TTL_MS` (60 с) від доставки запиту; чинний лише останній запит.
  Прострочена, стара чи чужа кнопка — окреме повідомлення «Emergency Stop НЕ запущено».
- Запуск записується й для акаунта, який процес не зібрав (напр. без ключа): входи заблоковано, задача підхопить
  запуск, коли акаунт зберуть; доти — CRITICAL `emergency_stop_requested`, а відповідь прямо каже, що позиції цього
  акаунта ніхто не закриває (`StopAllResult.unattended`). Задачу зібраного акаунта шукають у мить `wake`
  (`LateWaker`).
- Запуск іде окремою задачею: скасування опитування його не обриває. Збій читання акаунтів — CRITICAL
  `emergency_stop_command_failed` і відповідь «НЕ запущено»; збій окремого акаунта — `emergency_stop_all_account_failed`.
- Оновлення, накопичені до старту, пропускаються (`offset=-1`); доки це не вдалося, нічого не обробляється. Якщо серед
  них було щось із вашого чату — повідомлення «пропущено, повторіть». Тому команда, надіслана під час недоступності
  Telegram **на старті**, не виконується.
- Кожне оновлення обробляється не більше одного разу (`offset` зсувається до обробки).
- Відповіді на команди — до `REPLY_ATTEMPTS` спроб, пауза не довша за `REPLY_RETRY_MAX_S`; кнопки старих запитів у чаті
  лишаються, але не діють.
- **Один бот — один комп'ютер.** Два торгові процеси з тим самим токеном перехоплюють оновлення один одного (`409` у
  `telegram_updates_failed`), і «Зупинити все» зупинить лише акаунти того, хто отримав натискання. На кожному
  комп'ютері — свій бот.
- Telegram — не єдиний шлях зупинки: якщо він недоступний чи процес завис, діють біржовий SL, Risk Engine і ручні дії
  на біржі.

## Центр (`center.py`)

| Що | Опис |
| --- | --- |
| `Severity` | `INFO`, `WARNING`, `CRITICAL` |
| `Alert(severity, key, text)` | подія; `key` — її тотожність для дедуплікації і `resolve` |
| `AlertCenter(sender, repeat_s=, scrub=, origin=, max_pending=, send_interval_ms=, jitter=)` | стан сповіщень у пам'яті процесу; `sender` — напр. `TelegramClient`; `repeat_s` — `Settings.critical_repeat_s`; `scrub` — маскування секретів перед відправкою; `origin` — комп'ютер у першому рядку кожного повідомлення (порожньо — лише рівень) |
| `publish(alert)` | синхронно й миттєво записати подію; для CRITICAL повертає `alert_id`. Викликати з потоку циклу подій |
| `resolve(key)` | стан минув: повтори припиняються (недоставлене ще буде доставлене один раз) |
| `acknowledge(alert_id)` | «Підтвердити»: лише зупиняє повтори; `False` — такого сповіщення немає |
| `active_critical()` | CRITICAL, що ще не минули (`ActiveAlert`); підтверджене без нових подій зникає за тим самим строком, що й у `_forget_stale` (`QUIET_INTERVALS` повторів, T6.17), — `ack` і повтори це не змінює; `text` — після маскування (`scrub`, збій → «текст приховано»), бо його віддає й API (`GET /system/alerts`, T6.1) |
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
`telegram_drift_poll_failed`,
`telegram_task_died`, `telegram_start_failed`, `telegram_close_failed`, `telegram_updates_failed`,
`telegram_updates_recovered`, `telegram_command_failed`, `telegram_command_foreign_chat`, `telegram_reply_failed`,
`telegram_backlog_skipped`, `telegram_stop_all_confirmed` — рівнем нижче CRITICAL; події `telegram_*`
ніколи не маршрутизуються, щоб збій Telegram не став сповіщенням у Telegram.

## Інваріанти

- `publish` не чекає мережі: торговий цикл не залежить від Telegram.
- «Підтвердити» зупиняє лише повтори — жодної дії над торгівлею чи захистом.
- Emergency Stop з Telegram — лише з `TELEGRAM_CHAT_ID` і лише після підтвердження одноразовою кнопкою; інших команд
  керування немає (вихід з `EMERGENCY_STOP`, старт ботів, зміна лімітів — не з Telegram).
- CRITICAL, стан якого не знімає подія, повторюється кожні `critical_repeat_s` до «Підтвердити» або рестарту.
- Стан не зберігається в БД: після рестарту стан, що триває, сповіщається знову (рішення власника, T5.6).

## Тести

`tests/notify/` (`test_alert_center.py`, `test_catalog.py`, `test_display.py`, `test_commands.py`, `test_router.py`, `test_service.py`,
`test_stop_all.py`, `test_trades.py`, `test_drift_notifier.py`;
критерій T5.6 «збій Telegram не впливає на цикл бота» — `test_trading_isolation.py`), `tests/test_telegram_client.py`,
`tests/test_main.py`. Часовий пояс у `tests/notify/` — Київ (autouse-фікстура `local_tz` у `conftest.py`): тексти
з локальним часом однакові на будь-якому комп'ютері.

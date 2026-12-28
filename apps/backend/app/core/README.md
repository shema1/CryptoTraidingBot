# `app/core` — конфіг, логування, годинник, сповіщення

## Призначення

Спільна інфраструктура всіх трьох процесів (торговий, воркер, колектор): конфігурація з `.env`,
структуроване логування з маскуванням секретів, єдиний годинник `clock`, основа БД (`db.py`), single-instance lock
торгового процесу (`instance_lock.py`), Telegram-сповіщення, dead-man's switch.

## Розділи ТЗ

- ТЗ §4.3 — час (UTC, мілісекунди)
- ТЗ §6.4 — конкурентність: advisory lock торгового процесу
- ТЗ §12 — моніторинг, сповіщення, логи
- ТЗ §14 — безпека, ключі в `.env`
- ТЗ §15 — модель даних (спільна основа моделей і міграцій)

## Публічний інтерфейс

| Що | Де | Опис |
| --- | --- | --- |
| `Settings` | `config.py` | налаштування процесу з `.env` у корені репозиторію; ім'я змінної = назва поля у верхньому регістрі; порожнє значення = default; незмінний (`frozen`) |
| `Settings.secret_values()` | `config.py` | відкриті значення всіх заданих `SecretStr`/`SecretBytes`, включно з вкладеними моделями й колекціями — лише для реєстрації в маскері логів |
| `REPO_ROOT`, `ENV_FILE` | `config.py` | корінь репозиторію і шлях до `.env` |
| `Settings.database_url(*, test=False)` | `config.py` | `sqlalchemy.engine.URL` (`postgresql+asyncpg`) основної або тестової (`<POSTGRES_DB>_test`) БД **від ролі застосунку** `ctb_app` (`APP_DB_ROLE`); у `repr`/`str` пароль `***`; без `POSTGRES_APP_PASSWORD` — `ValueError`, запасного варіанта «від власника» немає (T0.14, рішення 0069) |
| `Settings.owner_database_url(*, test=False)` | `config.py` | те саме від власника БД (`POSTGRES_USER`/`POSTGRES_PASSWORD`); лише `migrations/env.py` і `jobs/backup.py` — це перевіряє `tests/test_config.py` |
| `Settings.missing_db_passwords()` | `config.py` | назви незаданих паролів БД (`POSTGRES_PASSWORD`, `POSTGRES_READONLY_PASSWORD`, `POSTGRES_APP_PASSWORD`) для перевірки готовності (`app.jobs.preflight`); значень не віддає |
| `ensure_app_role(engine)`, `role_problems(conn, role)`, `ROLE_PROBLEMS_SQL` | `db_role.py` | права ролі сесії за каталогом БД. Торговий процес, воркер і колектор викликають `ensure_app_role` після lock і до роботи: superuser, власник, член будь-якої ролі, `DELETE`/`TRUNCATE`/`TRIGGER` на таблицях, зміна журналів чи `alembic_version`, `TEMP`/`CREATE` на БД, `CREATE` на схему, право на `session_replication_role`, вимкнений тригер `ctb_*`, його функція без закріпленого `search_path` чи брак потрібних прав → `DbRoleUnsafe` (код 15); запит не виконався → `DbRoleCheckUnavailable` (код 11). Уже запущений процес не зупиняє. `DATABASE_LEVEL_PROBLEMS` — рядки, які `backup verify` пропускає: прав рівня БД немає в дампі |
| `DB_ERRORS` | `db.py` | що CLI вважає «БД недоступна» (код 11), зокрема відмову у вході (`InvalidPasswordError` у лозі) |
| `Settings.postgres_test_db`, `TEST_DB_SUFFIX`, `LOOPBACK_HOSTS` | `config.py` | ім'я тестової БД; суфікс `_test`; дозволені значення `POSTGRES_HOST` |
| `API_BIND_HOST`, `API_TOKEN_MIN_LEN`, `API_TOKEN_MIN_DISTINCT` | `config.py` | адреса локального API — лише `127.0.0.1` (не налаштовується); мінімальна довжина `API_TOKEN` (32) і кількість різних символів у ньому (10) |
| `H1_MS`, `DEFAULT_TRADING_SYMBOL`, `DEFAULT_RESEARCH_SYMBOLS` | `config.py` | година в мс; торговий символ і список 8 символів навчання (ТЗ §5А.6) |
| `DEFAULT_BACKFILL_START_MS`, `DEFAULT_BACKFILL_INTERVAL_S`, `BACKFILL_INTERVAL_MIN_S`, `BACKFILL_INTERVAL_MAX_S`, `RESEARCH_SYMBOLS_MIN`, `RESEARCH_SYMBOLS_MAX` | `config.py` | початок історії, інтервал докачування (60…86400 с) і межі довжини `research_symbols` (5…8) |
| `DAY_MS`, `DEFAULT_ORDER_FLOW_START_MS`, `DEFAULT_ORDER_FLOW_PARALLEL_DAYS`, `ORDER_FLOW_PARALLEL_DAYS_MAX` | `config.py` | доба в мс, перша доба архіву угод і паралельність його завантаження (1…8), T2.26 |
| `DEFAULT_RECV_WINDOW_MS`, `RECV_WINDOW_MIN_MS`, `RECV_WINDOW_MAX_MS` | `config.py` | recvWindow приватних запитів Bybit: 5000 мс (default біржі), межі 2000 (= 2 × `CLOCK_DRIFT_LIMIT_MS`) … 10000 |
| `Base`, `NAMING_CONVENTION` | `db.py` | декларативна основа всіх моделей; детерміновані назви обмежень (`pk_`, `uq_`, `ck_`, `fk_`, `ix_`) |
| `TimeMs`, `CreatedMs`, `Money` | `db.py` | анотації колонок: `BIGINT` мс; `BIGINT` мс з default `now_ms()` при вставці; `NUMERIC` (`Decimal`) |
| `enum_check(column, values)`, `sql_list(values)`, `MODES` | `db.py` | `CHECK (column IN (...))` для статусів; режими `demo`/`testnet`/`live` |
| `SYMBOL_RE`, `symbol_check(column)` | `db.py` | канонічний символ CCXT (`BTC/USDT:USDT`) і його `CHECK` — в усіх таблицях із символом |
| `MODEL_MODULES`, `load_models()` | `db.py` | перелік модулів `app/*/models.py`; імпорт усіх і спільний `MetaData` (Alembic, тести) |
| `create_engine(url, **kw)`, `session_factory(engine)` | `db.py` | async engine (asyncpg, `pool_pre_ping`) і фабрика `AsyncSession` (`expire_on_commit=False`) |
| `CodeVersion`, `read_code_version`, `detect_code_version`, `UNKNOWN_VERSION` | `code_version.py` | версія коду процесу (T6.18, Е2): `git rev-parse HEAD` і `git status --porcelain` у теці `apps/backend` (зміни й нові не ігноровані файли там = `dirty`), таймаут 5 с, `GIT_OPTIONAL_LOCKS=0`. Будь-який збій git — обидва поля `None` («невідомо»), процес працює далі. `detect_code_version` — те саме в потоці; процеси викликають один раз на старті |
| `now_ms()`, `monotonic_ms()` | `clock.py` | системний час (UTC epoch, `int` мс) і монотонний годинник (`int` мс, лише для інтервалів) |
| `CLOCK_DRIFT_LIMIT_MS` | `clock.py` | 1000 мс — допуск розбіжності з часом біржі (ТЗ §4.3); одне джерело для контролю часу (`app/data/time_sync.py`), запасу детектора прогалин, допуску `signals` і нижньої межі `RECV_WINDOW_MS` |
| `Clock`, `SystemClock`, `FakeClock` | `clock.py` | протокол годинника, реальний і фейковий; `FakeClock.advance(ms)` рухає обидва, `jump_wall(delta_ms)` / `set_now(ms)` — лише системний (імітація стрибка) |
| `get_clock()`, `use_clock(clock)` | `clock.py` | поточний годинник і context manager підміни (відновлює попередній і при винятку) |
| `configure_logging(settings, *, process, extra_secrets=(), tap=None)` | `logging.py` | налаштувати логування процесу (`backend` / `worker` / `collector` / `enqueue` / `research` / `keys`); ідемпотентно |
| `LogTap` | `logging.py` | протокол перехоплення structlog-записів (`wants`, `emit`): стоїть перед фільтром `LOG_LEVEL`, отримує замасковані поля без `exc_info`; збій — `log_tap_failed` у stderr, запис логу не страждає. Використовує торговий процес для сповіщень (`app/notify/router.py`, T5.6) |
| `TelegramClient(token=, chat_id=, transport=None, timeout_s=10)` | `telegram.py` | Telegram Bot API (ТЗ §12, T5.6): `send_message(text, buttons=())` → `message_id` (без `parse_mode`, обрізання до 4096 одиниць UTF-16, без редиректів; `buttons` — рядки inline-кнопок), `get_updates(offset=, timeout_s=)` (long polling, лише `message` / `callback_query`, тайм-аут запиту `timeout_s` + власний), `answer_callback_query(id, text)`, `aclose()`. Без повторів — їх веде `app/notify/` |
| `Button(text, callback_data)` | `telegram.py` | inline-кнопка |
| `TelegramError`, `TelegramUnavailable`, `TelegramRetryAfter`, `TelegramRejected` | `telegram.py` | недоставлено: мережа / тайм-аут / 5xx; 429 (`retry_after_s`); інший 4xx (`status`, `description`). Жоден не несе URL чи токен |
| `TelegramTransport`, `AiohttpTelegramTransport`, `HttpReply`, `truncate_text` | `telegram.py` | HTTP-межа клієнта (тести підставляють свою) і обрізання тексту |
| `HeartbeatClient(url=, transport=None, timeout_s=10)`, `HeartbeatError`, `HeartbeatTransport`, `AiohttpHeartbeatTransport`, `HEARTBEAT_TIMEOUT_S` | `healthchecks.py` | ping зовнішнього сервісу (ТЗ §12, T5.7): `ping()` повертається лише після 2xx, без редиректів і повторів; помилка несе тільки тип винятку чи код відповіді — URL є секретом |
| `Heartbeat(client, probe, sleep=)`, `Pinger`, `last_delivered_at_ms`, `HEARTBEAT_INTERVAL_MS`, `HEARTBEAT_ESCALATION_MS`, `HEARTBEAT_CLOSE_TIMEOUT_S`, `QUIET_PROBLEMS` | `heartbeat.py` | dead-man's switch (T5.7): раз на 60 с ping, лише якщо `probe()` не повернув причин (виняток проби — теж причина, fail-closed). `last_delivered_at_ms` — час останнього прийнятого ping (мс UTC); пропуск і невдала доставка його не зсувають (`GET /system/heartbeat`). Пропуск — `heartbeat_withheld` (`problems`), невдала доставка — `heartbeat_send_failed` (`error`), warning — коли причина змінилась; тиша понад 5 хв від останнього доставленого ping — CRITICAL `heartbeat_not_sent` / `heartbeat_unreachable` (за чинною причиною) раз на тишу, відновлення — `heartbeat_restored`. Виняток — `QUIET_PROBLEMS` (`no_accounts`: у БД цього комп'ютера немає жодного акаунта): коли це єдина причина, лише warning без CRITICAL (нема чого торгувати й захищати). Акаунти є, але жоден не цього `HOST_ID` (`no_own_accounts`), чи свій акаунт не зібраний — звичайні причини, що ескалюють (T5.16). Тиша без акаунтів рахується, тож наступна причина ескалює одразу; знімок акаунтів торговий процес робить при збиранні, тому в живому процесі це насамперед `liveness_check_failed:*` (виняток проби). Прощального запиту й `/fail` немає: тривогу піднімає сервіс. `probe` у торговому процесі — `TradingRuntime.liveness_problems` (`app/trading/liveness.py`); без `HEARTBEAT_URL` задача не запускається (`heartbeat_disabled`), її смерть (`heartbeat_task_died`) торгівлю не зупиняє |
| `interactive_terminal()`, `read_stdin_line()` | `tty.py` | ручні підтвердження людиною: stdin і stderr — TTY; рядок зі stdin у потоці-демоні (Ctrl-C і тайм-аут не блокують вихід). Спільні для перехоплення lock (`app/__main__.py`) і `python -m app.keys confirm` (T3.6) |
| `shutdown_logging()` | `logging.py` | зняти й закрити хендлери (завершення процесу, тести) |
| `get_logger(name=APP, **initial)` | `logging.py` | structlog-логер; канали `APP`, `TRADING`, `ORDERS` або `app.<модуль>` |
| `bind_context(**values)`, `clear_context()` | `logging.py` | контекст запису (`bot_id`, `symbol`, `client_order_id`, `signal_id`) через contextvars |
| `SecretMasker`, `MASK`, `SECRET_MASK`, `MIN_SECRET_LEN`, `MAX_STR_LEN` | `logging.py` | процесор маскування і його константи; `SecretMasker.mask(value)` — маскована JSON-придатна копія значення поза логами (`request`/`result` в `audit_log`, T0.7) |
| `InstanceLock(url, *, lock_id=BACKEND_LOCK_ID, application_name_prefix=APPLICATION_NAME_PREFIX)` | `instance_lock.py` | advisory lock процесу (торговий; воркер — `WORKER_LOCK_ID` і `WORKER_APPLICATION_NAME_PREFIX`; колектор — `COLLECTOR_LOCK_ID` і `COLLECTOR_APPLICATION_NAME_PREFIX`) на окремій сесії (одноразовий): `acquire(wait_ms=, takeover=)`, `watch()`, `release()`, `held`, `session_pid`, `lost_reason`, `ensure_held()` |
| `run_exclusive(lock, body, *, on_stuck)` | `instance_lock.py` | виконати `body` під watchdog-ом lock; втрата lock чи зовнішнє скасування → `body` скасовано й дочекано (≤ `BODY_STOP_TIMEOUT_MS`, інакше `on_stuck`), потім `InstanceLockLost` / `CancelledError` |
| `InstanceLockHeld`, `InstanceLockUnavailable`, `InstanceLockLost`, `TakeoverRefused` | `instance_lock.py` | lock тримає інша сесія (з `holders`); БД недоступна (`last_error`); lock втрачено (`reason`); перехоплення не виконано (`not_confirmed` / `holder_changed` / `audit_failed`) |
| `LockHolder` | `instance_lock.py` | власник lock з `pg_locks` + `pg_stat_activity`: pid сесії, pid процесу ОС з `application_name`, адреса, користувач, стан, час у мс |
| `connect_lock_session(url, *, server_settings)`, `lock_server_settings(pid=None, *, prefix=)`, `application_name(pid, *, prefix=)` | `instance_lock.py` | окреме raw-з'єднання asyncpg (поза пулом) і параметри сесії lock (`application_name` `ctb-backend pid=N`, `ctb-worker pid=N` або `ctb-collector pid=N`; інший префікс — `ValueError`; серверні keepalive) |
| `LOCK_NAMESPACE`, `BACKEND_LOCK_ID`, `WORKER_LOCK_ID`, `COLLECTOR_LOCK_ID`, `RESEARCH_LOCK_ID` (4, дослідницький прогін — `pg_try_advisory_lock` у `app/ml/research.py`), `KEEPALIVE_*`, `RETRY_INTERVAL_MS`, `HEARTBEAT_*`, `TERMINATE_WAIT_MS`, `BODY_STOP_TIMEOUT_MS` | `instance_lock.py` | ключ lock і таймінги (розділ «Single-instance lock» нижче) |

Поля `Settings` (межі й defaults визначені в `config.py`):

| Поле | Змінна | За замовчуванням | Опис |
| --- | --- | --- | --- |
| `log_level` | `LOG_LEVEL` | `INFO` | `DEBUG` / `INFO` / `WARNING` / `ERROR` |
| `log_dir` | `LOG_DIR` | `<корінь репозиторію>/logs` | тека логів; відносний шлях — від кореня репозиторію; кожен процес пише в підтеку `<process>/` |
| `log_max_bytes` | `LOG_MAX_BYTES` | `52428800` (50 MiB) | розмір файла до ротації, байти; 1 MiB … 1 GiB |
| `log_backup_count` | `LOG_BACKUP_COUNT` | `10` | ротованих копій на файл; 1 … 100 |
| `log_console` | `LOG_CONSOLE` | `true` | дублювати JSON-логи в stderr (під launchd/systemd можна вимкнути: stderr-файл не ротується) |
| `postgres_host` | `POSTGRES_HOST` | `127.0.0.1` | хост БД; лише loopback (`127.0.0.1`, `localhost`, `::1`), інше → помилка валідації |
| `postgres_port` | `POSTGRES_PORT` | `5432` | порт БД; 1 … 65535 |
| `postgres_db` | `POSTGRES_DB` | `ctb` | ім'я основної БД (docker-compose.yml); тестова БД — `<ім'я>_test` |
| `postgres_user` | `POSTGRES_USER` | `ctb` | власник БД (superuser контейнера, лише локально): міграції й резервні копії; `ctb_app` відхиляється |
| `postgres_password` | `POSTGRES_PASSWORD` | — (обов'язково для compose) | `SecretStr`; пароль власника |
| `postgres_app_password` | `POSTGRES_APP_PASSWORD` | — (обов'язково для процесів і CLI) | `SecretStr`; пароль ролі `ctb_app`, у БД його ставить `infra/db/init/02-app-role.sh` |
| `postgres_readonly_password` | `POSTGRES_READONLY_PASSWORD` | — (обов'язково для compose) | `SecretStr`; пароль ролі `ctb_readonly`, застосовується лише при першій ініціалізації volume |
| `lock_wait_s` | `LOCK_WAIT_S` | `60` | скільки секунд при старті торгового процесу і воркера повторювати спроби взяти свій lock; 0 … 600 (0 — одна спроба) |
| `api_port` | `API_PORT` | `8000` | порт локального API; 1024 … 65535. Адреса не налаштовується: `API_BIND_HOST` = `127.0.0.1` |
| `api_token` | `API_TOKEN` | — (обов'язково для торгового процесу) | `SecretStr`; bearer-токен UI, ≥ `API_TOKEN_MIN_LEN` = 32 символи token68 (`[A-Za-z0-9._~+/-]`, `=` лише в кінці), з них ≥ `API_TOKEN_MIN_DISTINCT` = 10 різних (`aaaa…` відхиляється); без нього `python -m app` завершується з кодом 15 |
| `confirm_token` | `CONFIRM_TOKEN` | — (без нього небезпечні дії — 503 `CONFIRMATION_UNAVAILABLE`) | `SecretStr`; секрет підтвердження небезпечних дій людиною (T6.2, рішення 0054): Live-старт, зміна моделі Live, зняття причини паузи Live, послаблення лімітів, approve моделі, позначка спроби. Ті самі вимоги, що до `API_TOKEN` (≥ 32 символи token68, ≥ 10 різних), не довше `CONFIRM_TOKEN_MAX_LEN` (512, межа заголовка `X-Confirm-Token`; рев'ю T6.2), і має відрізнятися від нього (`hmac.compare_digest`; інакше помилка валідації без значення). Людина вводить його в діалозі UI (`X-Confirm-Token`), UI не зберігає |
| `api_allowed_origins` | `API_ALLOWED_ORIGINS` | `http://127.0.0.1:5173` | origins UI для перевірки `Origin` і CORS; у `.env` через кому; лише `http(s)://127.0.0.1\|localhost\|[::1]:<порт>` без шляху (інше, `*`, `null` → помилка валідації); нормалізуються в нижній регістр, дублікати прибираються; порожній список — браузер не має доступу |
| `rate_limit_share_trading_pct` | `RATE_LIMIT_SHARE_TRADING_PCT` | `50` | частка торгового процесу в спільному IP-ліміті Bybit, %; 1 … 98; сума трьох часток — рівно 100. Роль процесу (`ProcessRole`) не налаштовується: `.env` спільний, роль передає точка входу в `RateLimiter.from_settings(settings, role=...)` |
| `rate_limit_share_worker_pct` | `RATE_LIMIT_SHARE_WORKER_PCT` | `30` | частка воркера, %; 1 … 98 |
| `rate_limit_share_collector_pct` | `RATE_LIMIT_SHARE_COLLECTOR_PCT` | `20` | частка колектора, %; 1 … 98 |
| `trading_symbol` | `TRADING_SYMBOL` | `BTC/USDT:USDT` | торговий символ (канонічний CCXT). Backfill свічок іде і для нього, навіть якщо його немає в `research_symbols` |
| `research_symbols` | `RESEARCH_SYMBOLS` | BTC, ETH, SOL, XRP, BNB, DOGE, ADA, LTC (`…/USDT:USDT`) | 5–8 USDT-perpetual для навчання (ТЗ §5А.6); у `.env` через кому; дубль або інший формат — помилка валідації |
| `backfill_start_ms` | `BACKFILL_START_MS` | `1577836800000` | початок історії свічок і funding, мс UTC (2020-01-01T00:00:00Z); має бути кратним 1h |
| `backfill_interval_s` | `BACKFILL_INTERVAL_S` | `600` | інтервал інкрементального докачування, секунди; 60 … 86400 |
| `order_flow_start_ms` | `ORDER_FLOW_START_MS` | `1629504000000` | перша доба архіву угод для `order-flow`, мс UTC (2021-08-21T00:00:00Z); має бути кратним добі (T2.26) |
| `order_flow_parallel_days` | `ORDER_FLOW_PARALLEL_DAYS` | `4` | скільки діб архіву угод воркер качає одночасно; 1 … 8 (T2.26) |
| `recv_window_ms` | `RECV_WINDOW_MS` | `5000` | recvWindow приватних запитів Bybit, мс; 2000 … 10000. Bybit приймає запит, коли `server_time − recv_window ≤ timestamp < server_time + 1000`: нижня межа — допустиме відставання годинника (1 с) плюс стільки ж на передачу. Годинник, що випереджає біржу на ~1 с і більше, ламає всі приватні запити незалежно від вікна. Передається в `BybitAdapter(recv_window_ms=...)` → CCXT `options.recvWindow` (T3.2); торговий процес створює адаптер з T3.6/T5 |
| `unknown_escalation_s` | `UNKNOWN_ESCALATION_S` | `60` | скільки секунд від моменту, коли ордер став `SUBMISSION_UNKNOWN` (подія в `order_events`), біржа може не відповідати на перевірки, поки ордер невизначений (або статус біржі невизначений), до бота `ERROR` і лога CRITICAL `submission_unknown_escalated` (ТЗ §7.2 крок 6, `app/trading/submission.py`, T3.3); 30 … 600 (`UNKNOWN_ESCALATION_MIN_S` / `_MAX_S`) |
| `ws_stale_s` | `WS_STALE_S` | `30` | скільки секунд WS Bybit може мовчати (жодного кадру, включно з pong), перш ніж потік вважається втраченим: приватний — `PrivateStreamLost` (ТЗ §11.2 п. 1, `app/exchange/bybit_private_ws.py`, T3.5), публічний свічок — `PublicStreamLost` (ТЗ §5.5, `app/exchange/bybit_public_ws.py`, T5.2; свічку тоді закриває REST-резерв `app/trading/candle_feed.py`): `BybitAdapter(ws_stale_ms=ws_stale_s * 1000)` для обох; ping — кожні `min(20 с, ws_stale_s / 2)`; 10 … 120 (`WS_STALE_MIN_S` / `_MAX_S`) |
| `entry_timeout_s` | `ENTRY_TIMEOUT_S` | `30` | скільки секунд від `OPEN` вхідний ордер може лишатися невиконаним; залишок скасовується через `PENDING_CANCEL` (`cancel_order`, не локальний `EXPIRED`, рішення 0027), виконаний шматок лишається позицією під SL (ТЗ §7.1, `docs/architecture/b2-bot.md` §6, рішення власника 2026-11-27; таймер — `app/trading/entry_timeout.py` у задачі бота, T5.2); 5 … 60 (`ENTRY_TIMEOUT_MIN_S` / `_MAX_S`) |
| `protection_timeout_s` | `PROTECTION_TIMEOUT_S` | `5` | найдовше життя позиції без підтвердженого біржового SL від першого fill (ТЗ §9.2, Б1 §6.2, T4.3): далі — примусове закриття `reduceOnly` market не пізніше цього моменту, бот `ERROR`; 3 … 30 (`PROTECTION_TIMEOUT_MIN_S` / `_MAX_S`) |
| `protection_retry_s` | `PROTECTION_RETRY_S` | `5` | пауза між повторами захисту поза вікном `protection_timeout_s` (ТЗ §9.4, T4.3): відновлення/рух SL до підтвердження, повтор примусового закриття; 1 … 60 (`PROTECTION_RETRY_MIN_S` / `_MAX_S`) |
| `emergency_max_attempts` | `EMERGENCY_MAX_ATTEMPTS` | `5` | Emergency Stop (ТЗ §10.3 п. 4, T4.6): скільки market-закриттів символу поспіль (крок 3), поки верифікація бачить ненульовий розмір; далі — CRITICAL, агресивний limit IOC і market по черзі (рішення 0083), цикл триває; 1 … 20 (`EMERGENCY_MAX_ATTEMPTS_MIN` / `_MAX`) |
| `emergency_alert_interval_s` | `EMERGENCY_ALERT_INTERVAL_S` | `300` | як часто нагадувати CRITICAL, поки Emergency Stop не досяг цілі (ТЗ §10.4, T4.6; у Telegram — `app/notify/`); 60 … 3600 (`EMERGENCY_ALERT_INTERVAL_MIN_S` / `_MAX_S`) |
| `heartbeat_url` | `HEARTBEAT_URL` | — | секрет (`SecretStr`): https ping URL dead-man's switch (T5.7) без логіна, пробілів і `#`, до 500 символів; порожньо — heartbeat вимкнено. Заданий — ознака релізного комп'ютера: лише там чужі Demo/Testnet-акаунти дають WARNING `no_own_accounts`; без нього свій Live-акаунт дає WARNING `live_account_without_heartbeat` на кожному старті (T5.17, рішення 0062). Заданий без `BACKUP_DIR` — WARNING `backup_stale` (`not_configured`, T5.21) |
| `backup_dir` | `BACKUP_DIR` | — | абсолютний шлях (`~` розгортається) до наявної теки копій БД і `models/` поза репозиторієм, на іншому диску, ніж БД (ТЗ §12.2, T5.9, `app/jobs/backup.py`); порожньо — `python -m app.jobs.backup` відмовляє (код 15). Заданий — торговий процес попереджає `backup_stale`, коли повної копії немає понад 26 год (T5.21, рішення 0071) |
| `backup_allow_same_disk` | `BACKUP_ALLOW_SAME_DISK` | `false` | `true` — тека копій може бути на тому самому пристрої (`st_dev`), що репозиторій, домашня тека чи `/var/lib/docker`; тимчасовий виняток з ТЗ §12.2, рішення 0050; кожен запуск пише warning `backup_dir_same_disk` |
| `emergency_ioc_slippage_pct` | `EMERGENCY_IOC_SLIPPAGE_PCT` | `1` | ціна limit IOC Emergency Stop, % гірше за найкращу протилежну ціну (лонг — bid × (1 − X/100), шорт — ask × (1 + X/100), до `tickSize`; рішення власника 2026-11-26, T4.6); `Decimal` 0,5 … 5 (`EMERGENCY_IOC_SLIPPAGE_MIN_PCT` / `_MAX_PCT`) |
| `reconcile_interval_s` | `RECONCILE_INTERVAL_S` | `20` | інтервал періодичної REST-звірки акаунта (ТЗ §11.2, Б1 §6.3, T4.5); тригер (розрив WS, `SUBMISSION_UNKNOWN`, аномалія) запускає звірку одразу; 15 … 30 (`RECONCILE_INTERVAL_MIN_S` / `_MAX_S`). Періодична звірка — T4.5 (частина 2/3) |
| `reconcile_escalation_s` | `RECONCILE_ESCALATION_S` | `60` | скільки секунд звірка акаунта може не вдаватися до CRITICAL (ТЗ §11.2 п. 5, T4.5); межі — власник, 2026-11-25; 30 … 600 (`RECONCILE_ESCALATION_MIN_S` / `_MAX_S`) |
| `max_reconcile_age_s` | `MAX_RECONCILE_AGE_S` | `60` | найстаріша успішна звірка акаунта, з якою `RiskGate` ще пускає новий вхід (ТЗ §8.4 п. 6, Б1 §5, T4.1); старша — `RISK_RECONCILE_STALE`; 40 … 600 (`MAX_RECONCILE_AGE_MIN_S` / `_MAX_S`); валідатор `Settings`: не менше `2 × reconcile_interval_s` (Б1 §9: один пропущений прохід не блокує входи) |
| `equity_snapshot_max_age_s` | `EQUITY_SNAPSHOT_MAX_AGE_S` | `180` | найстаріший знімок `equity_snapshots`, з якого `RiskGate` бере пік і початок дня (T3.4, T4.1); старший — `RISK_EQUITY_STALE`; 120 … 900 (`EQUITY_SNAPSHOT_MAX_AGE_MIN_S` / `_MAX_S`) |
| `telegram_bot_token` | `TELEGRAM_BOT_TOKEN` | — | `SecretStr`; токен бота BotFather `<id>:<ключ>` (входить у шлях URL Bot API, тому зайві символи відхиляються); маскується в логах за значенням. Задається лише разом із `telegram_chat_id` |
| `telegram_chat_id` | `TELEGRAM_CHAT_ID` | — | числовий id чату сповіщень (ТЗ §12, T5.6); у груп — з мінусом |
| `critical_repeat_s` | `CRITICAL_REPEAT_S` | `300` | як часто повторювати непідтверджене CRITICAL-сповіщення, доки стан триває (ТЗ §12, `app/notify/`); 60 … 3600 (`CRITICAL_REPEAT_MIN_S` / `_MAX_S`) |
| `host_id` | `HOST_ID` | — | `HOST_ID` комп'ютера (ТЗ §6.4): рівно 2 символи `[a-z0-9]` (`HOST_ID_RE`, той самий формат, що CHECK `allowed_host_id_format`). Входить у кожен `clientOrderId`; без нього торговий процес не стартує (код 15, `app/__main__.py`); акаунт з іншим `allowed_host_id` цей комп'ютер не торгує (`app/exchange/accounts.py`, T3.6) |
| `bybit_demo_api_key` / `bybit_demo_api_secret` | `BYBIT_DEMO_API_KEY` / `_SECRET` | — | `SecretStr`; ключ Bybit Demo Trading (набір `BYBIT_DEMO` акаунта в режимі `demo`). Маскується в логах за значенням |
| `bybit_testnet_api_key` / `bybit_testnet_api_secret` | `BYBIT_TESTNET_API_KEY` / `_SECRET` | — | `SecretStr`; ключ Bybit Testnet (набір `BYBIT_TESTNET`); його ж читає contract-набір `-m testnet` (`tests/exchange/test_bybit_testnet_contract.py`) |
| `bybit_live_api_key` / `bybit_live_api_secret` | `BYBIT_LIVE_API_KEY` / `_SECRET` | — | `SecretStr`; ключ Bybit Live (набір `BYBIT_LIVE`), лише етап 8. Усі ключі — лише право торгівлі, без виводу: дозволи перевіряються при старті (`app/exchange/key_check.py`, ТЗ §14, рішення 0032) |

## Логування

- Файли: `<log_dir>/<process>/app.log` (усе), `trading.log` (логер `trading` — торгові рішення), `orders.log`
  (логер `orders` — ордери), `errors.log` (ERROR+ з будь-якого логера, зокрема сторонніх бібліотек).
  `RotatingFileHandler` за розміром, utf-8; файл створюється при першому записі; тека процесу — `0700`
  (права виставляються і для вже наявної теки). Окрема підтека на процес, бо ротація одного файла кількома
  процесами не підтримується.
- Формат: один JSON-об'єкт на рядок: `event`, `level`, `logger`, `ts_ms` (`int` мс UTC з `clock.now_ms()`),
  контекст і поля виклику; `exception` — текст трасування **без локальних змінних**. `Decimal` пишеться рядком
  (без втрати точності), `Enum` — значенням.
- `configure_logging()` — перша дія кожного процесу; до неї маскування немає. Він:
  - знімає **всі** хендлери root-логера (напр. після `logging.basicConfig()`) і ставить свої;
  - ставить `sys.excepthook`, `threading.excepthook`, `sys.unraisablehook` — неперехоплені винятки пишуться
    маскованими (`uncaught_exception`, `uncaught_thread_exception`, `unraisable_exception`), а не сирим traceback-ом
    у stderr; вмикає `logging.captureWarnings`; `logging.raiseExceptions = False` (вбудований звіт stdlib про помилку
    чужого хендлера друкує сирі `msg`/`args`). `shutdown_logging()` повертає все це як було.
- Сторонні stdlib-логери (ccxt, sqlalchemy, asyncpg), що поширюють записи до root, проходять той самий ланцюжок.
  Логер із власними хендлерами і `propagate=False` його обходить — так робить стандартний `log_config` uvicorn,
  тому uvicorn запускається з `log_config=None` (`app/api/server.py`, T0.7); його access-лог вимкнено.
- Спільний форматер рендерить запис один раз і повторно використовує результат для всіх наших хендлерів
  (`RotatingFileHandler` викликає `format()` двічі). Кожен рядок довший за `MAX_STR_LEN` (64 KiB) обрізається
  після заміни відомих секретів: маскування синхронне й не повинне блокувати цикл подій.

### Маскування секретів (ТЗ §14)

1. Значення `SecretStr` / `SecretBytes` → `**********`.
2. Поля з чутливою назвою → `***`, рекурсивно у вкладених dict/list/tuple/set. Назва чутлива, якщо злита назва в
   нижньому регістрі (`X-BAPI-API-KEY` → `xbapiapikey`, `DBPassword` → `dbpassword`) містить `secret`, `password`,
   `passwd`, `pwd`, `token`, `signature`, `authorization`, `cookie`, `passphrase`, `credential`, `apikey`,
   `privatekey` або `accesskey`, або має слово `sign` / закінчується на `sign` (`X-BAPI-SIGN`). `signal_id`,
   `designation`, `assignee` не маскуються.
3. У кожному рядку (повідомлення, значення, ключі, трасування), у такому порядку:
   1. відомі значення секретів — усі `SecretStr`/`SecretBytes` з `Settings`, включно з вкладеними моделями й
      колекціями (`Settings.secret_values()`), та `extra_secrets` (колекція, не рядок — рядок → `TypeError`);
      довжиною ≥ `MIN_SECRET_LEN` = 6 (коротші маскуються лише за п. 1–2); у сирому, `repr`- та `ascii`-вигляді.
      **Першими**, бо шаблони нижче маскують значення лише до роздільника, і хвіст секрету інакше лишився б;
   2. обрізання до `MAX_STR_LEN`;
   3. пароль у DSN (`scheme://user:***@`) і шаблони `name=value`, `name: value`, `"name": "value"`,
      `Authorization: Bearer value` для чутливих назв (з множиною й цифрами: `tokens=`, `password2=`, `apiKeys:`);
   4. повторно відомі значення.
4. Числа (`int`/`float`), що містять зареєстрований секрет, → `***` до рендера (JSON лишається валідним).
5. `UUID` пишеться рядком; довільні об'єкти перетворюються на `repr()` і маскуються **до** рендера JSON; `repr`, що падає, →
   `<unrepresentable Тип>`; вкладеність понад 20 рівнів → `<too deep Тип>`.
6. structlog-записи маскуються ще до передачі в stdlib (чужі хендлери бачать лише маски), а у форматері наших
   хендлерів — повторно (ідемпотентно), потім готовий JSON-рядок ще раз очищується від відомих значень
   (і JSON-екранованих форм).
7. Fail-closed, без вихідного тексту запису:
   - збій маскування → `{"event": "log_masking_failed", "level", "ts_ms", "error_type"}`;
   - збій форматування (напр. `%d` з рядком у сторонній бібліотеці) → `log_format_failed` з `logger`, `level`;
   - збій хендлера (диск заповнений, права) → рядок `log_handler_failed` у stderr.

Обмеження: шаблони п. 3.3 маскують значення до першого пробілу/лапки/`&`; незареєстрований секрет у шляху URL
(токен Telegram `…/bot<token>/…`, UUID healthchecks) або з пробілами під нейтральною назвою може лишитися. Тому
кожен секрет має бути `SecretStr`-полем `Settings` (тоді він маскується за значенням) — обов'язково для T3.6
(ключі біржі: помилка підпису Bybit містить ключ, склеєний без роздільників), T5.6 (Telegram), T5.7 (heartbeat).
`Settings` має `hide_input_in_errors=True`: `ValidationError` не повторює введене значення.

## Годинник

- Уся логіка бере час через `clock.now_ms()` / `clock.monotonic_ms()`. Прямі `time.time()`, `time.monotonic()`,
  `time.perf_counter()`, `datetime.now()` тощо заборонені ruff-правилом `TID251` (banned-api у `pyproject.toml`)
  всюди, крім `clock.py` і його тесту. `FakeClock` приймає лише `int` мс (`float` і `bool` → `TypeError`);
  `advance` не йде назад, системний час не може стати від'ємним.
- Поточний годинник — модульна змінна (свідомий виняток із «без глобального стану»: це точка підміни часу, а не
  торговий стан). `ContextVar` не підходить: `loop.run_in_executor` не копіює контекст, і потік мовчки взяв би
  реальний час.
- Тести: autouse-фікстура `fake_clock` (`tests/conftest.py`) ставить `FakeClock` (2026-01-01T00:00:00Z) для кожного тесту.
- `CLOCK_DRIFT_LIMIT_MS` (1000 мс, ТЗ §4.3) лежить тут, а не в `app/data`: його імпортує `config.py` (межа
  `RECV_WINDOW_MS`), а `app/data` залежить від `core`. Порівняння з `fetch_time()` біржі й детектор стрибків
  системного годинника відносно монотонного — `app/data/time_sync.py` (T1.6, README `app/data`).

## База даних (`db.py`)

- Моделі — у `app/<модуль>/models.py` (перелік — `MODEL_MODULES`; тест `tests/db/test_models_registry.py`
  перевіряє, що жоден `models.py` не пропущено). Опис таблиць — README відповідних модулів і ТЗ §15.
- Домовленості: час — лише `BIGINT` мс (`*_ms`), default часу ставить код через `now_ms()` (у тестах — `FakeClock`),
  а не `server_default`; гроші/ціни/кількості — `NUMERIC` без обмеження точності; статуси — `TEXT` + `CHECK`;
  інваріанти — обмеженнями БД (`UNIQUE`, `CHECK`, FK, часткові індекси), а не лише в коді.
- Міграції — `apps/backend/migrations/` (Alembic, async). DSN береться з `Settings.owner_database_url()` (власник БД), не з `alembic.ini`.

## Single-instance lock (`instance_lock.py`)

Не дає запустити другий екземпляр торгового процесу (`python -m app`) на тій самій БД (ТЗ §6.4, рішення
`docs/decisions/0006-instance-lock.md`). Той самий механізм з ключем `(LOCK_NAMESPACE, WORKER_LOCK_ID)` =
`(0x63746200, 2)` і `application_name = "ctb-worker pid=<pid ОС>"` тримає воркер задач (`app/jobs/worker.py`,
рішення `docs/decisions/0008-single-worker.md`): один воркер на БД. Колектор ліквідацій бере
`(LOCK_NAMESPACE, COLLECTOR_LOCK_ID)` = `(0x63746200, 3)` і `application_name = "ctb-collector pid=<pid ОС>"`
(`app/data/collector.py`): частка IP колектора теж розрахована на один процес. Перехоплення (`takeover`) воркер і
колектор не використовують; решта розділу — однаково для всіх трьох процесів, коди виходу воркера —
`app/jobs/README.md`, колектора — `apps/backend/README.md`.

- **Ключ:** `pg_try_advisory_lock(LOCK_NAMESPACE, BACKEND_LOCK_ID)` = `(0x63746200 "ctb\0", 1)`; у `pg_locks` —
  `locktype = 'advisory'`, `classid`/`objid`, `objsubid = 2`. Lock діє в межах **однієї БД** (`POSTGRES_DB`): другий
  процес з іншою БД на тому самому комп'ютері (напр. відновлена копія) його не бачить, і `allowed_host_id` від цього
  **не** захищає (`HOST_ID` той самий) — залишковий ризик, рішення 0006; між комп'ютерами захищає `allowed_host_id` (T5.1).
- **Окреме з'єднання:** raw asyncpg поза пулом SQLAlchemy (пул/автореконект мовчки підмінили б сесію на нову, без
  lock). Параметри сесії (`server_settings`): `application_name = "ctb-backend pid=<pid ОС>"`,
  `tcp_keepalives_idle = 10`, `tcp_keepalives_interval = 5`, `tcp_keepalives_count = 3` — PostgreSQL виявляє мертвого
  TCP-співрозмовника не пізніше `KEEPALIVE_TIMEOUT_S` = 25 с і звільняє lock; `idle_session_timeout = 0`.
  Після `kill -9` ОС закриває сокет одразу, і lock звільняється за мілісекунди. За Docker Desktop / WSL2 співрозмовник
  сервера — проксі портів (`client_addr` у `pg_stat_activity` — адреса шлюзу): звільнення тримається на тому, що
  проксі передає закриття з'єднання, а keepalive перевіряє проксі, не процес. Тому процес-власника видно лише з
  `application_name`.
- **Старт (`acquire`):** спроби кожні `RETRY_INTERVAL_MS` = 1000 мс до `LOCK_WAIT_S`; помилки з'єднання до кінця
  очікування не фатальні (БД може ще стартувати після перезавантаження). Наприкінці: lock зайнятий →
  `instance_lock_held_by_other` (ERROR, з `holders`) і `InstanceLockHeld`; БД недоступна →
  `instance_lock_db_unavailable` і `InstanceLockUnavailable`. Невдача чи скасування спроби закриває з'єднання — lock,
  який сервер міг видати в останню мить, не лишається. `acquire()` викликається один раз на екземпляр (повторно —
  `RuntimeError`): після невдачі, звільнення чи втрати lock береться лише новим процесом.
- **Робота (`run_exclusive` / `watch`):** listener закриття з'єднання asyncpg (миттєво) і heartbeat кожні
  `HEARTBEAT_INTERVAL_MS` = 5 с — запит «чи моя сесія тримає lock» з таймаутом `HEARTBEAT_TIMEOUT_MS` = 5 с.
  Закриття, помилка, таймаут або `false` → `instance_lock_lost` (CRITICAL), `held = False` (нові входи заборонені), але
  з'єднання **ще відкрите**: робота скасовується й дочікується до `BODY_STOP_TIMEOUT_MS` = 5 с, лише потім
  `InstanceLockLost` і `release()` — при таймауті heartbeat lock на сервері може бути ще нашим, і віддавати його до
  зупинки роботи не можна. Робота не зупинилась вчасно → `instance_lock_body_stuck` і `on_stuck` (у процесі —
  `os._exit`, код 12; після сигналу — код 14). Сигнал посеред зупинки дедлайн не скорочує, а втрата lock важливіша за
  сигнал (код 12). Збій самого watchdog-а (виняток не `InstanceLockLost`) теж позначає lock втраченим
  (`watchdog_failed:<тип>`) ще до зупинки роботи. Контракт `body` (T0.7, етап 5): скасування обробляється за ≤ 5 с, без
  необмежених `asyncio.shield` і без ковтання `CancelledError`; `body` володіє всіма своїми задачами (`TaskGroup`, без
  відірваних `create_task`) — задач поза `body` `run_exclusive` не скасовує; відірвані обробники (запити API —
  залежність `require_instance_lock`, `app/api/context.py`) викликають `ensure_held()` перед будь-якою дією, що збільшує експозицію. Повторно lock у тому самому процесі не береться: новий
  старт іде через звірку (ТЗ §11.1). `held` / `ensure_held()` — перевірка перед кожною дією, що збільшує експозицію
  (T5.2); `held` враховує і закритий сокет ще до спрацювання listener-а.
- **Перехоплення (`acquire(takeover=confirm)`):** лише якщо lock зайнятий; один раз: `confirm(holders)` → `False` =
  `TakeoverRefused("not_confirmed")`; `True` → власники читаються знову (людина могла думати хвилини): власника вже
  немає → без перехоплення, звичайна спроба; власник інший (`session_pid` + `backend_start_ms`) →
  `TakeoverRefused("holder_changed")`; той самий → запис `audit_log` (`instance.force_takeover`, `actor = cli`,
  `target = backend`, `confirmed = true`, `request` — власники і pid ОС) **до** `pg_terminate_backend(pid, 5000)`, який
  виконується одним запитом лише для сесії, що досі тримає lock і має той самий `backend_start` (pid міг бути
  перевикористаний). Аудит не записано → `TakeoverRefused("audit_failed")`, нікого не завершено. Після підтвердження
  `LOCK_WAIT_S` відраховується заново. Процес, у якого перехопили lock, отримує `InstanceLockLost` і завершується.
- **Події логу** (`app.core.instance_lock`, контекст `lock = [namespace, id]`): `instance_lock_acquired`,
  `instance_lock_busy`, `instance_lock_db_error`, `instance_lock_held_by_other`, `instance_lock_db_unavailable`,
  `instance_lock_takeover_refused`, `instance_lock_holder_gone`, `instance_lock_holder_changed`,
  `instance_lock_takeover_audit_failed`, `instance_lock_force_takeover`, `instance_lock_holder_terminated`,
  `instance_lock_lost`, `instance_lock_watchdog_failed`, `instance_lock_cancel_during_stop`, `instance_lock_body_stuck`,
  `instance_lock_body_failed`, `instance_lock_close_failed`, `instance_lock_released`.
- Обмеження: завислий процес (SIGSTOP, deadlock) тримає lock далі — це правильно, бо він «живий»; його ловить
  dead-man's switch (T5.7), а людина може перехопити lock вручну.

## Інваріанти

- Кожне поле `Settings` є в `.env.example` без значення, і навпаки; значення за замовчуванням у `.env.example` і в
  таблиці полів вище збігаються з кодом (`tests/test_env_example.py`).
- Невідомі змінні в `.env` ігноруються (там лежать і змінні інших задач, напр. ключі біржі).
- Секрет у полі, винятку чи `repr` не потрапляє в жоден лог і в stderr (`tests/test_logging.py`, вкл. property-based тест).

## Стан реалізації

| Задача | Статус | Що зроблено |
| --- | --- | --- |
| T0.1 | `[x]` | мінімальний `Settings` (`log_level`), тест відповідності `.env.example` |
| T0.2 | `[x]` | поля `postgres_*` для docker-compose; повний DSN — T0.4 |
| T0.3 | `[x]` | повний `Settings` (`frozen`, межі, `LOG_*`, `hide_input_in_errors`), `logging.py` з каналами, ротацією, маскуванням і хуками винятків, `clock.py` з `FakeClock`, заборона прямого доступу до часу (`TID251`) |
| T0.4 | `[x]` | `POSTGRES_HOST` (лише loopback), `POSTGRES_PORT`, `database_url()`; `db.py` — `Base`, naming convention, типи колонок, engine/сесії |
| T0.6 | `[x]` | `instance_lock.py` — advisory lock торгового процесу (окрема сесія з серверними keepalive, повтори `LOCK_WAIT_S`, власник у лог, watchdog втрати, ручне перехоплення з аудитом); `LOCK_WAIT_S` |
| T1.6 | `[x]` | `CLOCK_DRIFT_LIMIT_MS` перенесено сюди з `app/data/gaps.py` (одне джерело); `RECV_WINDOW_MS` |
| T5.6 | `[x]` | Telegram: поля `telegram_*`, `critical_repeat_s`, клієнт `telegram.py` (1/3); центр сповіщень — `app/notify/`; `LogTap` і запуск у торговому процесі (2/3); кнопки, `getUpdates`, «Підтвердити» і «Зупинити все» (3/3) |
| T5.7 | `[x]` | dead-man's switch: поле `heartbeat_url`, транспорт `healthchecks.py`, цикл `heartbeat.py`, критерії живості — `app/trading/liveness.py`; тривогу перевірено зупиненням бекенду 2026-12-09 |
| T5.16 | `[?]` | `QUIET_PROBLEMS` — лише `no_accounts` у новому значенні (у БД немає жодного акаунта); `no_own_accounts` і свої не зібрані акаунти ескалюють (`app/trading/liveness.py`). Уточнено «справжня причина після тиші»: у живому процесі — насамперед `liveness_check_failed:*`. Логіка `Heartbeat` не змінилась |

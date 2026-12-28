# `app/jobs` — Воркер задач

## Призначення

Окремий процес `python -m app.jobs.worker`: бере задачі з таблиці `jobs` (`SELECT … FOR UPDATE SKIP LOCKED`),
виконує їх по одній, пише прогрес і `heartbeat_at_ms`. Не торгує і не читає торгові ключі. З торговим процесом
спілкується лише через таблицю `jobs`.

На одній БД працює **лише один воркер** (`docs/decisions/0008-single-worker.md`): частка IP-ліміту Bybit
`RATE_LIMIT_SHARE_WORKER_PCT` (ТЗ §6.5) розрахована на один процес, а два воркери разом з торговим процесом і
колектором перевищили б ліміт (бан IP зачепив би і SL торгового процесу). Тому воркер тримає single-instance lock
`WORKER_LOCK_ID` = `2` у просторі `LOCK_NAMESPACE` = `0x63746200` (`app/core/instance_lock.py`, той самий механізм,
що в торгового процесу з `BACKEND_LOCK_ID` = `1`): окрема сесія з серверними keepalive, `application_name` =
`ctb-worker pid=<pid ОС>`. Колектор з тієї самої причини тримає `COLLECTOR_LOCK_ID` = `3`
(`app/data/collector.py`). Задачі йдуть по одній, тож і GPU-задачі (`device: cuda`, ТЗ §5.6) не паралеляться.
`SKIP LOCKED` лишається захистом черги від подвійного взяття.

## Розділи ТЗ

- ТЗ §5.6 — Optuna, навчання, `device: cpu | cuda`
- ТЗ §6.4 — процес воркера, `SKIP LOCKED`, пріоритет ОС, прострочена `RUNNING`
- ТЗ §6.5 — частка rate limit воркера

## Публічний інтерфейс

| Що | Де | Опис |
| --- | --- | --- |
| `main`, `serve` | `worker.py` | `python -m app.jobs.worker`. `serve` бере lock воркера (до `LOCK_WAIT_S`), крутить чергу під watchdog-ом lock (`run_exclusive`) до SIGTERM/SIGINT і повертає код виходу |
| `run_worker` | `worker.py` | цикл: зняти прострочені `RUNNING`, взяти одну `QUEUED`, виконати. Порожня черга або збій БД — пауза `POLL_INTERVAL_MS`; збій БД, коли зупинку вже запитано, — вихід без повтору |
| `claim_next` | `worker.py` | `FOR UPDATE SKIP LOCKED` лише серед видів `kinds=` — ключів набору обробників воркера (T6.18, рішення власника 2026-12-15): задача виду, якого воркер не знає, **не береться** й лишається `QUEUED`, доки не запуститься воркер на новому коді (UI попереджає за `job_kinds` з `GET /system/processes`). Повертає `(задача, False)`, `(None, False)` якщо черга порожня, `(None, True)` якщо рядок уже записаний `FAILED` (`BAD_PARAMS`) і треба брати наступний без паузи |
| `fail_stale_jobs` | `worker.py` | `RUNNING`, чий `heartbeat_at_ms` старіший за `STALE_AFTER_MS`, → `FAILED` / `STALE_HEARTBEAT`. Вік рівно поріг ще живий |
| `handle_instruments`, `handle_backfill`, `handle_derivatives`, `handle_order_flow`, `handle_optuna`, `handle_drift`, `default_handlers` | `worker.py` | `refresh_instruments`, `backfill_candles`, `backfill_derivatives`, `backfill_order_flow` (T2.26: архів угод через адаптер воркера, прогрес `N/M діб`, `OrderFlowBackfillIncomplete` → `FAILED` з `BACKFILL_INCOMPLETE`), `optuna_meta`, `drift_check`. Словник `handlers=` у `serve` / `run_worker` замінює цей набір, а не доповнює |
| `default_schedule`, `Schedule`, `SCHEDULE_INTERVAL_MS` | `worker.py` | хук розкладу: `run_worker(schedule=…)` кличе його перед взяттям задачі не частіше, ніж раз на `SCHEDULE_INTERVAL_MS` (60 с, монотонний годинник); збій хука — лише лог `worker_schedule_failed`, черга працює далі. `main` передає `default_schedule()` (щоденний `drift_check`) |
| `schedule_drift_job`, `drift_day`, `run_drift_checks`, `record_drift_check`, `measure_registered`, `models_to_check`, `DriftCheckResult`, `JOB_KIND_DRIFT` | `drift.py` | drift фіч моделей (T5.8 2/3, ТЗ §5.7, рішення 0049 п. 8): задача доби `D` (північ UTC) ставиться не раніше `D + 1 год`, одна на добу за будь-якого статусу (`dedup_key = drift_check:<day_ms>`, пріоритет 260); для кожної моделі ботів не в `STOPPED`, крім `rule_only`, і моделі (не `RETIRED`), чий останній рядок `drift_checks` має `paused`, навіть без активних ботів (`models_to_check`, рев'ю T6.2: серію, що забороняє старт і перемикання на модель, має бути чим розірвати) — PSI топ-5 фіч проти порогу кожної фічі `max(0.25, p95 нуля еталона)` (`app/ml/drift.py`, T5.8 4/4), рядок `drift_checks` і `DRIFT` активним ботам моделі (OCC `add_pause_reason`) однією транзакцією, що першим бере advisory lock дрейфу моделі (`app/trading/drift_guard.lock_model_drift`, T6.2: старт бота, ручне зняття `DRIFT`, pending-модель і `MODEL_SWAP` беруть той самий лок і відмовляють, поки останній рядок `paused`), коли серія порушень ≥ 3 або `UNMEASURABLE` поспіль (без `MEASURED` між ними) ≥ `DRIFT_UNMEASURABLE_PAUSE_STREAK` (3, T5.8 4/4: бот не торгує без drift-моніторингу), а також на `UNMEASURABLE` одразу після серії порушень ≥ 3; причина паузи — `details.pause_cause`. Поріг фічі ≥ 90 % досяжного максимуму PSI — warning `drift_threshold_near_ceiling`. Повтор доби не дублює рядок (UNIQUE) і не ставить паузу вдруге. Збій однієї моделі решту не зупиняє: після всіх моделей — `DriftChecksIncomplete`, задача `FAILED` (`HANDLER_ERROR`), повтор — наступної доби |
| `enqueue_instruments_job`, `JOB_KIND_INSTRUMENTS`, `INSTRUMENTS_MODE` | `worker.py` | `refresh_instruments` (пріоритет 190, раніше за свічки): повний знімок правил інструментів режиму `RESEARCH_INSTRUMENTS_MODE` (`demo`) через `InstrumentCache.refresh(reason="research", apply_pauses=False)` — лише правила, **паузи ботів воркер не зводить ніколи** (з воркера це зняло б `PAUSED` до звірки, ТЗ §11.1); поки в `bots` є боти режиму `demo`, задача кеш не чіпає (`{"skipped": "bots_exist"}`, біржу не питає) — тоді його оновлює торговий процес, але лише для акаунтів свого `HOST_ID`: за самих чужих Demo-ботів (копія БД) кеш не оновлює ніхто (рішення 0073, «Наслідки») |
| `main`, `enqueue_market_data`, `MarketDataJobs` | `enqueue.py` | `python -m app.jobs.enqueue market-data` (T1.11, рішення 0023): лише БД, без мережі й ключів — ставить `refresh_instruments`, `backfill_candles` (торговий + `RESEARCH_SYMBOLS`) і `backfill_derivatives` (`RESEARCH_SYMBOLS`) від `BACKFILL_START_MS` в одній транзакції; активну задачу не дублює. Коди 0/1/2/11/15 |
| `order_flow_request`, `OrderFlowRequest`, `COMMAND_ORDER_FLOW`, `EXIT_ARGS_INVALID` | `enqueue.py` | `python -m app.jobs.enqueue order-flow [--from YYYY-MM-DD] [--to YYYY-MM-DD] [--symbol S ...]` (T2.26): лише БД — одна задача `backfill_order_flow` (символи — `RESEARCH_SYMBOLS` або `--symbol`, від `ORDER_FLOW_START_MS` або `--from`, до `--to` включно або до вчора, `ORDER_FLOW_PARALLEL_DAYS`); активну не дублює. Перевірка — та сама, що в `POST /data/order-flow` (`validate_order_flow_request`, T6.18): символ лише з налаштувань, `--from` не раніше `ORDER_FLOW_START_MS`, `--to` не пізніше вчора. Невірні аргументи — код 2 до БД |
| `main`, `run`, `run_dump`, `run_verify`, `run_status` | `backup.py` | `python -m app.jobs.backup dump \| verify [--file] \| status` (T5.9, ТЗ §12.2, рішення 0050) — резервні копії БД; окремий процес без lock воркера, запуск — планувальник ОС (launchd — `scripts/macos/launch_agents.sh install-backup`, таймери systemd у WSL2 — `scripts/wsl/systemd_units.sh install-backup`). Коди 0/1/2/11/15/20–24 — `apps/backend/README.md` |
| `open_snapshot`, `SnapshotInfo` | `backup.py` | знімок для `pg_dump` (T5.22, рішення 0080). З'єднання-експортер (REPEATABLE READ READ ONLY) спершу бере `ROW SHARE` на hypertable зі стисненням і їхні чанки, потім `pg_export_snapshot()`, і живе, доки йде дамп: стиснення чекає, `pg_dump` і запис — ні (крім запису в чанк, стиснення якого стоїть у черзі). Інше з'єднання імпортує знімок (`SET TRANSACTION SNAPSHOT`), рахує рядки кожної таблиці користувача (без внутрішніх схем TimescaleDB), читає версії, ревізію Alembic і файли таблиць, які бачить знімок (`pg_class.relfilenode`), і закривається **до** `pg_dump`: інакше міграція, що стала в чергу за його `ACCESS SHARE`, блокує `LOCK TABLE` самого `pg_dump`. Третє порівнює їх з файлами після `pg_dump`: зміна чи зникнення — `snapshot_changed`. Обрив експортера — `snapshot_failed`, навіть якщо `pg_dump` дав код 0. `lock_timeout` кожного — 30 с |
| `DockerPgTools`, `PgTools` | `backup.py` | `docker compose exec -T timescaledb pg_dump --format=custom --snapshot=… --lock-wait-timeout=30s` (stdout → файл) і `pg_restore --exit-on-error` (stdin ← файл); версія утиліт = версія сервера; тайм-аут 3600 с на кожну, після нього процес вбивається |
| `Manifest`, `BackupEntry`, `list_backups`, `backup_stem` | `backup.py` | `<BACKUP_DIR>/<POSTGRES_DB>/<db>-YYYYMMDDTHHMMSSZ.dump` (0600) і `.json` (маніфест: sha256, розмір, версії, ревізія, `row_counts`, `models`). Маніфест пишеться атомарно після дампу і є ознакою завершеної копії; після архіву `models/` переписується вже з ним. Нерозбірливий маніфест або дамп іншого розміру — пропуск з попередженням, не видалення |
| `ModelsArchive`, `BackupEntry.complete` | `backup.py` | архів `models/` копії (T5.21, рішення 0071): `<db>-….models.tar.gz` (0600), у маніфесті `models` — `file`, `size_bytes`, `sha256`, `model_count`, `approved_missing`. `models: null` — архів не вдався (код 21, дамп лишається); поля немає зовсім — копія до T5.21. Повна копія (`complete`; одне визначення для ротації, `status` і позначки успіху) — архів є, має записаний розмір і `approved_missing` = 0 |
| `scan_models`, `write_archive`, `check_archive`, `fetch_model_rows`, `models_elsewhere` | `model_backup.py` | лише `model.txt`, `calibrator.json`, `model_metadata.json` тек `models/<версія>/`; за посиланнями всередині не йде; файл, що зник під час архівації, — попередження. `check_archive` звіряє архів з рядками `models`: незмінні поля метаданих (`immutable_metadata`) і sha256 файлів; `rule_only` файлу моделі не має — лише метадані. Моделі `APPROVED` звіряє і `dump` (warning і Telegram), і `verify` (код 22); решту — `verify`, одним попередженням. `models_elsewhere` — моделі, чия записана в БД тека (звідти їх читає бот) не `models/<версія>` цього репозиторію: у `dump` і `verify` лише warning `backup_models_elsewhere`. LightGBM не завантажує |
| `select_kept`, `rotate`, `KEEP_DAILY`, `KEEP_WEEKLY` | `backup.py` | ротація після кожного вдалого дампу: найновіша копія кожного з 7 останніх днів UTC і кожного з 4 останніх тижнів ISO — окремо серед усіх копій і серед повних, лишається об'єднання (неповна копія не витісняє повної, і навпаки). Щойно зроблена копія лишається завжди; копії з часом далі ніж на 1 год у майбутньому місць не займають і не видаляються (warning `backup_from_future`), `verify` без `--file` їх не бере. Спершу видаляється маніфест, потім дамп і архів. Збій — `rotation_failed`, код 21 |
| `BackupWatch`, `check`, `enabled`, `write_mark`, `age_problem`, `STALE_AFTER_MS`, `FUTURE_TOLERANCE_MS`, `CHECK_INTERVAL_MS`, `REPEAT_MS` | `backup_watch.py` | вік останньої копії в торговому процесі (T5.21). Після повної копії й вдалої ротації `dump` пише позначку `<LOG_DIR>/backup/last-success-<POSTGRES_DB>.json`; задача `backup_watch` читає лише її й ніколи не торкається `BACKUP_DIR` (завислий диск не підвісить процес). Перша перевірка через 15 хв після старту, далі кожні 15 хв; warning `backup_stale` з `reason`: `stale` (понад 26 год), `future` (час копії далі ніж на 1 год у майбутньому), `never` (позначки немає, вона зіпсована або для іншого `BACKUP_DIR`), `not_configured` (`BACKUP_DIR` порожній, але задано `HEARTBEAT_URL` або live-ключ). Повтор тієї самої причини — раз на 6 год. Лише сповіщення: на торгівлю й захист не впливає |
| `check_backup_dir`, `backup_lock`, `MIN_FREE_AFTER_BYTES` | `backup.py` | `BACKUP_DIR` має існувати (незмонтований диск не підміняється текою), бути поза репозиторієм і на іншому пристрої (`st_dev`), ніж репозиторій, домашня тека й `/var/lib/docker`, — інакше лише з `BACKUP_ALLOW_SAME_DISK=true` (warning у кожному запуску). Після копії на диску має лишитися ≥ 5 ГіБ (оцінка — розмір попередньої копії або `pg_database_size`; перед архівом `models/` — окрема перевірка за розміром файлів, нестача — збій лише архіву). `flock` на `.lock`: один `dump`/`verify` на теку; недописані `*.partial` прибирає наступний `dump` |
| `restore_check_name`, `RESTORE_CHECK_SUFFIX` | `backup.py` | тимчасова БД перевірки `<POSTGRES_DB>_restore_check` (не для `*_test*`): створюється з `REVOKE CONNECT … FROM PUBLIC`, після відновлення фонові завдання TimescaleDB у ній вимикаються, і вона видаляється `WITH (FORCE)` завжди, навіть після помилки (відновлена копія з ботами того самого акаунта не має лишатися: lock діє в межах БД, T0.6) |
| `send_alert` | `backup.py` | одне повідомлення Telegram (`TelegramClient`, якщо `TELEGRAM_*` задані) про невдалий `dump`/`verify` (зокрема помилку диска посеред команди, `backup_io_failed`), збережений дамп без `models/`, збій ротації, брак файлів моделі `APPROVED`, зменшення `public.candles`/`public.orders` проти попередньої копії і вдалий `verify`; збій доставки — лише лог `backup_alert_not_delivered`, код виходу не змінюється |
| `cancel_job` | `worker.py` | `QUEUED` або `RUNNING` → `CANCELED` (`error=CANCELED`). Фініш `DONE`/`FAILED` такий рядок уже не переписує. Викликає `POST /jobs/{id}/cancel` (T6.1) |
| `writes_journal`, `job_actions`, `JOURNAL_FREE_KINDS`, `DRIFT_CHECK_KIND` | `worker.py` | T6.18: чи пише вид у журнал спроб (N для DSR) — так для `optuna_meta` і **будь-якого** виду поза `JOURNAL_FREE_KINDS` (fail-closed; тест вимагає, щоб новий обробник явно потрапив у набір); дії для UI: `cancel` (`QUEUED`/`RUNNING`, крім `drift_check`), `restart` (`FAILED`, не backfill, не журнал) |
| `restart_failed_job`, `JobRestartRefused`, `RESTART_REFUSED_KINDS` | `worker.py` | ручний перезапуск (T1.8, API `POST /jobs/{id}/restart`, T6.1): `FAILED` → `QUEUED` того самого рядка (`FOR UPDATE`), `attempt` + 1; `params`, `dedup_key`, `created_at_ms` лишаються, результат, помилка, прогрес і часи виконання скидаються. Відмова (задачу не змінено): `job_not_found`, `job_not_failed` (`status`), `job_kind_not_restartable` (`backfill_candles`, `backfill_derivatives`, `backfill_order_flow`: їх ставить наступний прохід чи постановка, `kind`), `job_writes_journal` (`optuna_meta` і невідомий вид: перезапуск додав би спроби в журнал; Optuna продовжує `resume` в ML Studio, T6.18), `job_dedup_active` (частковий UNIQUE: тим часом є активна задача з тим самим `dedup_key`, `active_job_id`) |
| `open_worker_market` | `worker.py` | публічний `BybitAdapter` режиму `demo` (mainnet без ключів) і `RateLimiter` з роллю `WORKER` |
| `JobContext.report` | `worker.py` | прогрес `Decimal` у `[0, 1]` і `progress_message` (обрізається до 500 символів); разом оновлює heartbeat. Запис прогресу, heartbeat і фініш збігаються з `attempt`, знятим у момент взяття задачі: ручний перезапуск збільшує `attempt`, і стара спроба новий рядок не дописує |
| `main`, `run_probes`, `connect_kwargs`, `Probe` | `remote_ro.py` | `uv run python -m app.jobs.remote_ro [--port 15432]` — перевірка читання БД іншого комп'ютера через SSH-тунель (`scripts/remote/tunnel.sh`): вхід під `ctb_readonly`, відмова запису, читання свічок. Пароль — лише зі змінної `REMOTE_RO_PASSWORD` сесії. Коди виходу: 0 — усе як задумано, 1 — відхилення або немає з'єднання, 2 — немає пароля. `docs/runbooks/remote-read-access.md` |
| `main`, `run_checks`, `format_report`, `exit_code`, `Check` | `preflight.py` | `uv run python -m app.jobs.preflight [--mode dev\|run\|live] [--fetch]` — передстартова перевірка комп'ютера (другий комп'ютер перед довгим прогоном або Live). Лише читає: інструменти, git (гілка, чисте дерево, відставання від `origin/v1`), `.env` (назви змінних, права, невідомі назви), `Settings`, `lightgbm`, Docker/TimescaleDB, міграції, вхід і права `ctb_app`; `run` додає свічки, акаунти `HOST_ID`, порт API, диск, сон Mac, копію БД; `live` — `CONFIRM_TOKEN`, Live-ключі, Live-акаунт `HOST_ID` і результат його перевірки ключів, обов'язкові Telegram і heartbeat, актуальну копію. Значень секретів не друкує. Коди виходу: 0 — немає `fail`, 1 — є `fail`. Розділ 9 `docs/runbooks/getting-started.md` |
| `lower_os_priority` | `worker.py` | POSIX `nice(+NICE_INCREMENT)`; Windows — `BELOW_NORMAL`. Немає прав — попередження в лог, процес працює далі |
| `Job`, `JOB_STATUSES` | `models.py` | таблиця `jobs` |
| `ProcessStatus`, `PROCESS_ROLES` | `models.py` | таблиця `process_status` (міграція 0020, T6.18): рядок на роль `worker` / `collector` — сесія lock (`session_pid`, `backend_start_ms`), `os_pid`, `code_commit` і `code_dirty` (обидва або жоден), `job_kinds` (лише й обов'язково у воркера), `started_at_ms`; CHECK на кожне з цих правил |
| `record_process_start`, `load_processes`, `queued_unknown_kinds`, `ProcessInfo` | `processes.py` | стан процесів (T6.18, b3-ui.md Е2). Воркер і колектор одразу після взяття lock (`serve`, усередині `run_exclusive`) записують себе: `backend_start` бере сам SQL з `pg_stat_activity`, версію коду — `app/core/code_version.py` (визначається до lock, один раз). Збій запису — `process_status_write_failed` у лог, процес працює далі. `load_processes` звіряє рядок із власником lock (`pg_locks` + `pg_stat_activity`): `NOT_RUNNING` — lock ніхто не тримає; `RUNNING` — рядок записала саме сесія-власник; інакше `UNKNOWN` з причиною `no_record` (старий код без запису або запис не вдався), `stale_record` (запис попереднього запуску), `holder_not_visible`, `several_holders` — версія й види тоді не віддаються. `queued_unknown_kinds` — види в `QUEUED`, яких воркер не знає |

Константи часу й пріоритету — у `worker.py` (тест фіксує значення): heartbeat `HEARTBEAT_INTERVAL_MS` = 5000,
прострочення `STALE_AFTER_MS` = 30000 (не менше трьох heartbeat), пауза порожньої черги `POLL_INTERVAL_MS` = 1000,
`NICE_INCREMENT` = 10. Ключ lock — `WORKER_LOCK_ID` у `app/core/instance_lock.py`.

## Стани та інваріанти

`QUEUED` → `RUNNING` (у тій самій транзакції, що й `SKIP LOCKED`, до виклику обробника) → `DONE` або `FAILED`.
`CANCELED` ставить `cancel_job`, не цикл воркера. `RUNNING` має `started_at_ms` і `heartbeat_at_ms`. `finished_at_ms` заданий
лише для `DONE` / `FAILED` / `CANCELED`.

Пріоритет: менше число — раніше; за рівних — `created_at_ms`, потім `id`.

Прострочення знімається на початку кожної ітерації, включно з першою після старту. Свіжий heartbeat не чіпається.
Після `FAILED` частковий `UNIQUE` на `dedup_key` цей рядок уже не тримає: наступний `enqueue_backfill_job` ставить
нову задачу. Сам воркер `FAILED` назад у чергу не кладе; людина — лише не-backfill і не вид, що пише в журнал, через
`restart_failed_job`.

Lock воркера: старт повторює спроби кожну секунду до `LOCK_WAIT_S` (зокрема поки БД ще не піднялась); зайнятий весь
цей час — `instance_lock_held_by_other` з власником (`ctb-worker pid=…`) і код 10, задачі не беруться. SIGTERM /
SIGINT під час очікування — код 0. Під час роботи watchdog lock (закриття з'єднання, heartbeat 5 с) при втраті
(рестарт БД, обрив) скасовує цикл, поточна задача лишається `RUNNING`, процес завершується з кодом 12 — так
другий воркер не може стартувати, поки перший ще ходить до біржі. Задачу потім знімає прострочення heartbeat.

`SIGTERM` / `SIGINT` повертають поточну задачу в `QUEUED` (очищають `started_at_ms` і `heartbeat_at_ms`).
Backfill ідемпотентний, тож повтор безпечний. Optuna продовжує той самий рядок: `experiment_id` лишається в `params`; перервана спроба не пишеться, потік довчає лише поточний фолд, і процес завершується після нього. `kill -9` прибирання не робить: рядок лишається `RUNNING`, lock
звільняється разом із сесією, і наступний старт ставить `FAILED`, щойно heartbeat стане старішим за 30 с.
Якщо під час зупинки БД недоступна, процес однаково завершується з кодом 0 і БД більше не опитує; задача, яку не
вдалося повернути в `QUEUED`, лишається `RUNNING` і так само стає `FAILED` за простроченим heartbeat.

Розклад (`default_schedule`, T5.8 2/3): воркер сам ставить `drift_check` доби `D`, щойно `now ≥ D + 1 год`.
Перевірка «задача доби вже є» дивиться рядок з тим самим `dedup_key` **за будь-якого статусу**: `FAILED` того дня
не повторюється (сповіщення WARNING `drift_check_failed`, наступна спроба — наступної доби).
Задача доби міряє лише дані до `D` (вікно `[D − 30 діб, D)`); модель, уже записана за цю добу, пропускається.
`UNMEASURABLE` (`schema_mismatch`, `no_gain`, `reference_rows`, `current_rows`, `artifact_error`) — рядок без
вердикту, серію порушень не обриває й не продовжує. Поки порушення тривають, кожна наступна перевірка знову ставить
`DRIFT` (і після ручного зняття). Сповіщення пише торговий процес (`app/notify/drift.py`), не воркер.

Коди `jobs.error` (текст винятку і DSN у рядок не пишуться):

| Код | Коли |
| --- | --- |
| `STALE_HEARTBEAT` | `RUNNING` без свіжого heartbeat |
| `UNKNOWN_KIND` | для `kind` немає обробника. З T6.18 `claim_next` таких задач не бере (лишаються `QUEUED`), тож код можливий лише в рядках, записаних старішим воркером |
| `BAD_PARAMS` | `params` — не JSON-об'єкт, або параметри `optuna_meta` не з контракту (`OptunaParamsError`) |
| `CANCELED` | `cancel_job` зняв `QUEUED`/`RUNNING`. Heartbeat бачить це за ≤ 5 с і знімає обробник: перервана спроба Optuna в журнал не пишеться (результату ніхто не бачив), потік навчання довчає лише поточний фолд; наступна спроба не починається |
| `BACKFILL_INCOMPLETE` | біржа відхилила частину символів свічок або деривативів; решту вже докачано (`result.failed_symbols`). Свічки: `candles_inserted`, `funding_inserted`. Деривативи: лічильники п'яти рядів |
| `HANDLER_ERROR` | інший виняток обробника (`result.error_type` — лише ім'я класу) |

Успіх: `progress = 1`, `result` — JSON-об'єкт з обробника або `null`, `error = null`, статус `DONE`.

Коди виходу (`worker.py`; ті самі числа, що в торгового процесу):

| Код | Константа | Значення |
| --- | --- | --- |
| 0 | `EXIT_OK` | зупинка за SIGTERM/SIGINT (зокрема під час очікування lock або коли БД у цей момент недоступна) |
| 1 | `EXIT_UNCAUGHT` | необроблений виняток, маскований `uncaught_exception` |
| 2 | — | зайві аргументи (argparse) |
| 10 | `EXIT_LOCK_HELD` | lock воркера тримає інший процес весь `LOCK_WAIT_S` — другий воркер не стартує |
| 11 | `EXIT_DB_UNAVAILABLE` | БД недоступна весь `LOCK_WAIT_S` або на першому проході черги |
| 12 | `EXIT_LOCK_LOST` | lock втрачено під час роботи; поточна задача лишається `RUNNING` до прострочення heartbeat |
| 14 | `EXIT_STOP_TIMEOUT` | цикл не зупинився за `BODY_STOP_TIMEOUT_MS` (5 с) після зовнішнього скасування — аварійний вихід |
| 15 | `EXIT_CONFIG_INVALID` | немає `POSTGRES_APP_PASSWORD` або права ролі `ctb_app` не ті (`db_role_unsafe`) |

Подія логів: `worker_starting`, `worker_ready` (`stale_failed`), `job_started`, `job_done`, `job_failed`,
`job_requeued`, `job_stale`, `shutdown_signal`, `worker_stop_timeout`, `worker_exit`, `worker_schedule_failed`;
drift (`drift.py`) — `drift_check_scheduled`, `drift_check_recorded`, `drift_check_breach` (warning),
`drift_check_paused` (critical), `drift_check_unmeasurable`, `drift_check_already_recorded`,
`drift_check_rule_only_skipped`, `drift_check_model_failed` (error); події lock —
`instance_lock_*` (`app/core/README.md`). Процес у `configure_logging` — `worker` (тека `logs/worker/`).

## Конфігурація

Резервні копії (`backup.py`) читають `BACKUP_DIR` і `BACKUP_ALLOW_SAME_DISK` (`app/core/README.md`), а також
`POSTGRES_*` (вхід — від власника БД, бо `ctb_app` не може створити БД для перевірки), `TELEGRAM_*` і `LOG_DIR`
(позначка успіху для торгового процесу: `LOG_DIR` у них має бути той самий). Сам воркер нових
змінних не має. Роль, пароль і адреса БД — ті самі, що в торгового процесу (`ctb_app`, `POSTGRES_APP_PASSWORD`). Очікування lock при
старті — `LOCK_WAIT_S` (спільна з торговим процесом, за замовчуванням 60). Частка IP —
`RATE_LIMIT_SHARE_WORKER_PCT` (за замовчуванням 30). Роль лімітера задає код (`ProcessRole.WORKER`), не `.env`.
`API_TOKEN` і ключі Bybit воркер не читає. Інтервали heartbeat, прострочення, опитування і nice — константи
модуля, не поля `Settings`.

## Тести

- `tests/jobs/test_worker.py` — пріоритет ОС, ключ lock воркера і коди виходу, відсутність ключів у коді, публічний mainnet і роль `WORKER`; збій БД на першому проході, під час роботи (пауза й повтор) і під час зупинки (вихід без повтору).
- `tests/jobs/test_worker_db.py` (`integration`) — два сеанси не беруть один рядок; прострочена `RUNNING`; backfill `DONE` / `BACKFILL_INCOMPLETE`; heartbeat і прогрес.
- `tests/ml/test_optuna_job.py` (`integration`) — черга `optuna_meta`, `CANCELED`, продовження і `HANDLER_ERROR` без історії. Навчання і скасування посеред навчання — `tests/ml/test_optuna_study.py` (`slow`, потрібен libomp).
- `tests/jobs/test_drift_db.py` (`integration`) — warning без паузи; три порушення поспіль ставлять `DRIFT` лише активним ботам моделі; PSI рівно 0.25 обриває серію; PSI вище 0.25, але не вище порогу фічі (p95 нуля), — не порушення; `UNMEASURABLE` серію не змінює; три `UNMEASURABLE` поспіль ставлять `DRIFT` (вимір між ними обнуляє лік) і знову після ручного зняття; `UNMEASURABLE` одразу після серії ≥ 3 тримає паузу; насичений поріг логується; повторна пауза після ручного зняття; `rule_only` пропускається; повтор і гонка запису не дублюють паузу; збій паузи не лишає рядка; обмеження й append-only `drift_checks`; одна задача на добу; завантажувач не читає даних від `day_ms`; хук розкладу переживає збій; наскрізний `measure_registered` на свічках з БД і справжньому артефакті meta.
- `tests/jobs/test_backup.py` — ротація (приклади й property-тест hypothesis), маніфест і його відмови, тека копій (не задана, немає, у репозиторії, той самий диск без прапорця і з ним), `dump` на фейкових знімку й утилітах (файли й права 0600, ротація лише після успіху, `.partial` прибирається, мало місця, порожній дамп, зменшення рядків, зайнята тека), `verify` (немає копії, зіпсований дамп — відмова до з'єднання з БД), `status` (вік 26 год, лише повні копії, час у майбутньому), Telegram (один раз на збій, збій доставки не змінює код, `status` мовчить). T5.21: архів `models/` і його збої (немає місця, `OSError`, теки немає, обрив між дампом і архівом) не гублять дампу; ротація повних і неповних копій в обох напрямках (приклади й hypothesis); позначка успіху.
- `tests/jobs/test_model_backup.py` — склад архіву (`.env`, зайві файли й посилання не потрапляють, права 0600, зниклий файл), звірка з рядками `models` для `meta`, `rule_only` і зміненого вмісту; процес копій не завантажує LightGBM.
- `tests/jobs/test_backup_watch.py` — межі віку, зіпсована позначка й позначка іншого `BACKUP_DIR`, де перевірка вимкнена, перша перевірка через 15 хв і повтор раз на 6 год, збій перевірки. Що смерть чи збій старту задачі не зупиняє торгівлі — `tests/test_main.py`.
- `tests/jobs/test_backup_db.py` (`integration`, потрібен `docker`) — справжні `pg_dump` → `pg_restore` у контейнері на власній БД-джерелі: кількості збігаються точно, рядки після знімка не потрапляють ні в дамп, ні в маніфест, розбіжність кількостей і зіпсований дамп — відмова з видаленою тимчасовою БД, під час дампу з'єднання копії тримають лише `ROW SHARE` і лише на `candles` та її чанках; T5.22 — стиснення під час дампу (рядки цілі, запис не чекає) і до знімка, зайнята таблиця, `ALTER TYPE` і `DROP TABLE` під час копії, чанк, створений між блокуванням і знімком, скасований дамп, обрив експортера за коду 0 від `pg_dump`, дамп без рядків чанка — відмова, у тимчасовій БД завдання вимкнено до `timescaledb_post_restore()`; у відновленій копії `ctb_app` пише ордери й свічки, але не журнали; зайве право ролі — відмова `app_role_rights_wrong`; копія до міграції 0023 — лише попередження. Модель `APPROVED` без файлів, зі зміненими метаданими чи з `models: null` — відмова `models_incomplete`; решта статусів і копія до T5.21 — попередження.
- `tests/jobs/test_worker_process.py` (`integration` + `slow`) — другий воркер не стартує (код 10, задачу не бере); SIGTERM під час очікування lock — код 0; втрата lock — код 12, задача `RUNNING`; `kill -9` лишає `RUNNING`, наступний старт бере lock і ставить `FAILED`; SIGTERM повертає задачу в `QUEUED`.

## Стан реалізації

| Задача | Статус | Що зроблено |
| --- | --- | --- |
| T0.4 | `[x]` | таблиця `jobs` |
| T1.8 | `[x]` | процес воркера (один на БД, lock `WORKER_LOCK_ID`), `backfill_candles`, прострочений heartbeat |
| T1.9 | `[x]` | той самий процес виконує `backfill_derivatives` (пріоритет 210, після свічок) |
| T2.26 | `[~]` | `backfill_order_flow` (пріоритет 220, з T6.18 — 270) і `enqueue order-flow`; не перезапускається вручну |
| T6.18 | `[~]` | частина 1/3: `writes_journal` і `job_actions`, `restart` відмовляє `optuna_meta` і невідомим видам; потік ордерів — пріоритет 270, «ще рано», спільна перевірка CLI і API |
| T2.10 | `[x]` | `optuna_meta` (пріоритет 300, після backfill), `cancel_job`, продовження тієї самої розбивки |
| T5.9 | `[x]` | резервні копії БД `python -m app.jobs.backup` (`backup.py`): `pg_dump` зі знімка з точними кількостями рядків, ротація 7+4, перевірка відновлення в тимчасову БД, Telegram про збої, launchd-агенти за розкладом |
| T5.21 | `[?]` | архів `models/` поруч із дампом (`model_backup.py`), звірка файлів моделей у `dump` і `verify`, warning `backup_stale` торгового процесу (`backup_watch.py`); рішення 0071 |
| T5.22 | `[?]` | копія без пропусків під час стиснення `candles` (`open_snapshot`), відмова `snapshot_changed`, `verify` не залежить від фонових завдань; рішення 0080 |
| T5.8 | `[x]` | `drift_check` (пріоритет 260) і хук розкладу воркера: щодня PSI топ-5 фіч, таблиця `drift_checks` (міграція 0017), пауза `DRIFT` на третьому порушенні поспіль; з 4/4 — поріг фічі `max(0.25, p95 нуля)` і пауза на третьому `UNMEASURABLE` поспіль |

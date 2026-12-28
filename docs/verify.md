# Перевірка наживо

Рецепт для скіла `verify`: локальний запуск на тестовій БД, без ключів біржі, Telegram і робочих даних.

## Межі

- Запускай **лише з worktree без файлу `.env`**. В основній теці застосунок підхопив би з нього ключі біржі, Telegram і
  heartbeat: змінні нижче перекривають лише БД, `HOST_ID`, порт і токен.
- Тестовий `HOST_ID` — `vf`. Live-режим, mainnet-ордери й бот, що відправляє ордери на Demo/Testnet, — ні (`AGENTS.md`).
- Робоча БД — порт 5432, тестова — 5433. Перед запуском перевір, що `POSTGRES_PORT=5433`.
- Служби й процеси власника не зупиняй. Порт зайнятий — візьми інший `API_PORT`.

## Новий worktree

Одразу після створення, з його кореня. Без `node_modules` перевірка перед завершенням (`ai_kit_gate.py`) падає з
`tsc: not found`, навіть якщо задача не чіпає фронтенд.

```bash
npm --prefix apps/web ci --prefer-offline
```

## Тести

```bash
scripts/test_backend.sh -q -n 4 -m "not slow"    # швидкий набір; без slow-фільтра — повний
npm --prefix apps/web run typecheck && npm --prefix apps/web test
```

Скрипт сам запускає тестову БД і дає кожному worktree окрему назву БД. Звичайний `uv run pytest` у worktree мовчки
пропускає тести з БД, бо пароля там немає.

## Запуск бекенду

З `apps/backend` свого worktree. `<n>` — номер задачі, щоб паралельні перевірки не ділили БД; порт теж свій.

```bash
export POSTGRES_PORT=5433 POSTGRES_USER=ctb POSTGRES_PASSWORD=ctb-test-only POSTGRES_DB=ctb_verify_<n>
export POSTGRES_APP_PASSWORD=ctb-test-only      # пароль ctb_app один на весь тестовий кластер: іншого не став
export HOST_ID=vf API_PORT=8010 API_TOKEN=verify-only-local-token-not-a-secret-0001
docker compose -f ../../docker-compose.test.yml up -d --wait --no-recreate
docker compose -f ../../docker-compose.test.yml exec -T timescaledb psql -h 127.0.0.1 -U ctb -d postgres -c "CREATE DATABASE $POSTGRES_DB"
docker compose -f ../../docker-compose.test.yml exec -T -e POSTGRES_APP_PASSWORD -e POSTGRES_DB timescaledb \
    sh -s <../../infra/db/init/02-app-role.sh   # роль застосунку: вхід і CONNECT до цієї БД
uv run alembic upgrade head
uv run python -m app          # у фоні
```

- **Готовність:** порт `API_PORT` слухає, у виводі є `api_starting`.
- **Журнал:** вивід процесу й `logs/backend/` у worktree.
- **Зупинка:** `SIGTERM` процесу, що слухає порт; останній рядок — `backend_exit` з `exit_code: 0`.
- **Прибирання:** `DROP DATABASE ctb_verify_<n>` тією самою командою `psql`. Контейнер лишай: ним можуть користуватися інші.
  Hook питає на `DROP DATABASE` дозволу, тому в `work` субагент БД не видаляє, а називає її у звіті; координатор
  видаляє такі БД однією командою наприкінці запуску.
- **Відкат міграції** вручну не перевіряй (`alembic downgrade` теж питає дозволу): його перевіряють тести `tests/db`.

## Веб-інтерфейс

`npm --prefix apps/web run dev` (або сервер `web` з `.claude/launch.json`) → `http://127.0.0.1:5173`. Порт фіксований,
тож одночасно веб перевіряє лише одна сесія. На вході — `API_PORT` і `API_TOKEN` з команд вище.

Без Telegram `GET /system/alerts` відповідає 503 `ALERTS_UNAVAILABLE`, а шапка показує «CRITICAL: не вдалося
перевірити». У цьому рецепті це очікувано.

## Сценарії

### API: старт і доступ

| Дія | Очікувано |
|---|---|
| `GET /system/health` з токеном | 200, `status: ok`, `instance_lock` і `database` — `true` |
| `GET /system/health` без токена | 401 |
| `GET /bots` на порожній БД | 200, `items: []` |

### Ключі біржі: допуск ботів

Передумова: акаунт `demo` з `allowed_host_id = vf`, `env_key_set = BYBIT_DEMO` і зупинений бот з моделлю
(`make_bot`, `make_mechanical_model` з `tests/db/factories.py`). Ключа в середовищі немає. Інший результат перевірки
записує `run_startup_key_checks` з окремого процесу з вигаданим ключем і `source_factory`, що повертає `ApiKeyInfo` без
мережі. Справжнього ключа сюди не давай: бекенд пішов би з ним на біржу.

| Дія | Очікувано |
|---|---|
| `GET /system/keys` після старту без ключа | `KEY_MISSING`, `reason: key_not_configured`, `trading_block: KEY_CHECK` |
| Записати результат ключа без `ContractTrade: Position`, `GET /system/keys` | `TRADE_PERMISSION_MISSING`, `reason: missing_trade_permission:ContractTrade.Position`, `trading_block: KEY_CHECK` |
| `POST /bots/{id}/start` за такого результату | 409 `COMMAND_REFUSED`, `reason: trading_blocked`, `block: KEY_CHECK`; бот лишається `STOPPED` |
| Те саме з ключем лише на читання (`read_only=True`) і незнайомим дозволом | `READ_ONLY`, `reason: read_only`, `warnings` з `unknown_permission:…`, `trading_block: KEY_CHECK`; старт — 409 |

### Роль застосунку в БД

Для негативних випадків з правами бери окрему БД: право `ctb_app` діє в межах БД, але атрибути й членство ролі спільні
для кластера, тож `ALTER ROLE` і `GRANT <роль> TO ctb_app` тут не виконуй. Зайве право після перевірки забери (`REVOKE`).

| Дія | Очікувано |
|---|---|
| БД на `0022` з рядками й стисненим чанком `candles` → `02-app-role.sh` → `alembic upgrade head` | `0023`, кількість рядків кожної таблиці та сама, чанк лишився стисненим |
| Старт `python -m app` і `python -m app.jobs.worker` | `db_role_ok` у лозі, `GET /system/health` — 200; у `pg_stat_activity` сесії цієї БД від `ctb_app` |
| Старт без `POSTGRES_APP_PASSWORD` | код 15, `reason: POSTGRES_APP_PASSWORD` |
| Старт із хибним паролем (`LOCK_WAIT_S=3`) | код 11, у лозі `InvalidPasswordError`, самого пароля немає |
| Від власника `GRANT DELETE ON audit_log TO ctb_app` або `GRANT TEMPORARY ON DATABASE <БД> TO PUBLIC`, старт бекенду й воркера | код 15, `db_role_unsafe` з назвою таблиці чи БД; бот не працює. Після `REVOKE` — знову `db_role_ok` |
| Новий volume: окремий compose-файл у тимчасовій теці (своя назва проєкту й порт, `tmpfs` замість volume, `infra/db/init` змонтовано), `COMPOSE_FILE=<файл> PGRO_PASSWORD=… bash scripts/check_db.sh` до і після міграцій | усі рядки `ok`; без `POSTGRES_APP_PASSWORD` ініціалізація завершується, а `check_db.sh` каже `ctb_app не входить` |
| Від `ctb_app`: `ALTER TABLE audit_log DISABLE TRIGGER ALL`, `SET session_replication_role = replica` | `must be owner of table audit_log`, `permission denied to set parameter` |

### Резервні копії

Команди з `apps/backend`, до змінних вище додай `COMPOSE_PROJECT_NAME=ctb-test` (**обов'язково**: інакше `pg_dump`
піде не в тестовий контейнер), `BACKUP_DIR=<тимчасова тека>` і `BACKUP_ALLOW_SAME_DISK=true`. У `models/` репозиторію
нічого не клади: теку для моделей підміняй у процесі (`backup.MODELS_DIR`).

| Дія | Очікувано |
|---|---|
| `python -m app.jobs.backup status` до першої копії | код 24, `count: 0` |
| `dump`, потім `status` | код 0; у теці `.dump`, `.json`, `.models.tar.gz` з правами 0600 і позначка `logs/backup/last-success-<БД>.json` |
| Модель `APPROVED` у БД і її файли, `dump`, `verify` | код 0, `restore_verified`, `model_count: 1` |
| Та сама модель без файлів, `dump`, `verify` | `dump` — код 0 і `backup_models_incomplete`, справна копія того дня лишається, позначка `last-success-…` не змінюється; `status` — код 24, `approved_missing: 1`; `verify` — код 22, `models_incomplete` |
| У рядку моделі записано іншу теку, ніж `models/` копії, `dump`, `verify` | попередження `backup_models_elsewhere` з цією текою, коди не змінюються |
| Копія з часом у майбутньому (маніфест і файли), `dump`, `verify`, `status` | її не видалено, `backup_from_future`; `verify` бере найновішу справжню; `status` — `from_future: 1` |
| Теки `models/` немає, `dump` | код 21, `backup_models_failed`; дамп і маніфест на місці |
| `dump`, а щойно експортовано знімок — `compress_chunk` старого чанка `candles` і INSERT у поточний та новий чанк; потім `verify` | INSERT не чекає, стиснення завершується після копії; обидва коди 0, кількість свічок — на момент знімка |
| `dump` і посеред нього: `pg_terminate_backend` експортера (`application_name = 'ctb-backup'`) / `ALTER COLUMN … TYPE` іншої таблиці | код 21, `snapshot_failed` чи `pg_dump_failed` / `snapshot_changed`; маніфестів стільки ж, `.partial` немає |
| `LOCK TABLE candles IN ACCESS EXCLUSIVE MODE` в іншій транзакції, `dump` | через 30 с код 21, `snapshot_failed`, `LockNotAvailableError` |
| `python -m app` з `BACKUP_DIR` без копій, зачекати 15 хв | один warning `backup_stale` (`never`), API і торговий процес працюють далі |

### Команда: колонки, що поступаються потоку ордерів

`uv run python -m app.ml.order_flow_columns` лише читає БД. Для другого рядка потрібні `exp-0005` і `exp-0010` з розбивкою
`build_split` (4h, горизонт 48, 2021-10-15 00:00 … 2026-11-06 08:00 UTC) і публічні свічки 1h 8 символів за вікно з
прогрівом (рішення 0060, розділ 3).

| Дія | Очікувано |
|---|---|
| Порожній журнал | код 13, `order_flow_columns_data_missing`, «експерименту exp-0005 у журналі немає» |
| Журнал і свічки є | код 0; вікно 2021-10-15 00:00 — 2022-10-07 00:00 UTC, 67 244 рядки, пари — як у рішенні 0060; у `experiment_trials` рядків не додалось |

### Стадія `order_flow`: прогалини потоку ордерів

Передумова: БД на `head` з десятьма експериментами (`create_experiment` з розбивкою, як вище, — потрібні `exp-0005` і
`exp-0010`) і синтетичними рядами 8 символів: свічки 1h з 2021-08-01 (SOL — з 2021-10-15) до кінця hold-out, funding кожні
8 годин, рядки `instruments` режиму `demo` з інтервалом 480, `order_flow_hourly` з 2021-08-21, де в 720–1518 годинах
2021 року і кількох пізніших сума угод менша за `volume`. Ринкових даних і мережі не треба. Стадія на синтетиці пише
спроби, тож лише в тимчасовій БД. `COV` — `python -m app.ml.order_flow_columns --coverage`, `STAGE` —
`python -m app.ml.research order-flow --trading-symbol BTC/USDT:USDT --report <файл>`.

| Дія | Очікувано |
|---|---|
| Прогалина `order_flow` на весь ряд кожного символу; `COV`, `STAGE` | обидві — код 18, «викидають N з N рядків», звіту немає, `experiments` і `experiment_trials` без змін |
| `run_order_flow_job` на цілих добах із джерелом, що падає на завантаженні | 0 завантажень; `gap_hours.volume_mismatch` — рівно закладені години, прогалина на весь ряд зникла |
| `COV` після звірки | код 0, «у межах»; у фолді 0 викинуто близько 22 % (SOL — менше), години з 2022 року — рівно закладені, прогалини hold-out не пораховано |
| `rpi_n_trades = 1` в одній годині 2022 року; `COV`, `STAGE` | код 18, «немає рядків годин або в них RPI-угоди», запису немає |
| Прогалина 25 годин у 2023 році, потім 24 | код 18 («25 год прогалин … межа 24»), потім код 0 |
| `STAGE` у межах | код 0, дві спроби, у звіті — таблиця викинутих рядків і застереження про `exp-0005`/`exp-0010`, у `experiments.params.order_flow_coverage` — ті самі числа; train фолду 0 — як у `COV` (далі фолди можуть бути довші, ніж у `exp-0005`) |
| `STAGE` ще раз | код 18, `repeated`, спроб не додалось |
| `UPDATE candles SET volume` однієї справної години 2023 року; `COV`, `STAGE` | обидві — код 18, `gaps_stale` з міткою цієї години, спроб не додалось; після `run_order_flow_job` `COV` — код 0 |
| Після етапу 1 `order-flow-optuna` на незмінених даних | не `inconsistent`: синтетика без сигналу дає `no_signal`, код 18 |
| Після етапу 1 змінити ще одну свічку й звірити прогалини; `order-flow-optuna` | код 18, `inconsistent`, `row_mask_sha256` і символ у тексті, спроб не додалось |
| Після етапу 1 нова прогалина `open_interest`; `_on_other_series` на рядах `load_research_inputs` | обидва експерименти етапу 1; без змін або зі зміненим `max_leverage` — порожньо. Командою не видно: без сигналу раніше спрацьовує `no_signal` |

### Інтервал funding у кеші інструментів

Передумова: БД на `0023` з рядками `instruments` режимів `demo` і `testnet` (свіжий `updated_at_ms`) і кількома закритими
свічками 1h для BTC та ETH. Біржа — лише публічні GET без ключів; для Testnet — `InstrumentCache` з `BybitAdapter` на
`PUBLIC_HOSTS[TESTNET]` в окремому скрипті.

| Дія | Очікувано |
|---|---|
| `alembic upgrade head` | рядки й `tick_size` ті самі, `updated_at_ms = 0`, `funding_interval_min` порожній |
| `_load_rows` (BTC — торговий, ETH — навчальний) до знімка | `OptunaDataError`: інтервал funding торгового символу невідомий |
| `refresh_if_due` на Testnet двічі | перший робить знімок, другий — `None`; символи не з 480 хв мають warning `instrument_funding_interval`, `entry_block` — `INSTRUMENT_FUNDING_INTERVAL`, `fetch_ticker` дає те саме значення |
| `funding_interval_min = NULL` у свіжому рядку, `refresh_if_due` | `None` (знімка немає), `entry_block` — `INSTRUMENT_FUNDING_INTERVAL` |
| Задача `refresh_instruments` і `python -m app.jobs.worker` | `DONE`, у `demo` є інтервали; `_load_rows` повертає дані |
| BTC у `demo` 240, потім 480 з ETH 240 | відмова з «кожні 240 хв»; потім дані є, для ETH — warning `research_funding_interval_unsupported` |
| `funding_interval_min = 0` | відмова CHECK `ck_instruments_funding_interval_min_positive` |

### Правила інструмента після відмови біржі

Передумова: акаунт `demo` (`allowed_host_id = vf`, `env_key_set = BYBIT_DEMO`) і бот `PAUSED` (`MANUAL`) з механічною
моделлю; ключа немає, бекенд читає правила публічним GET. Відмову записує скрипт поза репозиторієм: `rejected_exit` з
`tests/rules_rejected.py` (`host_id="vf"`, ордер іде у `FakeExchangeAdapter`). Пункти — `GET /system/attention`.

| Дія | Очікувано |
|---|---|
| Відмова `110007` | нового `instruments_refreshed` немає, пункту `INSTRUMENT_RULES_REJECTED` немає |
| Відмова `30208` | за кілька секунд `instrument_rules_rejected` і один `instruments_refreshed` (`filter_rejection`), `updated_at_ms` новіший за відмову |
| Одразу після знімка — `10001` і копія її події з `ts_ms` на 12 с пізніше | пункт `INSTRUMENT_RULES_REJECTED` є; наступний знімок — не раніше 30 с після попереднього, далі пункту немає |
| `SIGTERM` | `backend_exit` з кодом 0, `runtime_task_died` немає |

### Режими біржі не чекають один одного

Передумова: акаунти `demo` і `testnet` (`allowed_host_id = vf`, `env_key_set = BYBIT_DEMO` / `BYBIT_TESTNET`), у кожному
бот `STOPPED`; `BACKFILL_START_MS` — дві доби тому. Скрипт запуску поза репозиторієм підміняє
`BybitAdapter.fetch_instruments` режиму `testnet` на вічне очікування (IP-бан хоста) і запускає `app` через `runpy`.

| Дія | Очікувано |
|---|---|
| Старт без підміни | `instruments_refreshed` обох режимів і `market_data_synced` |
| Старт із підміною | `instruments_refreshed` з `mode: demo` і `market_data_synced` за кілька секунд; для `testnet` правил немає |
| `pg_terminate_backend` з'єднання, що тримає advisory lock знімка (`classid` = `_LOCK_NAMESPACE`), потім `SIGTERM` | `backend_exit` з кодом 0 за кілька секунд, `runtime_task_died` немає |

### Зупинка посеред перевірки ключа

Передумова — та сама, що в попередньому сценарії. Скрипт запуску поза репозиторієм підміняє
`app.exchange.accounts.credentials_for` (вигаданий ключ) і `app.trading.runtime.bybit_source_factory` (джерело без
мережі): приватних запитів до Bybit немає.

| Дія | Очікувано |
|---|---|
| Джерело висить, його закриття кидає виняток; `SIGTERM` | `backend_exit` з кодом 0 за кілька секунд; по одній перевірці на акаунт, `key_check_retry_scheduled` немає |
| Перша перевірка падає, друга вдала | `key_check_retry_scheduled`, далі `startup_key_check_done` з `retrying: false` |

### Emergency Stop: ціна IOC з котирування

Тимчасовий скрипт поза репозиторієм на своїй БД `ctb_verify_<n>`: протокол `EmergencyStop` з робочого коду, ордери й
позиції — `FakeExchangeAdapter` (на біржу нічого не йде), котирування — `BybitAdapter`. Позиція відкрита, `max_attempts`
market-закриттів відхилено. Для рядків «сирий рядок» відповідь біржі підставлено, для «справжнє котирування» — публічні
GET без ключів.

| Дія | Очікувано |
|---|---|
| `fetch_close_quote` BTC на mainnet і Testnet | обидві ціни є, `bid ≤ ask`; `fetch_ticker` теж працює |
| Символ Testnet лише з bid, лише з ask і без обох сторін | `None` саме для порожньої сторони; `fetch_ticker` — `MalformedResponse` |
| Знятий з торгів символ | обидва методи — `MalformedResponse` |
| LONG і SHORT, сирий рядок з `fundingRate = ""`, `nextFundingTime = ""` | один limit IOC, `COMPLETED`, `fetch_ticker` не викликано |
| LONG, справжнє котирування BTC з Testnet | один limit IOC за bid × 0,99 до `tickSize`, `COMPLETED` |
| LONG, `bid1Price = ""` | у тій самій спробі один market, `emergency_ioc_price_unavailable` (`warning`), `COMPLETED` (рішення 0083) |
| `RiskGate`, вхід із `fundingRate = ""`; той самий сигнал зі справним рядком | `RISK_ERROR`, `error_type: MalformedResponse`, ордера немає; потім допуск |

### Emergency Stop: IOC за межею ціни

Тимчасовий тест поза репозиторієм через `scripts/test_backend.sh -c <pyproject.toml> --rootdir <apps/backend> <файл>`:
протокол `EmergencyStop` зі справжнім часом і паузами, market і позиція — `FakeExchangeAdapter`, limit IOC — справжній
`BybitAdapter` із підставленою сирою відповіддю (`_open`, `_err` з `tests/exchange`). Мережі й ключів немає.
`max_attempts` market-закриттів відхилено.

| Дія | Очікувано |
|---|---|
| LONG, `retCode 110120`; SHORT, `retCode 110121` | один запит IOC, у БД `REJECTED` з цим кодом, market за 1–3 с, `COMPLETED`, позицій немає |
| LONG, `retCode 110118` (невизначений) | той самий IOC до 4 разів (`REJECTED`, `NOT_FOUND`), market приблизно за 34 с, `COMPLETED` |

### Модель недійсної спроби

Передумова: бекенд з тестовим `CONFIRM_TOKEN`. Скрипт поза репозиторієм (`PYTHONPATH=.` з `apps/backend`) вставляє моделі
через `tests/risk/gate_world.py`: `insert_model(status="APPROVED")` з ботом `demo` у `PAUSED`,
`insert_model(status="CANDIDATE", linked=True)` і `linked=False`; id спроби — `trial_of`. Боти не стартують.

| Дія | Очікувано |
|---|---|
| `POST /models/{candidate}/approve` без заголовків підтвердження | 403 `CONFIRMATION_REQUIRED` з фразою |
| Те саме для моделі `linked=False`, з правильним підтвердженням | 409 `validation_link_broken`, в `audit_log` рядка `model.approve` немає |
| `POST /models/trials/{id}/invalidate`, поки інше з'єднання тримає lock лінії (`_line_key`) | через ~5 с 409 `research_running`; позначки немає, рядок `trial.invalidate` в `audit_log` є |
| Те саме після звільнення lock, новий `Idempotency-Key` | 200, `stopped_models` і `stopped_bots` називають модель і бота; у журналі CRITICAL `model_trial_invalidated` |
| Ще раз | 409 `already_invalidated` |
| Позначити спробу `CANDIDATE`, потім approve | 409 `trial_invalidated`, рядка `model.approve` немає |
| `PUT /bots/{id}/pending-model` з моделлю недійсної спроби | 409 `trial_invalidated`; з моделлю `linked=False` без файлів — `model_not_tradable` |
| `GET /models/research` | дослідження позначених спроб — `REJECTED`, `ADMISSION`, `TRIAL_INVALIDATED`; незачеплене — `APPROVED`; `tradable_models` і `approved_models` без позначених |
| ML Studio → дослідження позначеної `CANDIDATE` | у моделей «недійсна спроба, не торгує», кнопки «Затвердити» немає |

### Веб: вхід

| Дія | Очікувано |
|---|---|
| Вхід із хибним токеном | лишається форма входу, «Неправильний токен API» |
| Вхід із правильним токеном | «Огляд», у шапці «Зв'язок є», «Ботів ще немає» |

### Веб: бекенд «висить»

Передумова: зупинений бот із моделлю на тимчасовій БД. На вкладці «Боти» обрати його, потім заморозити **свій**
бекенд перевірки (`kill -STOP <pid>`, далі `kill -CONT <pid>`): запити не відмовляють, а чекають на тайм-аут.

| Дія | Очікувано |
|---|---|
| Справний зв'язок | увімкнений лише «Старт» |
| Шапка стала «Немає зв'язку», картка ще без помилки | «Старт» вимкнений, «Пауза» й «Зупинити» увімкнені |
| `kill -CONT` | знову увімкнений лише «Старт» |

### Веб: «Потребує уваги»

Передумова: акаунт `demo` (`allowed_host_id = vf`), бот `PAUSED` з причиною `UNKNOWN_POSITION` і відкрита позиція
(`make_account`, `make_bot`, `position_values`). Рядки вставляє власник БД із `session_replication_role = 'replica'`.

| Дія | Очікувано |
|---|---|
| Позиція: `max_hold_bars = 3`, `opened_at_ms` — 5 годин тому | «Позицію мало бути закрито за часом», «Терміново»; з `opened_at_ms` цієї години пункту немає |
| Десять разів «Боти» → «Огляд» | лише «Завантаження…», потім пункти: «Свіжих даних немає» не з'являється |
| «Зняти» в пункті | пункт зникає одразу, без проміжного «Свіжих даних немає» |
| «Як перезапустити» в пункті «Звірку не підтверджено» | підказка: зупинити старий процес, потім запустити новий, окремо для служби; у пунктах без поради перезапустити її немає |
| Другий процес на тій самій БД, `LOCK_WAIT_S=3` | завершується з кодом 10, перший працює |
| `pending_model_version` і `bot_model_swaps` 10 годин тому, позиція `CLOSED` 6 годин тому, без сигналу або за сигналом до запиту | одразу після старту пункту немає; коли процес працює понад дві свічки — «Призначену модель досі не застосовано». Після `DELETE /bots/{id}/pending-model` пункту немає |
| Те саме, а позиція — за сигналом (`signal_id`) межі після запиту | пункт є одразу після старту процесу, і з відкритою, і зі щойно закритою; за сигналом до запиту й з відкритою позицією — немає |
| `SIGTERM` бекенду | «Не вдалося оновити…», «Усе гаразд» немає |

Дві свічки не чекають: тимчасовий запускач поза репозиторієм зсуває `started_ms` у `Scope` (`attention_sources.py`)
назад. «Усе гаразд» тут не буває (немає Telegram, колектора й ключів): його перевіряють підміною відповіді `fetch` у
браузері.

### Веб: небезпечні дії

Передумова: порожня тестова БД, бекенд з тестовим `CONFIRM_TOKEN` у середовищі (≥ 32 символи, не той, що
`API_TOKEN`), акаунт `demo`, створений `POST /system/accounts`. 503 у консолі — це `ALERTS_UNAVAILABLE`.

| Дія | Очікувано |
|---|---|
| «Emergency Stop» → «Зупинити акаунт», подвійний клік у вікні | один `POST …/emergency-stop` у лозі, один рядок `emergency_runs`, повідомлення «записано» |
| «Ризики»: заповнити порожні ліміти → «Зберегти ліміти» | «Версія 1» без вікна підтвердження |
| Збільшити плече → «Зберегти ліміти», фраза з вікна й хибний токен | вікно з фразою й назвою поля; «Підтвердження не прийнято», токен стерто, нового рядка `risk_config` немає |
| `SIGTERM` бекенду при відкритій вкладці | банер «Немає зв'язку», чипи «не вдалося перевірити», списки «можуть бути застарілими» |
| Тоді ж «■ Emergency Stop» → «Зупинити все» | вікно лишається з «Немає відповіді від бекенду», кнопка активна |

### Веб: зіпсовані ліміти ризику

Передумова та сама, у `demo` вже є ліміти. У **тестову** БД вставити чинну версію, яку не прочитати (`created_at_ms`
обов'язковий; `N` — наступний номер версії), і знімок капіталу, де досягнуто і просадки 10 %, і денного збитку 2 %:

```sql
INSERT INTO risk_config (account_id, version, params, loosening, created_at_ms)
VALUES ('<id>', N, '{"bogus":"SECRET-MARK"}', false, (extract(epoch from now())*1000)::bigint);
INSERT INTO equity_snapshots (account_id, ts_ms, equity, wallet_balance, unrealized_pnl, peak_equity, day_start_equity)
VALUES ('<id>', (extract(epoch from now())*1000)::bigint, 8800, 8800, 0, 10000, 9000);
```

| Дія | Очікувано |
|---|---|
| `GET /risk/accounts/<id>/config` | 409 `RISK_CONFIG_INVALID`, `details.version = N`, без `SECRET-MARK` |
| `PUT` із суворими значеннями без підтвердження | 403 `CONFIRMATION_REQUIRED`, `risk_previous_unreadable`, усі 14 полів; нової версії немає |
| `PUT` із хибним токеном | 403 `CONFIRMATION_INVALID`; нової версії немає |
| «Огляд» | пункт «Ліміти ризику зіпсовано» з кнопкою «Відкрити «Ризики»» |
| «Ризики» | банер «не прочитати», значення за замовчуванням, два порожні поля; просадка 12 % ≥ 10 % — попередження про `HALTED` і закриття позицій, а про паузу за денним збитком (2,22 % ≥ 2 %) не сказано |
| Там само змінити межу просадки на `0.15` | «межі не досягнуто» і рядок про паузу ботів до 00:00 UTC; повернути `0.10` |
| Заповнити порожні → «Зберегти ліміти», фраза й тестовий токен | «Збережено версію N+1», банера немає; у `audit_log` — `risk.config.loosen` з `unreadable_version = N` |
| Ще раз «Зберегти ліміти» без змін | «Ліміти вже такі, як у формі: чинна версія N+1, нового запису немає»; нової версії немає |
| Пошук `SECRET-MARK` у `logs/backend/` | немає |

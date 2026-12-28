# `apps/backend` — бекенд

Python 3.11+ (керується `uv`). Три процеси з одного коду: торговий `python -m app` (`app/__main__.py`), воркер
`python -m app.jobs.worker` і колектор `python -m app.data.collector` (ТЗ §6.4). Структура пакетів — ТЗ §3; кожен пакет `app/<модуль>/` має
власний `README.md` (шаблон — `docs/templates/backend-module-README.md`).

| Пакет | Відповідальність |
| --- | --- |
| [`api`](app/api/README.md) | REST + WebSocket локального API |
| [`exchange`](app/exchange/README.md) | `ExchangeAdapter`, Bybit, `FakeExchangeAdapter`, rate limiter |
| [`data`](app/data/README.md) | свічки, дані деривативів, колектор, прогалини, час |
| [`ml`](app/ml/README.md) | фічі, симулятор угоди, валідація, бектест, інференс |
| [`trading`](app/trading/README.md) | цикл бота, order manager, машина станів |
| [`risk`](app/risk/README.md) | модель витрат, розмір позиції, ліміти, `RiskGate` |
| [`protection`](app/protection/README.md) | Position Protection Manager |
| [`reconcile`](app/reconcile/README.md) | стартова й періодична звірка |
| [`jobs`](app/jobs/README.md) | воркер задач |
| [`notify`](app/notify/README.md) | сповіщення оператора (Telegram): центр, дедуплікація, повтори |
| [`core`](app/core/README.md) | конфіг, логування, годинник, основа БД, Telegram |

## Команди (з `apps/backend`)

```bash
uv sync                                           # залежності (створює/оновлює uv.lock — комітиться)
uv run pytest -q -n auto -m "not slow"            # швидкий набір для роботи (~3 хв на M1 Pro)
uv run pytest -q -n auto                          # повний набір зі slow, паралельно (~6 хв): перед комітом R2/R3
uv run pytest -q                                  # послідовний еталон (~20 хв; testnet/demo вимкнені за замовчуванням)
uv run pytest -q -m testnet                       # лише Testnet; публічні дані T1.3 ключів не потребують (приватні виклики — T3.x, ключі в .env); тест остаточності kline — ще й slow (до ~85 с), без нього: -m "testnet and not slow"
uv run pytest -q -m integration                   # схема БД, міграції, lock на ctb_test (потрібна docker compose БД)
uv run python -m app                              # торговий процес: lock + локальний API на 127.0.0.1:API_PORT
uv run python -m app.api.schema_export           # OpenAPI JSON на stdout без сервера і без .env (для npm run gen:api: типи і межі полів довідки)
uv run python -m app.jobs.worker                  # воркер задач (backfill, далі Optuna); без торгових ключів і без API_TOKEN
uv run python -m app.data.collector               # колектор ліквідацій і деривативів; без торгових ключів і без API_TOKEN
uv run python -m app.jobs.enqueue market-data     # поставити воркеру кеш інструментів і історію ринку (лише БД, без мережі)
uv run python -m app.jobs.enqueue order-flow      # потік ордерів з архіву угод Bybit (лише БД; виконує воркер, ≈ 12–17 год)
uv run python -m app.jobs.backup dump             # резервна копія БД і models/ у BACKUP_DIR (pg_dump у контейнері) + ротація 7+4
uv run python -m app.jobs.backup verify           # відновити найновішу копію в тимчасову БД і звірити кількості рядків
uv run python -m app.jobs.backup status           # кількість і вік копій, місце на диску (код 24 — копія старша 26 год)
uv run python -m app.keys confirm --account <назва> --reason "<що перевірено>"   # підтвердити ключ UNVERIFIABLE (лише з терміналу)
uv run pytest -q -m "testnet or demo" tests/exchange/test_key_check_network.py     # дозволи ключів Testnet і Demo (без ордерів)
uv run python -m app.ml.research iteration-one    # дослідницький прогін ітерації 1 на даних з БД; пише спроби в журнал, hold-out не відкриває
uv run python -m app.ml.research iteration-two --variant B   # ітерація 2 (пряме прогнозування) на фолдах ітерації 1 варіанта
uv run alembic upgrade head                       # міграції основної dev-БД (`-x db=test` — тестової)
uv run alembic revision --autogenerate --rev-id 0002 -m "коротко"   # нова міграція (TimescaleDB/тригери — дописати вручну)
uv run alembic check                              # моделі й міграції не розходяться
uv run ruff check . && uv run ruff format --check .
uv run mypy                                       # app/, tests/, migrations/env.py; strict для api/ exchange/ trading/ risk/ protection/ reconcile/ core/ notify/ і ml/artifacts, ml/decision
```

## Інструменти якості (`pyproject.toml`)

- **ruff:** E, W, F, I, UP, B, **S** (безпека), **DTZ** (naive datetime), BLE, **T20** (заборона `print`), C4, SIM, PT, ASYNC, RUF,
  **TID251** (заборона `time.time()`, `time.monotonic()`, `datetime.now()` тощо поза `app/core/clock.py`).
  RUF001–003 вимкнено, бо коментарі та рядки — українською. У `tests/` дозволено `assert` (S101); вигадані «секрети»
  (S105/S106) — лише в `tests/test_logging.py` і `tests/test_config.py`; у `migrations/versions/` дозволено довгі рядки (E501: SQL-тексти CHECK з моделей).
- **mypy:** `disallow_untyped_defs` для всього коду; повний набір прапорців `--strict` для торгового ядра, `core` і `api` (межа безпеки).
- **pytest:** маркери `unit` (ставиться автоматично), `integration`, `testnet`, `demo`, `slow`, `chaos`; `--strict-markers`.
  `testnet` і `demo` вимкнені через `addopts` і вмикаються лише явним `-m`. `slow` — тести від ~20 с (ML-допуск hold-out,
  дослідницький цикл, `direct` на 4h); їх немає у швидкому наборі, але вони обов'язкові перед комітом R2/R3.
- **Паралельний запуск (T0.11):** `pytest-xdist`, `-n auto`. Кожен воркер працює зі своєю БД
  `<POSTGRES_DB>_test_gw<N>` (створюється на льоту з `timescaledb`, міграції й блокування T0.8 — на ній; після прогону
  видаляється `tests/conftest.py::pytest_sessionfinish`; БД від перерваного прогону перевикористовується). Без `-n`
  тести йдуть на спільній `<POSTGRES_DB>_test`, тож послідовний і паралельний прогони не заважають одне одному.
  Прогони в різних worktree — через `scripts/test_backend.sh` (окрема БД `docker-compose.test.yml` на порту 5433, своя
  назва БД на worktree, без БД — помилка, а не skip): напряму вони ділили б ті самі `<POSTGRES_DB>_test_gw<N>`.
  Імена тестів мають бути однаковими в усіх процесах: параметри з випадковими значеннями задають явні `ids=` (інакше
  xdist падає з «Different tests were collected»). Перевірка, що паралельність не змінює результатів:
  `python3 scripts/compare_test_runs.py seq.xml par.xml` (JUnit-звіти `--junitxml`; потестове порівняння набору й
  результатів, код виходу 1 при розбіжності).
- **hypothesis** — для property-based тестів (округлення, sizing, машина станів).

## Торговий процес (`python -m app`)

```bash
uv run python -m app                              # торговий процес: lock → робота до SIGTERM/SIGINT (з apps/backend)
```

- Старт: `Settings` → `configure_logging(process="backend")` → перевірка `API_TOKEN` і `HOST_ID` (немає — код 15, до БД) →
  single-instance lock (`app/core/instance_lock.py`, деталі — [`app/core/README.md`](app/core/README.md)) → робота під
  watchdog-ом lock → звільнення lock. Робота — локальний API (`app/api/server.py`, деталі —
  [`app/api/README.md`](app/api/README.md)): uvicorn лише на `127.0.0.1:API_PORT`, bearer-токен, перевірка
  `Host`/`Origin`, CORS, `Idempotency-Key`, групи `/system` (health, keys, accounts, reconcile, alerts), `/risk`, `/data`, `/models`, `/jobs`, `/bots`, `/positions`, `/orders` (T6.1; схема — `GET /openapi.json`); паралельно з API — перевірка
  дозволів ключів акаунтів цього комп'ютера (`app/exchange/accounts.py`, ТЗ §14; деталі —
  [`app/exchange/README.md`](app/exchange/README.md), «Ключі й акаунти») (> Заплановано: цикли ботів — етап 5).
- Перевірка, що API живий (токен через stdin, а не в аргументах — інакше його видно в `ps`):
  `printf 'Authorization: Bearer %s\n' "$API_TOKEN" | curl -H @- http://127.0.0.1:8000/system/health`.
- Другий екземпляр на тій самій БД не стартує: `LOCK_WAIT_S` (60 с) повторює спроби, потім пише в лог власника lock
  (`instance_lock_held_by_other`: pid сесії, pid процесу ОС, час старту) і завершується.
- Прапорець перехоплення lock (`--force-takeover`) — **лише людиною** з інтерактивного терміналу (stdin і stderr — TTY),
  після перевірки, що старий процес не працює: показує власника, чекає введення `TAKEOVER` до 120 с (мовчання,
  інша відповідь чи помилка читання — відмова), перевіряє, що власник не змінився, пише `audit_log`, завершує
  сесію-власника. Без TTY — відмова ще до підключення до БД. Ніколи не додавайте його в конфіг служби
  (launchd/systemd, T5.10): кожен перезапуск вбивав би робочий екземпляр. Агентам запуск із цим прапорцем заборонено (hook).
- Коди виходу (`app/__main__.py`):

| Код | Константа | Значення |
| --- | --- | --- |
| 0 | `EXIT_OK` | завершення за SIGTERM/SIGINT, lock звільнено |
| 1 | `EXIT_UNCAUGHT` | необроблений виняток під час роботи (зокрема сервер API зупинився без сигналу) — записується маскованим `uncaught_exception` (CRITICAL, `errors.log`) до зняття хендлерів. Помилка конфігу (`Settings()` до налаштування логера) — стандартний traceback pydantic без введених значень (`hide_input_in_errors`) |
| 2 | — | неправильні аргументи (argparse; скорочення прапорців вимкнено) |
| 10 | `EXIT_LOCK_HELD` | lock тримає інший процес весь `LOCK_WAIT_S` |
| 11 | `EXIT_DB_UNAVAILABLE` | БД недоступна весь `LOCK_WAIT_S` |
| 12 | `EXIT_LOCK_LOST` | lock втрачено під час роботи (рестарт БД, обрив, перехоплення) — fail-closed; новий старт іде через звірку. Зокрема аварійний вихід (`os._exit`), якщо після втрати робота не зупинилась за 5 с |
| 13 | `EXIT_TAKEOVER_REFUSED` | перехоплення не підтверджено (вкл. мовчання 120 с), власник змінився, немає TTY або не записано `audit_log` |
| 14 | `EXIT_STOP_TIMEOUT` | після SIGTERM/SIGINT робота не зупинилась за 5 с — аварійний вихід (`os._exit`) |
| 15 | `EXIT_CONFIG_INVALID` | не задано `API_TOKEN` або `HOST_ID` — процес не стартує (до підключення до БД і перевірки TTY) |
| 16 | `EXIT_API_BIND_FAILED` | `127.0.0.1:API_PORT` зайнятий або недоступний (`api_bind_failed`) — lock звільнено |

## Воркер задач (`python -m app.jobs.worker`)

```bash
uv run python -m app.jobs.worker                  # черга jobs до SIGTERM/SIGINT (з apps/backend)
```

- Старт: `Settings` → `configure_logging(process="worker")` → знижений пріоритет ОС → single-instance lock воркера
  (`WORKER_LOCK_ID`, до `LOCK_WAIT_S`) → публічний адаптер Bybit (mainnet, роль rate limiter `WORKER`) → цикл черги
  під watchdog-ом lock. `API_TOKEN` не потрібен. На одній БД працює лише один воркер: частка rate limit розрахована
  на один процес (`docs/decisions/0008-single-worker.md`). Деталі черги, lock і кодів `jobs.error` —
  [`app/jobs/README.md`](app/jobs/README.md).
- Логи — `logs/worker/`.
- Коди виходу (`app/jobs/worker.py`, ті самі числа, що в торгового процесу):

| Код | Константа | Значення |
| --- | --- | --- |
| 0 | `EXIT_OK` | зупинка за SIGTERM/SIGINT (зокрема під час очікування lock); поточна задача повертається в `QUEUED` (БД недоступна — процес однаково виходить, задача лишається `RUNNING` до прострочення heartbeat) |
| 1 | `EXIT_UNCAUGHT` | необроблений виняток — маскований `uncaught_exception` |
| 2 | — | зайві аргументи (argparse) |
| 10 | `EXIT_LOCK_HELD` | уже працює інший воркер на тій самій БД (весь `LOCK_WAIT_S`) — лог `instance_lock_held_by_other` показує його pid |
| 11 | `EXIT_DB_UNAVAILABLE` | БД недоступна весь `LOCK_WAIT_S` або на першому проході черги |
| 12 | `EXIT_LOCK_LOST` | lock втрачено під час роботи (рестарт БД, обрив); задача лишається `RUNNING` до прострочення heartbeat |
| 14 | `EXIT_STOP_TIMEOUT` | цикл не зупинився за 5 с після зовнішнього скасування — аварійний вихід |
| 15 | `EXIT_CONFIG_INVALID` | не задано `POSTGRES_APP_PASSWORD` або права ролі `ctb_app` не ті (`db_role_unsafe`) |

- Тести процесу: `tests/jobs/test_worker_process.py` (маркери `integration` + `slow`: другий воркер не стартує —
  код 10; SIGTERM під час очікування lock — код 0; втрата lock — код 12; `kill -9` лишає `RUNNING` до наступного
  старту; SIGTERM — код 0 і `QUEUED`).

## Колектор ліквідацій (`python -m app.data.collector`)

```bash
uv run python -m app.data.collector               # публічний WS ліквідацій до SIGTERM/SIGINT (з apps/backend)
```

- Старт: `Settings` → `configure_logging(process="collector")` → single-instance lock колектора
  (`COLLECTOR_LOCK_ID` = 3, до `LOCK_WAIT_S`) → `RateLimiter` з роллю `COLLECTOR` → під watchdog-ом lock разом:
  `ClockGuard` (`fetch_time` публічним REST mainnet через цей лімітер, ТЗ §4.3), підписка на `allLiquidation`
  для `research_symbols` (публічний mainnet WS, окремий запит на символ, без ключів) і хвіст деривативів
  `DerivativesSync` раз на `BACKFILL_INTERVAL_S` (довшу за 168 год історію ставить воркеру задачею). Години не
  закриваються і деривативи не качаються, поки годинник не перевірено. Запис у БД — окрема задача з паузою після
  помилок. `API_TOKEN` не потрібен. Пріоритет ОС не знижується. Деталі агрегації — [`app/data/README.md`](app/data/README.md)
  і [`docs/data/liquidations.md`](../../docs/data/liquidations.md).
- Логи — `logs/collector/`.
- Коди виходу (`app/data/collector.py`):

| Код | Константа | Значення |
| --- | --- | --- |
| 0 | `EXIT_OK` | зупинка за SIGTERM/SIGINT одразу, зокрема під час очікування lock, з'єднання чи кадру тихого потоку |
| 1 | `EXIT_UNCAUGHT` | необроблений виняток — маскований `uncaught_exception` |
| 2 | — | зайві аргументи (argparse) |
| 10 | `EXIT_LOCK_HELD` | уже працює інший колектор на тій самій БД (весь `LOCK_WAIT_S`) |
| 11 | `EXIT_DB_UNAVAILABLE` | БД недоступна весь `LOCK_WAIT_S` |
| 12 | `EXIT_LOCK_LOST` | lock втрачено під час роботи |
| 14 | `EXIT_STOP_TIMEOUT` | цикл не зупинився за 5 с після зовнішнього скасування — аварійний вихід (втрата lock — код 12) |
| 15 | `EXIT_CONFIG_INVALID` | не задано `POSTGRES_APP_PASSWORD` (`collector_db_not_configured`) або права ролі `ctb_app` не ті (`db_role_unsafe`) |

- Тести: `tests/exchange/test_liquidation_messages.py`, `tests/data/test_collector_derivatives.py` (розклад
  деривативів, годинник, збій, зупинка, запис хвоста в тестову БД), `tests/data/test_liquidations.py` (агрегація записаного кадру,
  запас 1 с на межах години, довіра до годинника і стрибок, відхилений символ, таймаут підписки, stale, реконект з
  backoff, БД недоступна чи зависла, зупинка за `stop` у тихому потоці й під час з'єднання, прогалини на тестовій БД).

## Команди `python -m app.jobs.enqueue`, `python -m app.ml.research`, `python -m app.ml.recheck`, `python -m app.ml.mechanical` і `python -m app.ml.slippage_calibration`

Короткі команди без lock процесу; логи — `logs/enqueue/`, `logs/research/`, `logs/recheck/`, `logs/mechanical/` і
`logs/slippage_calibration/` (окремі `process`, бо ротація не для кількох процесів).

- `python -m app.jobs.enqueue market-data` (T1.11, рішення 0023) — лише БД: ставить `refresh_instruments`,
  `backfill_candles` і `backfill_derivatives` (повтор повертає активні задачі або докачує нове). Коди: 0 — у черзі;
  1 — необроблений виняток; 2 — аргументи; 11 — БД недоступна; 15 — немає `POSTGRES_APP_PASSWORD`.
- `python -m app.jobs.enqueue order-flow [--from YYYY-MM-DD] [--to YYYY-MM-DD] [--symbol S ...]` (T2.26, рішення
  0060) — лише БД: ставить одну задачу `backfill_order_flow` (архів угод Bybit → `order_flow_hourly`, лише
  дослідження); без аргументів — `RESEARCH_SYMBOLS` від `ORDER_FLOW_START_MS` до вчора. Повний прохід — ≈ 12–17 годин
  (`docs/runbooks/getting-started.md`, розділ 5А, крок 7). Коди ті самі; невірні дати, символ поза налаштуваннями,
  `--from` раніше `ORDER_FLOW_START_MS` чи `--to` пізніше вчора — 2 до БД (та сама перевірка, що в
  `POST /data/order-flow`, T6.18).
- `python -m app.ml.research iteration-one [--variant baseline|A|B|C]` (T2.14, T2.19, рішення 0025) — завантаження
  з БД, нова розбивка (запечатаний hold-out лінії), `run_iteration_one`, звіт
  у `docs/research/`. Advisory lock `RESEARCH_LOCK_ID` = 4 (один прогін на БД). Коди: 0 — прогін завершено
  (незалежно від вердикту G1); 1; 2; 10 — інший прогін працює; 11 — БД недоступна; 12 — lock прогону втрачено до
  кінця (звіт з попередженням); 13 — даних бракує; 14 — розбивку відхилено (hold-out лінії вже зафіксований
  попереднім прогоном, а нове вікно даних дає інший — T2.17); 15 — конфіг.
- `python -m app.ml.research iteration-two [--variant B]` (T2.20) — лише варіант, обраний після ітерації 1
  (рішення 0025); ті самі дані й розбивка, що в ітерації 1 варіанта; звіт ітерації 1 відновлюється з журналу
  (`iteration_one_from_journal`: ті самі фолди, таргет, витрати, символи й seed), далі `run_iteration_two` (одна
  спроба `direct`; повтор на тих самих фолдах — відмова), звіт `docs/research/<дата>-iteration-two-…md`. Коди — як
  вище, і 16 — ітерацію 2 не запущено (причина `kind` і підказка — у лозі `research_iteration_two_refused`); відмова —
  до будь-якого запису.
- Обидві команди приймають `--trading-symbol` (рішення 0026): дослідницька лінія з `LINE_VARIANTS` (BTC — варіанти
  baseline/A/B/C, ETH — лише B; без прапорця — `TRADING_SYMBOL`). Нова лінія бере запечатаний відрізок уже
  існуючих (`program_sealed_holdout`); N для DSR — усі спроби журналу (`journal_trial_count`). Недозволений лінії
  варіант — код 2 до підключення до БД.
- `python -m app.keys confirm --account <назва> --reason "<текст 10–500 символів>"` (T3.6, рішення 0032) — лише
  БД, без мережі й без lock: людина підтверджує, що в ключа з результатом `UNVERIFIABLE` немає права виводу. Лише
  з TTY; показує стан ключа й чекає введення назви акаунта до 120 с; запис `audit_log`
  (`keys.unverifiable_confirmed`, `actor = cli`, `target` = відбиток ключа, набору дозволів і ознаки «лише читання»;
  без переліку дозволів від біржі — одноразове, до перезапуску). Ключ, про який біржа повідомила «лише читання», не
  підтверджується (T3.13). Логи — `logs/keys/`. Коди: 0 —
  підтверджено або вже було; 1; 2 — аргументи; 15 — конфіг / немає `HOST_ID`; 20 — стан не дозволяє (не
  `UNVERIFIABLE`, ключ лише на читання, чужий комп'ютер, інший ключ у `.env`, стан змінився під час відповіді, акаунта немає); 21 — людина
  не підтвердила; 22 — немає TTY. Агентам запуск заборонено hook-ом (`.claude/hooks/guard.py`).
- `python -m app.ml.slippage_calibration [--model-version V ...] [--json]` (T5.8 3/4, рішення 0049 п. 9) — лише
  читання БД: звіт фактичного slippage (`decision_log` `SLIPPAGE`) за ногами проти `cost_model` моделі й рекомендація
  `cost_model` для наступного навчання (лише з Demo і Live, лише в бік більших витрат); затверджена модель не
  змінюється. Без `--model-version` — усі моделі з рядками. Коди: 0 — звіти надруковано (або рядків немає); 1 —
  необроблений виняток; 2 — аргументи; 11 — БД недоступна; 13 — хоча б одну модель не відкалібрувати (немає моделі
  чи `cost_model` не читається; звіти решти надруковано, причина — у лозі `slippage_calibration_model_refused`);
  15 — немає `POSTGRES_APP_PASSWORD`.
- `python -m app.ml.recheck --trial-id <id>` (T2.12, рішення 0074) — перерахувати спробу журналу з даних БД до
  hold-out тим самим кодом і порівняти точно. З'єднання лише для читання, нічого не пише, N не росте, hold-out не
  відкриває; інших параметрів немає. Незбіг називає поля й імовірну причину без чисел. Триває стільки, скільки навчання
  спроби (хвилини). Коди: 0 — збіг; 1 — необроблений виняток; 2 — аргументи; 11 — БД недоступна; 15 — конфіг / немає
  `POSTGRES_APP_PASSWORD`; 20 — незбіг; 21 — перерахувати не можна (спроби немає, тип не підтримується, бракує
  даних, інтервал funding торгового символу не 8 год або невідомий, розрахунок упав; код причини — у лозі `recheck_refused`).
- `python -m app.ml.mechanical create --strategy ema_cross|breakout --symbol <символ>` (T5.18, рішення 0065) — механічний
  артефакт для Demo/Testnet: каталог у `models/` і рядок `models` зі статусом `MECHANICAL`. Лише БД, без мережі й
  ключів. Друкує версію. Символ — лише `TRADING_SYMBOL` чи з `RESEARCH_SYMBOLS`. Коди: 0 — створено; 1 — необроблений
  виняток; 2 — аргументи чи символ; 11 — БД недоступна; 15 — конфіг / немає `POSTGRES_APP_PASSWORD`; 19 — відмова
  (незакомічений код, запис артефакту не вдався).
- Автозапуск служб (T1.12, T5.10, ТЗ §12.1, §12.1.1, рішення 0051; інструкція —
  [`docs/runbooks/autostart.md`](../../docs/runbooks/autostart.md)): перезапуск лише після ненульового коду (раз на
  30 с, зокрема код 15), без перехоплення lock, торговий процес — окремою командою.
  - macOS — launchd-агенти `scripts/macos/launch_agents.sh install|uninstall` (колектор, воркер),
    `install-backend|uninstall-backend` (`python -m app`), `status`; `caffeinate -i -s`.
  - Windows + WSL2 — user-служби systemd `scripts/wsl/systemd_units.sh` з тими самими командами (linger) і задача
    Task Scheduler `scripts/windows/register-wsl-autostart.ps1`, що тримає WSL запущеним.

## Резервні копії БД (`python -m app.jobs.backup`)

T5.9, ТЗ §12.2; модуль — `app/jobs/backup.py` (опис — [`app/jobs/README.md`](app/jobs/README.md)), процедури —
[`docs/runbooks/backup-restore.md`](../../docs/runbooks/backup-restore.md). Без lock процесу; один запуск на теку
копій (`flock` файла `.lock`). Логи — `logs/backup/`.

- `dump` — `pg_dump --format=custom` у контейнері (`docker compose exec -T timescaledb`) зі знімка, експортованого
  `pg_export_snapshot()`; маніфест з точними кількостями рядків того самого знімка; архів `models/` поруч
  (рішення [0071](../../docs/decisions/0071-backup-models-and-staleness.md)); ротація 7 щоденних + 4 тижневі. Стиснення
  `candles` чекає кінця копії, а таблиця, перезаписана тим часом, — невдала копія
  (рішення [0080](../../docs/decisions/0080-backup-vs-compression.md)).
- `verify [--file ШЛЯХ]` — sha256 дампу й архіву, версія TimescaleDB, відновлення в `<POSTGRES_DB>_restore_check`
  (`timescaledb_pre_restore` → `pg_restore --exit-on-error` → вимкнення фонових завдань → `timescaledb_post_restore`), звірка кількостей рядків
  кожної таблиці, прав ролі `ctb_app` і файлів моделей `APPROVED`; тимчасова БД видаляється завжди.
- `status` — копії, вік найновішої повної (архів `models/` з файлами кожної моделі `APPROVED`), місце на диску.
- Невдалі `dump`/`verify`, дамп без `models/`, збій ротації, брак файлів моделі `APPROVED`, зменшення свічок чи ордерів і вдалий
  `verify` — одне повідомлення в Telegram (якщо `TELEGRAM_*` задані), без повторів.
- Торговий процес (`python -m app`) попереджає `backup_stale`, якщо повної копії немає понад 26 год (T5.21).
- Коди: 0 — успіх; 1 — необроблений виняток; 2 — аргументи; 11 — БД недоступна; 15 — конфіг (немає
  `POSTGRES_PASSWORD` чи `BACKUP_DIR`, непідтримувана назва БД); 20 — тека копій непридатна (немає, у репозиторії,
  той самий диск без `BACKUP_ALLOW_SAME_DISK`, мало місця, зайнята іншим запуском); 21 — копія не вдалась
  або дамп є, а `models/` чи ротація — ні; 22 — перевірка не пройшла; 23 — немає копії; 24 — `status`: повної копії не
  з майбутнього немає, вона старша за 26 год або в найновішій бракує файлів моделі `APPROVED`. Помилка диска посеред
  команди (`backup_io_failed`) — 21 для `dump`, 22 для `verify`, 20 для `status`.
- Розклад на macOS — `scripts/macos/launch_agents.sh install-backup` (`dump` щодня о 04:20, `verify` 1-го числа
  о 05:20, місцевий час); на Windows/WSL2 — таймери systemd `scripts/wsl/systemd_units.sh install-backup` (T5.10).

## Конфігурація

`app/core/config.py` читає `.env` з **кореня репозиторію**. Усі змінні описані в `/.env.example`
(тест `tests/test_env_example.py` перевіряє відповідність в обидва боки).

## База даних

- Моделі — `app/<модуль>/models.py` (перелік — `app.core.db.MODEL_MODULES`), спільна основа — `app/core/db.py`;
  таблиці описані в README модулів і ТЗ §15. Інваріанти (унікальність ордерів, fills, сигналів, активного бота на
  символ тощо) тримає сама БД: `UNIQUE`, `CHECK`, складені FK, часткові індекси, тригери append-only.
- Міграції — `migrations/` (Alembic, async asyncpg). Закомічену міграцію не редагувати — лише нова (hook блокує).
  Offline-режим (`--sql`) не підтримується.
- Тригери міграції 0001: append-only журнали, незмінність ордерів і ботів (`ctb_orders_guard`, `ctb_bots_guard`),
  підтвердження небезпечних дій записом `audit_log` (`ctb_require_confirmed_audit`) — деталі в README модулів.
- Дві ролі (T0.14, рішення 0069): процеси й CLI входять як `ctb_app` (`Settings.database_url()`), міграції й резервні
  копії — як власник `POSTGRES_USER` (`owner_database_url()`). `ctb_app` не має `DELETE`, не змінює журналів і не
  вимикає тригерів; процес на старті перевіряє це сам і із зайвим правом не стартує (`app/core/db_role.py`).
- Single-instance lock: `tests/db/test_instance_lock_db.py` (реальні сесії, перехоплення з `audit_log`) і
  `tests/db/test_instance_lock_process.py` (маркери `integration` + `slow`: реальні процеси `python -m app` — другий
  не стартує, `kill -9` звільняє lock, SIGTERM — код 0, зокрема під час очікування зайнятого lock).
- Integration-тести (`tests/db/`, маркер `integration`) працюють лише з `<POSTGRES_DB>_test`: на старті сесії
  `downgrade base` → `upgrade head` під міжпроцесним блокуванням файла `ctb-test-db-<БД>.lock` у тимчасовій теці ОС
  (другий одночасний прогін pytest чекає, а не зносить схему першому, T0.8; під xdist — на БД свого воркера, T0.11), кожен тест — у транзакції з rollback;
  фабрики рядків — `tests/db/factories.py`. Фікстури `migrated_db` і `conn` — роль `ctb_app`, як у роботі; `owner_db`,
  `owner_conn` і `owner_begin` — власник: міграції, прибирання, тести самих тригерів. Без БД — skip з причиною,
  `CTB_REQUIRE_DB=1` перетворює skip на помилку. БД є, а роль `ctb_app` не налаштована — завжди помилка. Async-тести — `pytest-asyncio` (strict, `@pytest.mark.asyncio`).

## Логи і час

- Кожен процес на старті викликає `configure_logging(settings, process=...)` (`app/core/logging.py`): JSON-рядки
  у `<LOG_DIR>/<process>/` — `app.log` (усе), `trading.log` (торгові рішення), `orders.log` (ордери),
  `errors.log` (ERROR+ з будь-якого логера), з ротацією за розміром (`LOG_MAX_BYTES`, `LOG_BACKUP_COUNT`).
  Секрети маскуються в усіх записах, включно з винятками та логами сторонніх бібліотек — деталі в
  [`app/core/README.md`](app/core/README.md).
- Час — лише через `app.core.clock` (`now_ms()`, `monotonic_ms()`), UTC у мілісекундах. У тестах autouse-фікстура
  `fake_clock` (`tests/conftest.py`) підміняє годинник на `FakeClock`; реальний час — лише явним `SystemClock()`.

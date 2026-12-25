# Crypto Trading Bot & ML Analytics

Особистий локальний бот для Bybit USDT-perpetual (API v5) з ML-сигналами, жорстким Risk Engine і безпечною
поведінкою при збоях. Некомерційний проєкт, запуск лише локально (Windows + WSL2 і macOS).

- ТЗ: [`AppInfo.md`](AppInfo.md)
- Інструкції для AI-агентів та інваріанти: [`AGENTS.md`](AGENTS.md)
- План робіт: Linear, проєкт TradingBot (епіки й статуси, [рішення 0063](docs/decisions/0063-linear-main-plan.md)); індекс карток задач: [`docs/ai/TASKS.md`](docs/ai/TASKS.md), налаштування AI-інструментів: [`docs/ai/AI_SETUP.md`](docs/ai/AI_SETUP.md)
- Рішення та відхилення від ТЗ: [`docs/decisions/`](docs/decisions/)
- Перший запуск: [`docs/runbooks/getting-started.md`](docs/runbooks/getting-started.md)
- Автозапуск після перезавантаження (macOS, Windows + WSL2, нативна Ubuntu): [`docs/runbooks/autostart.md`](docs/runbooks/autostart.md)
- Віддалений доступ до ПК бота з ноутбука (Tailscale, SSH, RDP через тунель): [`docs/runbooks/remote-access.md`](docs/runbooks/remote-access.md)

## Структура

```text
apps/backend/   Python-бекенд (FastAPI, воркер, колектор) — див. apps/backend/README.md
apps/web/       React + Vite + TypeScript — див. apps/web/README.md
models/         артефакти моделей (у git не потрапляють)
docs/           план, рішення, інструкції запуску (runbooks), шаблони
scripts/        службові скрипти (синхронізація правил AI, перевірка секретів, перевірка БД, автозапуск:
                macos/ — launchd, wsl/ — systemd, windows/ — Task Scheduler)
infra/db/init/  init-скрипти TimescaleDB (read-only роль, тестова БД)
infra/macos/, infra/linux/systemd/  шаблони служб автозапуску (заповнюють скрипти scripts/macos, scripts/wsl)
docker-compose.yml  TimescaleDB (лише 127.0.0.1:5432)
```

## Перший запуск

Покроково — **[`docs/runbooks/getting-started.md`](docs/runbooks/getting-started.md)**: що встановити, які змінні
`.env` заповнити (обов'язкові: `POSTGRES_PASSWORD`, `POSTGRES_READONLY_PASSWORD`, `POSTGRES_APP_PASSWORD`, `API_TOKEN`), запуск БД, міграцій,
торгового процесу й перевірка API, типові помилки.

## Щоденні команди

```bash
# бекенд (з apps/backend)
uv run pytest -q -n auto -m "not slow"            # швидкий набір (~3 хв); повний — `uv run pytest -q -n auto` (~6 хв); послідовний еталон — `uv run pytest -q`
uv run ruff check . && uv run ruff format --check . && uv run mypy
uv run python -m app                              # торговий процес + API на 127.0.0.1:8000 (другий екземпляр на тій самій БД не стартує; коди виходу — apps/backend/README.md)
uv run python -m app.jobs.worker                  # воркер задач (backfill); коди виходу — apps/backend/README.md
uv run python -m app.data.collector               # колектор ліквідацій і хвоста деривативів; коди виходу — apps/backend/README.md
uv run python -m app.jobs.enqueue market-data     # поставити воркеру історію ринку і кеш інструментів (лише БД)
uv run python -m app.jobs.enqueue order-flow      # поставити воркеру потік ордерів з архіву угод Bybit (дослідження, ≈ 12–17 год)
uv run python -m app.keys confirm --account <назва> --reason "<що перевірено>"   # підтвердити ключ UNVERIFIABLE (лише з терміналу)
uv run python -m app.ml.research iteration-one    # ітерація 1 на даних з БД → звіт у docs/research/ (пише спроби в журнал)
uv run python -m app.ml.research iteration-two --variant B   # ітерація 2 (пряме прогнозування) на фолдах ітерації 1 варіанта
uv run python -m app.ml.recheck --trial-id 17     # перерахувати спробу журналу з даних БД і порівняти точно (лише читання; рішення 0074)
uv run python -m app.ml.mechanical create --strategy ema_cross --symbol BTC/USDT:USDT   # механічний артефакт для Demo/Testnet (перевірка механіки, не модель; рішення 0065)
uv run python -m app.ml.slippage_calibration      # звіт slippage за fills і рекомендація cost_model для наступного навчання (лише читання БД)
uv run python -m app.jobs.backup dump|verify|status   # резервна копія БД, перевірка відновлення, стан копій (docs/runbooks/backup-restore.md)

# веб (з apps/web)
npm run gen:api                                   # TS-типи → src/api/schema.ts; межі полів → src/help/openapi-fields.json
npm run gen:api -- --check                        # код 1, якщо файл відстав (також pre-commit)
npm run typecheck
npm test
npm run dev                                       # http://127.0.0.1:5173

# усі pre-commit перевірки (з кореня)
uv run --project apps/backend pre-commit run --all-files
```

## База даних (TimescaleDB)

```bash
docker compose up -d --wait timescaledb          # запуск; чекає стану healthy (потрібні паролі POSTGRES_* у файлі .env)
PGRO_PASSWORD=<POSTGRES_READONLY_PASSWORD> bash scripts/check_db.sh   # healthy, порт лише 127.0.0.1, ctb_readonly не пише, тестова БД, права ctb_app
docker compose stop timescaledb                  # зупинка (дані лишаються в іменованому volume timescaledb_data)
```

- Порт публікується лише на `127.0.0.1:5432`; `restart: unless-stopped`, `healthcheck` через `pg_isready`.
- Основна БД `ctb` (власник `ctb`), окрема БД `ctb_test` для `integration`-тестів, read-only роль `ctb_readonly`
  для MCP `postgres-readonly` (сесії за замовчуванням read-only, доступ лише до основної БД, `SELECT` на всі поточні й майбутні таблиці).
  MCP підключається через змінну `MCP_DATABASE_URI` у профілі shell — [`docs/ai/AI_SETUP.md`](docs/ai/AI_SETUP.md), «Встановлення», крок 2.
- Init-скрипт (`infra/db/init/`) виконується **лише при першій ініціалізації порожнього volume**. Зміна пароля пізніше — `ALTER ROLE` у `psql`.
  Видалення volume знищує всі дані БД — робіть це лише свідомо й на dev-БД.

Схема — міграції Alembic (`apps/backend/migrations/`, T0.4); DSN береться з `.env` через `Settings`, не з `alembic.ini`:

```bash
cd apps/backend
uv run alembic upgrade head                      # основна dev-БД
uv run alembic -x db=test upgrade head           # тестова БД ctb_test (integration-тести роблять це самі)
uv run pytest -q -m integration                  # тести схеми й міграцій (без запущеної БД — skip; CTB_REQUIRE_DB=1 — помилка)
```

Типи фронтенду беруться з OpenAPI (`cd apps/web && npm run gen:api`), а не пишуться вручну.

## Pre-commit

Хуки (`.pre-commit-config.yaml`): заборона комітів `.env*` / `*.pem` / `*.key` (крім `.env.example`), `ruff check`,
`ruff format --check`, `mypy`, `scripts/sync_ai_rules.py --check` (правила Cursor, субагенти й скіли Codex відповідають `.claude/`),
`npm run gen:api -- --check` (закомічені TS-типи збігаються з OpenAPI). `npm run typecheck` запускається окремо з `apps/web`.

## Безпека

Ключі біржі — лише в `.env` (без права виводу), сервіси слухають лише `127.0.0.1`, до етапу 8 на
mainnet нічого не торгує і live-ключі не використовуються (публічні ринкові дані mainnet читаються без ключів). Деталі — ТЗ §14 і `docs/decisions/0002-keys-in-env.md`.

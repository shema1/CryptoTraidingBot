# Перший запуск: що заповнити й як запустити

Покрокова інструкція для нового комп'ютера (macOS або Windows + WSL2, ТЗ §12.1). Усі команди — з кореня репозиторію,
якщо не сказано інше. Документ оновлюється в тій самій задачі, що змінює кроки запуску або змінні `.env`
(`.claude/rules/documentation.md`); тест `apps/backend/tests/test_env_example.py` перевіряє, що тут описано кожну змінну з
`.env.example`.

> Стан проєкту: працюють БД, міграції, торговий процес із локальним API (`GET /system/health`), воркер публічного
> backfill, колектор ліквідацій та деривативів (публічні WebSocket і REST Bybit, без ордерів і без ключів) і
> дослідницький ML-конвеєр на історії з БД (крок 5А). Боти, торгівля й екрани UI — ще не реалізовані (`docs/ai/TASKS.md`).

## 1. Встановити

| Що | Навіщо | Перевірка |
| --- | --- | --- |
| [`uv`](https://docs.astral.sh/uv/) | Python-залежності бекенду; сам встановить Python 3.11 (`apps/backend/.python-version`) | `uv --version` |
| Node.js ≥ 20.19 і npm | веб-інтерфейс `apps/web` | `node --version` |
| Docker Desktop або OrbStack | TimescaleDB (`docker-compose.yml`) | `docker compose version` |

На Windows усе встановлюється й запускається **всередині WSL2**, а не в нативній консолі (ТЗ §12.1).

Увімкніть автоматичну синхронізацію часу ОС (macOS: «Дата й час → Встановлювати автоматично»; Windows — так само,
WSL2 бере час від Windows). Розбіжність з часом біржі від 1 с блокуватиме нові входи, а стрибок годинника (сон,
ручна зміна) переведе ботів у звірку (ТЗ §4.3). Зсув на macOS показує `sntp time.apple.com`. У WSL2 після сну
Windows годинник Linux може відставати від Windows: порівняйте `date -u` у WSL2 з годинником Windows; типовий обхід —
`sudo hwclock -s` або `wsl --shutdown` (перевірка на реальній WSL2 — T5.10).

## 2. Файл `.env` — заповнити перед першим запуском

```bash
cp .env.example .env && chmod 600 .env
```

`.env` лежить у корені, у git не потрапляє (pre-commit це блокує) і не пересилається нікому. Порожнє значення
(`NAME=`) означає «взяти значення за замовчуванням».

### Обов'язкові (без них нічого не запуститься)

| Змінна | Що це | Як отримати |
| --- | --- | --- |
| `POSTGRES_PASSWORD` | пароль власника БД `ctb` | довгий випадковий рядок (команда нижче) |
| `POSTGRES_READONLY_PASSWORD` | пароль read-only ролі `ctb_readonly` (MCP `postgres-readonly`) | інший довгий випадковий рядок |
| `API_TOKEN` | bearer-токен локального API: «пароль», без якого жодна сторінка в браузері не може керувати ботом (ТЗ §14). Без нього торговий процес не стартує (код виходу 15) | `≥ 32` символи `[A-Za-z0-9._~+/-]`, з них ≥ 10 різних — команда нижче |
| `HOST_ID` | ідентифікатор цього комп'ютера (ТЗ §6.4): входить у кожен `clientOrderId`, і акаунт біржі торгується лише з комп'ютера, чий `HOST_ID` дорівнює `allowed_host_id` акаунта. Без нього торговий процес не стартує (код виходу 15) | придумайте самі: рівно 2 символи `[a-z0-9]`, різні на кожному комп'ютері (напр. `w1` — Windows-ПК, `m1` — Mac) |

Згенерувати кожне значення окремо (щоразу нове):

```bash
python3 -c "import secrets; print(secrets.token_urlsafe(32))"
```

- Паролі `POSTGRES_*` застосовуються **лише при першому створенні volume** БД. Змінити їх пізніше — через
  `ALTER ROLE … PASSWORD …` у `psql`, а не правкою `.env`.
- Зберігайте копію `.env` у менеджері паролів (не поряд із дампами БД, ТЗ §14).
- Токен або пароль засвітився — згенеруйте новий, замініть у `.env` і перезапустіть бекенд.

### Необов'язкові (є безпечні значення за замовчуванням)

| Змінна | За замовчуванням | Коли змінювати |
| --- | --- | --- |
| `LOG_LEVEL` | `INFO` | `DEBUG` для діагностики |
| `LOG_DIR` | `<корінь>/logs` | інше місце для логів |
| `LOG_MAX_BYTES`, `LOG_BACKUP_COUNT` | 50 MiB, 10 копій | обсяг логів на диску |
| `LOG_CONSOLE` | `true` | `false` для служби launchd/systemd (stderr-файл не ротується) |
| `POSTGRES_HOST`, `POSTGRES_PORT` | `127.0.0.1`, `5432` | БД на іншому локальному порту (хост — лише loopback) |
| `POSTGRES_DB`, `POSTGRES_USER` | `ctb`, `ctb` | майже ніколи; тестова БД — `<POSTGRES_DB>_test` |
| `LOCK_WAIT_S` | `60` | скільки секунд при старті чекати, поки звільниться lock іншого екземпляра (у торгового процесу, воркера і колектора — у кожного свій) |
| `API_PORT` | `8000` | порт 8000 зайнятий іншою програмою (код виходу 16) |
| `API_ALLOWED_ORIGINS` | `http://127.0.0.1:5173` | UI відкривається з іншої адреси (лише `127.0.0.1` / `localhost` / `[::1]` з портом) |
| `RATE_LIMIT_SHARE_TRADING_PCT` | `50` | частка IP-ліміту Bybit торгового процесу, %; сума трьох часток — рівно 100 (роль процесу в `.env` не задається — її визначає команда запуску) |
| `RATE_LIMIT_SHARE_WORKER_PCT` | `30` | частка воркера, % |
| `RATE_LIMIT_SHARE_COLLECTOR_PCT` | `20` | частка колектора, % |
| `TRADING_SYMBOL` | `BTC/USDT:USDT` | торговий символ дослідження; воркер качає свічки й для нього. Бот торгує символом свого рядка `bots` |
| `RESEARCH_SYMBOLS` | 8 пар `…/USDT:USDT` (BTC, ETH, SOL, XRP, BNB, DOGE, ADA, LTC) | список для навчання, 5–8 символів через кому; міняти після старту історії не варто (survivorship bias, ТЗ §5А.6) |
| `BACKFILL_START_MS` | `1577836800000` | з якої мілісекунди UTC качати історію свічок і funding (кратно 1 годині) |
| `BACKFILL_INTERVAL_S` | `600` | як часто повторювати докачування свічок і funding (торговий процес) та деривативів (колектор), секунди |
| `RECV_WINDOW_MS` | `5000` | вікно дійсності приватного запиту Bybit, мс (2000 … 10000); розбіжність годинника не лікує — для неї NTP |
| `WS_STALE_S` | `30` | скільки секунд потік Bybit може мовчати, перш ніж вважатися розірваним (10 … 120): приватний — нові входи акаунта блокуються до реконекту й звірки, SL і закриття працюють; публічний потік свічок — реконект, свічку закриває REST-резерв |
| `ENTRY_TIMEOUT_S` | `30` | скільки секунд вхідний ордер може лишатися невиконаним після того, як біржа його прийняла (5 … 60); залишок скасовується, виконаний шматок лишається позицією під SL |
| `PROTECTION_TIMEOUT_S` | `5` | скільки секунд від першого fill позиція може стояти без підтвердженого біржового SL (3 … 30); далі — примусове закриття й бот `ERROR` |
| `PROTECTION_RETRY_S` | `5` | пауза між повторами захисту, секунди (1 … 60): відновлення чи рух SL і повтор примусового закриття |
| `EMERGENCY_MAX_ATTEMPTS` | `5` | Emergency Stop: скільки разів поспіль закривати позицію ордером market (1 … 20); далі — limit IOC і CRITICAL, цикл триває до цілі |
| `EMERGENCY_ALERT_INTERVAL_S` | `300` | як часто, секунди (60 … 3600), нагадувати CRITICAL, поки Emergency Stop не досяг цілі |
| `EMERGENCY_IOC_SLIPPAGE_PCT` | `1` | наскільки, % (0.5 … 5), ціна limit IOC Emergency Stop гірша за найкращу протилежну ціну стакану |
| `RECONCILE_INTERVAL_S` | `20` | як часто звіряти акаунт з біржею через REST, секунди (15 … 30); розрив потоку чи невизначений ордер запускають звірку одразу |
| `RECONCILE_ESCALATION_S` | `60` | скільки секунд звірка може не вдаватися до критичного сповіщення (30 … 600); весь цей час нові входи заблоковано |
| `MAX_RECONCILE_AGE_S` | `60` | скільки секунд після останньої успішної звірки акаунта ще дозволені нові входи (40 … 600, не менше 2 × `RECONCILE_INTERVAL_S` — інакше процес не стартує з помилкою конфігу); старша — входи блокуються (`RISK_RECONCILE_STALE`), захист працює |
| `EQUITY_SNAPSHOT_MAX_AGE_S` | `180` | найстаріший знімок капіталу, з яким ще дозволені нові входи, секунди (120 … 900); старший — входи блокуються (`RISK_EQUITY_STALE`) |
| `UNKNOWN_ESCALATION_S` | `60` | скільки секунд від моменту, коли доля відправленого ордера стала невідомою, біржа може не відповідати, до переведення бота в `ERROR` і критичного сповіщення (30 … 600) |

Межі й точні формулювання — коментарі в `.env.example`, опис полів — `apps/backend/app/core/README.md`.

**Ключі Bybit** — по парі на режим, заповнюються лише для режимів, у яких ви торгуєте (ТЗ §14, рішення 0002, 0032):

| Змінні | Режим | Де створити ключ |
| --- | --- | --- |
| `BYBIT_DEMO_API_KEY`, `BYBIT_DEMO_API_SECRET` | Demo Trading (реальні ціни, віртуальні гроші) | демо-акаунт Bybit (Demo Trading → API) |
| `BYBIT_TESTNET_API_KEY`, `BYBIT_TESTNET_API_SECRET` | Testnet; його ж читає перевірка адаптера (крок 5Б) | <https://testnet.bybit.com> |
| `BYBIT_LIVE_API_KEY`, `BYBIT_LIVE_API_SECRET` | Live — лише етап 8 | основний акаунт Bybit, бажано окремий субакаунт |

Для кожного ключа: лише читання й торгівля контрактами, **без** виведення (Withdraw); IP whitelist — якщо IP статичний.
Акаунт кожного режиму має бути **Unified Trading Account 2.0** (`unifiedMarginStatus` 5 або 6): з UTA 1.0 і
класичним акаунтом адаптер не працює (`verify_account_config`). Виняток — Demo: демо-акаунти Bybit повертають
статус 3 (UTA 1.0), хоча поводяться як UTA 2.0; адаптер приймає їх за пробою поведінки й пише в лог `warning`
`bybit_demo_uta_status_by_behaviour` (рішення 0033, T3.7). Нічого оновлювати в Demo не потрібно.
При старті торговий процес запитує в Bybit дозволи кожного ключа (`GET /v5/user/query-api`) і пише результат в
`exchange_accounts`. Боти режиму **не стартують**, якщо ключа немає, у нього є право виводу, він лише на читання,
біржа його не прийняла, перевірка не вдалася або відповідь біржі не дозволяє вирішити (`UNVERIFIABLE`). Останнє
знімає лише людина — розділ 7. Статус перевірки (без ключів) — `GET /system/keys`.

> Заплановано: створення акаунтів біржі (`exchange_accounts`) і лімітів ризику (`risk_config`) з UI/API — T6.1/T6.2;
> токен Telegram — T5.6;
> URL heartbeat — T5.7. Додавати їх у `.env` зараз не потрібно — конфіг їх ще не читає.

## 3. Залежності

```bash
(cd apps/backend && uv sync)
(cd apps/web && npm ci)
uv run --project apps/backend pre-commit install    # git-хуки (лише для розробки)
bash ai-setup/install.sh                            # лише якщо в корені є тека ai-setup/ (AI-агенти: .claude/, .mcp.json)
```

На macOS офіційне колесо LightGBM шукає `libomp`. Якщо `import lightgbm` падає з `Library not loaded: libomp.dylib`, поставте `brew install libomp` і повторіть `uv sync`. Рецепт meta-моделі фіксує `n_jobs=1`, тож OpenMP на результат навчання не впливає, але без бібліотеки колесо просто не імпортується.

Якщо `brew install libomp` зупиняється з `Refusing to load formula … from untrusted tap …`, справа не в libomp (він з `homebrew/core`): Homebrew 7 вимагає явної довіри до сторонніх tap-ів, з яких уже щось встановлено. Довіртеся лише тим формулам, які brew перелічить у попередженні (`brew trust --formula <user>/<tap>/<formula> …`), або приберіть непотрібний tap (`brew untap <user>/<tap>`), і повторіть `brew install libomp`.

Працюєте з AI-агентами (Claude Code, Cursor) — після кроку 4 задайте `MCP_DATABASE_URI` для MCP `postgres-readonly`
(агент читає dev-БД через роль `ctb_readonly`): `docs/ai/AI_SETUP.md`, «Встановлення», крок 2. Змінна живе в профілі
shell, а не в `.env`; без неї бекенд працює, лише агент не бачить БД.

## 4. База даних

```bash
docker compose up -d --wait timescaledb
```

Команда чекає стану `healthy`. Помилка `задайте POSTGRES_PASSWORD у .env` — не заповнено крок 2.
Повна перевірка (порт лише на 127.0.0.1, read-only роль не пише, тестова БД існує) — з паролем `ctb_readonly`:

```bash
PGRO_PASSWORD=<POSTGRES_READONLY_PASSWORD> bash scripts/check_db.sh
```

Міграції схеми (і після кожного `git pull`, що додав нові):

```bash
cd apps/backend && uv run alembic upgrade head
```

## 5. Торговий процес і API

```bash
cd apps/backend && uv run python -m app
```

Процес бере single-instance lock у БД і відкриває API на `127.0.0.1:8000` (лише цей комп'ютер). Зупинка — Ctrl+C
або SIGTERM (код 0). Логи — `logs/backend/` (`app.log`, `errors.log`, …).

Паралельно з API процес збирає акаунти біржі **цього** комп'ютера (`exchange_accounts.allowed_host_id = HOST_ID`, набір
ключів `BYBIT_<РЕЖИМ>`): переводить їхніх ботів у `STARTING`, перевіряє ключі, підключає приватний потік, захист
позицій, Emergency Stop і звірки (`trading_runtime_assembled` у лозі). Боти виходять зі `STARTING` лише після
стартової звірки й лише з допущеним ключем. Для кожного бота процес веде цикл на закритті свічки (`bot_loop_started` у
лозі): сигнал моделі, вхід лише з `RUNNING` і лише через Risk Engine, тайм-аут невиконаного входу `ENTRY_TIMEOUT_S`.
Time-stop (закриття за `max_hold_bars`, ТЗ §6.6) веде виконавець time-stop акаунта: його будять свічка бота, крок 7а
періодичної звірки і власний інтервал 15 с (`time_stop_close` у лозі). Фактичний slippage входу, time-stop і
спрацювань SL/TP цикл пише в журнал рішень (`decision_log`, `stage = RESULT`, `decision = SLIPPAGE`) на наступній
свічці; систематично гірший за модель витрат — warning `slippage_exceeds_cost_model`. `max_hold_bars` дорівнює
горизонту моделі; скоротити його можна ключем
`bots.config["max_hold_bars"]` (довше за горизонт — обрізається, зламане значення — вхід не відкривається,
`MAX_HOLD_BARS_INVALID` у журналі рішень).
Ще процес сам докачує дані ринку: кожні 30 с перевіряє свіжість правил інструментів своїх режимів, а раз на
`BACKFILL_INTERVAL_S` — свічки 1h і funding mainnet для символів ботів Demo/Live цього комп'ютера і `RESEARCH_SYMBOLS`
(`market_data_synced` у лозі; історію довшу за тиждень ставить воркеру задачею — воркер має працювати). Символи
Testnet-ботів у базу не качаються: їхні свічки бот бере прямо з testnet-хоста. Модель із фічами деривативів торгує
лише символ, який є в `RESEARCH_SYMBOLS`: деривативи качає колектор тільки для цього списку, інакше бот стоїть у
паузі `DATA_GAP`. Модель із фічею ліквідацій на Testnet не стартує (`liquidations_unavailable_for_mode`):
ліквідацій testnet-хоста немає ні в базі, ні в REST.
Акаунт іншого `HOST_ID` або з іншим набором ключів процес не чіпає. Для кожного свого акаунта потрібен рядок
`risk_config` (ліміти ризику): без нього монітор лімітів блокує входи акаунта до перезапуску (`risk_monitor_failed`,
`RiskConfigMissing`).

Перевірка в іншому терміналі (з кореня; токен через stdin, щоб його не було видно в `ps` та історії):

```bash
export API_TOKEN=$(grep '^API_TOKEN=' .env | cut -d= -f2-)
```

```bash
printf 'Authorization: Bearer %s\n' "$API_TOKEN" | curl -H @- http://127.0.0.1:8000/system/health
```

Очікувано: `{"status":"ok", …, "checks":{"instance_lock":true,"database":true}}`. Без токена — 401, це правильно.

Статус перевірки ключів біржі (лише результат, без ключів):

```bash
printf 'Authorization: Bearer %s\n' "$API_TOKEN" | curl -H @- http://127.0.0.1:8000/system/keys
```

Для кожного акаунта `exchange_accounts`: `key_check_result` (`OK`, `WITHDRAW_ENABLED`, `UNVERIFIABLE`, …), час
перевірки, попередження і `trading_block` — чому боти акаунта на цьому комп'ютері не стартують (`null` — допущені).
Перевірка йде одразу після старту процесу, тож перші секунди може бути `KEY_NOT_CHECKED`. Якщо біржа не відповіла
(`CHECK_FAILED`: мережа, 5xx, ліміт), процес сам повторює перевірку цього ключа з паузою від 5 с до 5 хв
(`key_check_retry_scheduled` у лозі).

Якщо `key_check_result` = `UNVERIFIABLE` (біржа не дала однозначно перевірити право виводу), відкрийте в кабінеті
Bybit (API Management) цей ключ, переконайтеся, що Withdraw вимкнено, і підтвердьте це з терміналу (команда покаже
стан ключа й попросить ввести назву акаунта):

```bash
cd apps/backend && uv run python -m app.keys confirm --account <назва акаунта> --reason "Withdraw вимкнено, перевірено в кабінеті"
```

Запит покаже причину, дозволи з відповіді біржі й назву ключа (note), яку ви задали в кабінеті, — звірте, що це той
самий ключ. Підтвердження діє лише для поточного ключа й поточного набору дозволів: після заміни ключа або зміни його
дозволів у кабінеті (і перезапуску) його треба дати знову. Якщо біржа не повернула переліку дозволів (запит
скаже про це), підтвердження одноразове — після кожного перезапуску бекенду його треба давати знову. Відкликати
підтвердження не можна — лише замінити ключ.
Команду запускаєте лише ви: агентам (Claude Code, Cursor) вона заборонена запобіжником проєкту.
`WITHDRAW_ENABLED` підтвердженням не знімається — лише новий ключ без права виводу і перезапуск.

Воркер задач (backfill довгої історії, підбір гіперпараметрів Optuna — задача `optuna_meta`) — окремий процес. `API_TOKEN` йому не потрібен: лише
БД з кроку 4. Ключі біржі він не читає; свічки бере з публічного mainnet. Пріоритет процесу нижчий за звичайний.
На одній БД працює лише один воркер: другий чекає `LOCK_WAIT_S` і завершується з кодом 10.

```bash
cd apps/backend && uv run python -m app.jobs.worker
```

Зупинка — Ctrl+C (код 0, поточна задача знову `QUEUED`). Якщо БД у цей момент недоступна, воркер однаково
завершується, а задача стає `FAILED` за простроченим heartbeat. Логи — `logs/worker/`.

Колектор ліквідацій — теж окремий процес. `API_TOKEN` і ключі біржі йому не потрібні: лише БД з кроку 4.
Він відкриває публічний WebSocket Bybit (mainnet) для `RESEARCH_SYMBOLS` і пише години в `liquidations_hourly`.
Ще він раз на 10 хв питає час біржі (публічний REST `fetch_time`, mainnet, без ключів) і раз на
`BACKFILL_INTERVAL_S` (за замовчуванням 600 с) докачує останні години деривативів (open interest, premium, mark/index,
long/short) для `RESEARCH_SYMBOLS`. Якщо якогось ряду бракує більше ніж 168 годин, колектор ставить задачу
`backfill_derivatives` — її виконає воркер (крок вище). Поки розбіжність годинника не перевірена або сягає 1 с, години
ліквідацій не закриваються і деривативи не качаються. Тож потрібен інтернет і синхронізація часу ОС (NTP).
Історію ліквідацій біржа не віддає, тож процес варто тримати запущеним. На одній БД працює лише один колектор:
другий чекає `LOCK_WAIT_S` і завершується з кодом 10. Логи — `logs/collector/`. Перевірка простою — відкриті
`data_gaps` з `source = liquidations` (`docs/data/liquidations.md`). Після оновлення коду колектор треба
перезапустити: запущений процес працює зі старим кодом.

```bash
cd apps/backend && uv run python -m app.data.collector
```

Зупинка — Ctrl+C (код 0).

## 5А. Історія ринку і дослідницький прогін (етап 2)

**1. Поставити задачі історії** (лише БД, без мережі й ключів; повтор — безпечний і докачує лише нове):

```bash
cd apps/backend && uv run python -m app.jobs.enqueue market-data
```

Ставить три задачі воркера: `refresh_instruments` (кеш правил інструментів без зміни пауз ботів; пропускається, поки в БД є
боти режиму `demo` — тоді кеш оновлює торговий процес), `backfill_candles` (свічки 1h і funding від `BACKFILL_START_MS`) і
`backfill_derivatives`. Виконує їх воркер (крок 5). Перший прохід — кілька хвилин; стан — `SELECT kind, status, result FROM jobs`.

**2. Тримати колектор і воркер запущеними (macOS).** Ноутбук, що засинає, не збирає ліквідації: агенти launchd
стартують процеси при вході, перезапускають після збою і тримають заборону сну (`caffeinate -i -s`, лише від мережі
живлення; закрита кришка без зовнішнього монітора однаково присипляє Mac). Без sudo, у `~/Library/LaunchAgents`:

```bash
scripts/macos/launch_agents.sh install
```

```bash
scripts/macos/launch_agents.sh status
```

Прибрати — `scripts/macos/launch_agents.sh uninstall`. Логи процесів — як і раніше в `logs/collector/` і
`logs/worker/`; вивід launchd — `logs/launchd/`. Якщо колектор чи воркер уже запущені вручну, агент чекає lock і
перезапускається кожні 30 с, доки ручний процес не зупиниться. Після `git pull` — `install` ще раз (перезапуск).

**3. Дослідницький прогін ітерації 1** (бейзлайни → вибір правила → meta-модель → перегляд Gate G1):

```bash
cd apps/backend && uv run python -m app.ml.research iteration-one
```

Варіанти таргета й таймфрейму — лише зафіксовані в `docs/decisions/0025-target-and-timeframe-before-iteration-two.md`
(`--variant A` — 4h 2/1 ATR, `B` — 4h 3/1,5 ATR, `C` — 1h 3/1,5 ATR; без прапорця — `baseline`, 1h 2/1 ATR):

```bash
cd apps/backend && uv run python -m app.ml.research iteration-one --variant A
```

Важливо: **кожен прогін назавжди пише спроби в журнал лінії** (N для DSR росте), тож запускати свідомо, не «для
перевірки». Перший прогін фіксує hold-out лінії (останні 20% вікна); наступні ріжуть дані по кінцю цього вікна
(рішення 0025), а якщо нова розбивка його все одно не відтворює — код 14. Hold-out прогін не відкриває. Тривалість —
десятки хвилин (CPU). Звіт — `docs/research/<дата>-iteration-one-btc-<варіант>.md`, шлях — у лозі
`research_report_written` (`logs/research/`).

**4. Ітерація 2 — пряме 3-класове прогнозування** (лише після ітерації 1 того самого варіанта, що не пройшла G1):

```bash
cd apps/backend && caffeinate -i -s uv run python -m app.ml.research iteration-two --variant B
```

Лише варіант `B` — таргет, обраний після ітерації 1 (рішення 0025). Бере ті самі дані й ту саму розбивку, а звіт
ітерації 1 — з журналу. Код 16 без жодного запису (причина й підказка — у лозі `research_iteration_two_refused`) —
якщо ітерації 1 цього варіанта в журналі немає, її прогнали двічі на тих самих фолдах, символи чи `--seed` інші,
вона пройшла G1, hold-out лінії вже відкривали або ітерацію 2 на цих фолдах уже прогнано (повтор з іншим seed —
прихований вибір). Пише одну спробу `direct` у журнал лінії. Звіт — `docs/research/<дата>-iteration-two-btc-<варіант>.md`.

**5. Другий символ — ETH** (рішення 0026, лише варіант `B`; ітерація 1, потім ітерація 2):

```bash
cd apps/backend && caffeinate -i -s uv run python -m app.ml.research iteration-one --variant B --trading-symbol ETH/USDT:USDT
```

```bash
cd apps/backend && caffeinate -i -s uv run python -m app.ml.research iteration-two --variant B --trading-symbol ETH/USDT:USDT
```

Дані ETH ріжуться по кінцю вже запечатаного відрізка (той самий hold-out, що й у BTC). N для DSR — усі спроби
журналу, тож у звіті ETH воно стартує з числа спроб BTC. Інший символ або варіант — код 2 (лише новим рішенням).

## 5Б. Перевірка адаптера біржі на Bybit Testnet (ключ Testnet)

Testnet — окрема «пісочниця» Bybit з тестовими грошима: реальних коштів там немає. Набір тестів ставить і скасовує
ордери, відкриває й закриває мінімальну позицію BTC, тож на Testnet потрібен тестовий баланс.

1. Зареєструйте **окремий** акаунт на <https://testnet.bybit.com> (логін основного акаунта Bybit там не працює).
2. Поповніть тестовий баланс USDT: на Testnet є кнопка запиту тестових монет (розділ активів). Вистачить ~1000 USDT.
3. Створіть API-ключ (API Management → Create New Key → ключ, згенерований системою):
   - права — лише читання й торгівля для контрактів / Unified Trading (ордери, позиції);
   - **не вмикайте** виведення (Withdraw) і перекази (Transfer);
   - прив'язку до IP можна не вмикати (Testnet).
4. Додайте в `.env` (кожне значення — без пробілів і лапок):
   ```
   BYBIT_TESTNET_API_KEY=<ключ>
   BYBIT_TESTNET_API_SECRET=<секрет>
   ```
   Секрет Bybit показує один раз — збережіть його в менеджері паролів.
5. Запустіть набір:
   ```bash
   cd apps/backend && uv run pytest -q -m testnet tests/exchange/test_bybit_testnet_contract.py
   ```

Що робить набір: перевіряє, що обидва хости — Testnet (до першого запиту); перемикає **тестовий** акаунт у режим
маржі `ISOLATED_MARGIN` (на Unified Trading Account — для всього акаунта Testnet); перевіряє one-way; далі —
contract-тести: час, інструменти, свічки, баланс, далекий LIMIT-ордер і його скасування, дубль `clientOrderId`,
вхід MARKET з SL/TP → підтягування SL → вихід reduceOnly → виконання. Окремий тест ставить SL на 0,03% нижче mark і
чекає спрацювання до 240 с (виконання має нести `stopOrderType = StopLoss`); тихий ринок Testnet — тест падає з
підказкою перезапустити, позицію він закриває сам. Позицію, яка вже була за `BTCUSDT`, набір не чіпає й падає на
передумові.

Дозволи ключів (лише читання, без ордерів) — Testnet і Demo окремими маркерами; для Demo потрібен ключ
`BYBIT_DEMO_API_KEY` / `_SECRET`, створений у демо-акаунті Bybit (bybit.com → Demo Trading → API Management, ті самі
права, що вище):

```bash
cd apps/backend && uv run pytest -q -m "testnet or demo" tests/exchange/test_key_check_network.py
```

Тест очікує результат `OK`: немає Withdraw, лише відомі безпечні дозволи, є обидва дозволи торгівлі linear
(`ContractTrade: Order, Position` і `Derivatives: DerivativesTrade`; у кабінеті Bybit останній додається сам разом із
галочкою «Контракт: Ордери», T3.9). Без «Позицій» бот не поставить SL — увімкніть обидві галочки «Контракт».

Необов'язкові змінні `BYBIT_TESTNET_PROBE_CONTRACT_API_KEY` / `_SECRET` і `BYBIT_TESTNET_PROBE_DERIV_API_KEY` /
`_SECRET` (у `.env.example` закоментовані) потрібні лише експерименту `experiments/key_permission_pairs.py` (T3.9) —
окремі тестові ключі Testnet; торговий процес і тести їх не читають.

Contract-набір на Demo (той самий, що на Testnet; відкриває й закриває мінімальну позицію BTC на віртуальних коштах
Demo; статус Demo 3 приймається за поведінкою, рішення 0033):

```bash
cd apps/backend && uv run pytest -q -m demo tests/exchange/test_bybit_demo_contract.py
```

Мережеві тести (`testnet`, `demo`) запускаються лише тоді, коли маркер явно названо в `-m`: звичайні
`uv run pytest -q -n auto` і `-m "not slow"` у Bybit не ходять. Експерименти T3.7 з перевірки припущень про Bybit —
`apps/backend/experiments/` (`docs/bybit-assumptions.md`).

> **Поки працює Live — мережеві тести й експерименти з того самого IP не запускати.** У них власні лімітери поза
> частками IP трьох процесів бота. Чи рахує Bybit Testnet і Demo разом з mainnet, невідомо, тож їхній сплеск може дати
> бан IP і зупинити запити Live (і постановку SL) щонайменше на 10 хв (рішення 0034, «Доповнення T3.11»).
## 5В. Запуск тестів

З `apps/backend`, БД запущена (`docker compose up -d timescaledb`). Для тестів нічого додатково заповнювати не треба: окремі БД для кожного паралельного воркера (`<POSTGRES_DB>_test_gw0`, …) створюються й видаляються самі, роль `POSTGRES_USER` має це право.

```bash
uv run pytest -q -n auto -m "not slow"   # швидкий набір для роботи, ~3 хв на M1 Pro
uv run pytest -q -n auto                  # повний набір зі slow, ~6 хв: перед комітом R2/R3
uv run pytest -q                          # послідовний еталон, ~20 хв (для порівняння прогонів)
```

Якщо прогін перервали (`kill -9`), у PostgreSQL можуть лишитись БД `<POSTGRES_DB>_test_gw<N>`: наступний прогін їх перевикористає й видалить.

## 6. Веб-інтерфейс (поки каркас)

```bash
cd apps/web && npm run dev    # http://127.0.0.1:5173
```

> Заплановано: екрани й введення `API_TOKEN` в UI — T6.7; зараз UI до API не звертається.

## 7. Якщо щось не так

| Симптом | Причина | Що зробити |
| --- | --- | --- |
| `python -m app` → код 15, `api_token_missing` | немає `API_TOKEN` у `.env` | крок 2 |
| помилка валідації `API_TOKEN: щонайменше 32 символи…` | токен закороткий або слабкий | згенерувати командою з кроку 2 |
| код 16, `api_bind_failed` | порт `API_PORT` зайнятий | закрити програму на порту або змінити `API_PORT` |
| код 10, `instance_lock_held_by_other` | уже працює інший екземпляр на тій самій БД | зупинити його; лог показує pid процесу |
| код 11, `instance_lock_db_unavailable` | БД не запущена | крок 4 |
| `python -m app` → код 1, `uncaught_exception` одразу після старту | збирання торгового процесу не вдалося (найчастіше БД недоступна) | крок 4, перезапустити; новий старт іде через звірку |
| `account_key_not_configured` (critical) | акаунт цього `HOST_ID` є в БД, а ключа його режиму в `.env` немає | додати ключ (крок 2) і перезапустити; до того боти акаунта стоять у `STARTING` |
| `account_skipped_key_set_mismatch` (critical) | `env_key_set` акаунта не `BYBIT_<РЕЖИМ>` його режиму | виправити `env_key_set` у `exchange_accounts`; акаунт не збирається |
| `startup_reconcile_blocked` (critical) до хвилини між повторами, `trading_block` ≠ `null` у `/system/keys` | ключ не допущено (право виводу, лише читання, `UNVERIFIABLE` без підтвердження) | розділ 2 про ключі; `UNVERIFIABLE` — підтвердити командою з кроку 5 |
| `startup_reconcile_escalated` (critical) | стартова звірка акаунта не проходить довше `RECONCILE_ESCALATION_S` (біржа відповідає помилками, приватний WS не підключається, налаштування акаунта Bybit не ті — `account_config_invalid`) | дивитися попередні `startup_reconcile_failed` / `account_config_invalid` у лозі; боти стоять у `STARTING`, захист працює, звірка повторюється сама |
| `risk_monitor_failed` (`RiskConfigMissing`), боти стоять у `STARTING` | немає `risk_config` акаунта | створити ліміти ризику акаунта (UI/API — T6.2) й перезапустити процес |
| `runtime_task_died` (critical) | задача акаунта (потік, звірка) завершилась аварійно; входи акаунта заблоковані до перезапуску | перезапустити процес; захист інших задач працює |
| `python -m app.jobs.worker` → код 15, `worker_db_not_configured` | немає `POSTGRES_PASSWORD` | крок 2 |
| воркер → код 10, `instance_lock_held_by_other` | уже працює інший воркер на тій самій БД | зупинити його; лог показує pid процесу |
| воркер → код 11, `instance_lock_db_unavailable` або `worker_db_unavailable` | БД не запущена | крок 4 |
| воркер → код 12, `instance_lock_lost` | БД перезапустилась або обірвалось з'єднання | запустити воркер знову; задачу, що виконувалась, буде позначено `FAILED` |
| `python -m app.data.collector` → код 15, `collector_db_not_configured` | немає `POSTGRES_PASSWORD` | крок 2 |
| колектор → код 10, `instance_lock_held_by_other` | уже працює інший колектор на тій самій БД | зупинити його; лог показує pid процесу |
| колектор → код 11, `instance_lock_db_unavailable` | БД не запущена | крок 4 |
| колектор → код 12, `instance_lock_lost` | БД перезапустилась або обірвалось з'єднання | запустити колектор знову; простій ляже в `data_gaps` |
| колектор → `liquidation_topic_rejected` (error) | символ із `RESEARCH_SYMBOLS` біржа не знає (опечатка, знятий з торгів) | виправити `RESEARCH_SYMBOLS` і перезапустити; решта символів збирається, години цього — прогалини |
| колектор → `liquidation_clock_untrusted`, `clock_drift_exceeded` або `clock_drift_check_failed` | годинник ОС розходиться з біржею на ≥ 1 с, стрибок часу або біржа недоступна по REST | увімкнути синхронізацію часу ОС; поки годиннику не вірять, години стають прогалинами |
| колектор → `liquidation_save_failed` / `liquidation_gap_sync_failed` (error, `retry_in_ms`) | БД недоступна | крок 4; колектор сам повторює запис з паузою до 60 с, готові години чекають у пам'яті |
| колектор → `derivatives_sync_failed` (error) або `derivatives_sync_retry` | БД чи біржа недоступні під час проходу деривативів | нічого: повтор після паузи (від 30 с до `BACKFILL_INTERVAL_S`), ліквідації збираються далі; якщо повторюється — дивитися `error_type` |
| колектор → `derivatives_enqueued`, а дані деривативів не з'являються | історії бракує більше ніж 168 год — її качає воркер | запустити воркер (крок вище) |
| колектор → `clock_jump_detected` кожні ~15 хв, жодного `liquidations_sealed` | Mac засинає (стрибок ~900 с) | крок 5А.2 (агенти з `caffeinate`), живлення від мережі |
| `python -m app.jobs.enqueue` → код 11 | БД не запущена | крок 4 |
| воркер → `instruments_refresh_skipped` (`bots_exist`) | у БД є боти режиму `demo`: кеш оновлює торговий процес | нічого; для досліджень кеш уже є |
| `python -m app.ml.research` → код 13, `research_data_insufficient` | немає свічок або інструментів для символів | крок 5А.1 і воркер |
| `python -m app.ml.research` → код 10, `research_lock_held` | уже йде інший дослідницький прогін на цій БД | дочекатися його завершення |
| `python -m app.ml.research` → код 14, `research_split_rejected` | hold-out лінії вже зафіксований першим прогоном, а свіжі дані дають інше вікно | не запускати повторно «для перевірки»: повторний прогін лінії — рішення T2.17 (кожен прогін додає спроби в N) |
| testnet-набір → `немає ключа Bybit Testnet` | у `.env` немає `BYBIT_TESTNET_API_KEY` / `_SECRET` | крок 5Б |
| testnet-набір → `ExchangeAuthError: bybit 10003` | ключ не з Testnet (mainnet чи Demo) або видалений | створити ключ саме на testnet.bybit.com, крок 5Б |
| testnet-набір → `ExchangeAuthError: bybit 10005` | у ключа немає права торгівлі | увімкнути права на ордери й позиції, крок 5Б |
| testnet-набір → `bybit 10010` | ключ прив'язаний до іншої IP-адреси | зняти прив'язку до IP або додати поточну адресу |
| testnet-набір → `bybit retCode 10002` | годинник комп'ютера розходиться з біржею | увімкнути синхронізацію часу ОС |
| testnet-набір → `InsufficientMargin` / `110007` | мало тестових USDT | поповнити тестовий баланс, крок 5Б |
| testnet-набір → `передумова: позиції за символом немає` | на Testnet уже відкрита позиція BTCUSDT | закрити її вручну на testnet.bybit.com |
| demo-набір → `AdapterConfigError: акаунт Bybit має бути Unified Trading Account 2.0 (unifiedMarginStatus 3)` | демо-акаунт відповів на пробу `wallet-balance?accountType=CONTRACT` не так, як UTA 2.0 (Bybit змінив поведінку Demo або текст відповіді), рішення 0033 | перевірити пробу вручну (`docs/bybit-assumptions.md`, розділ 1) і повідомити розробника; Live це не зачіпає |
| demo-набір чи старт Demo → `AdapterConfigError: … (unifiedMarginStatus 1/4/…)` | демо-акаунт не UTA (класичний) або UTA 1.0 pro | виняток діє лише для статусу 3; звернутися в підтримку Bybit |
| лог `key_withdraw_enabled` (CRITICAL), `/system/keys` → `WITHDRAW_ENABLED` | у ключа режиму увімкнено виведення | видалити ключ у Bybit, створити новий без Withdraw, оновити `.env`, перезапустити |
| лог `key_unverifiable` (CRITICAL), `/system/keys` → `UNVERIFIABLE` | біржа не дала однозначно перевірити право виводу (невідомий дозвіл, незрозуміла відповідь) | перевірити ключ у кабінеті Bybit і `python -m app.keys confirm` (крок 5) |
| `/system/keys` → `KEY_MISSING` (`key_not_configured`, `key_incomplete`, `key_set_mismatch`) | немає пари ключів режиму в `.env` або `env_key_set` акаунта не `BYBIT_<MODE>` | крок 2 |
| `/system/keys` → `KEY_INVALID` / `READ_ONLY` / `CHECK_FAILED` | біржа не прийняла ключ (недійсний, IP) / ключ лише на читання / мережа чи біржа недоступні | новий ключ з правом торгівлі або перезапуск, коли біржа доступна |
| `/system/keys` → `trading_block: HOST_ID_MISMATCH` | акаунт дозволений іншому комп'ютеру (`allowed_host_id ≠ HOST_ID`) | нічого: ним торгує інший комп'ютер |
| `python -m app.keys confirm` → код 20 | результат не `UNVERIFIABLE`, ключ у `.env` інший за перевірений, акаунт іншого комп'ютера, стан змінився або акаунта немає | прочитати повідомлення; після заміни ключа — перезапустити бекенд і повторити |
| `python -m app.keys confirm` → код 21 / 22 | назву акаунта не введено (або мовчання 120 с) / запуск не з терміналу | запустити з інтерактивного терміналу й ввести назву точно |
| key-check-тест → `немає ключа Bybit demo` | у `.env` немає `BYBIT_DEMO_API_KEY` / `_SECRET` | створити ключ у демо-акаунті Bybit, крок 5Б |
| бот лишається `STARTING`, або `PAUSED` з `UNKNOWN_POSITION` / `FOREIGN_HOST_ORDERS` / `LEVERAGE_MISMATCH`, або `ERROR` після старту | стартова звірка знайшла розбіжність з біржею або ще повторюється (потік не підключився, біржа недоступна) | `docs/runbooks/startup-reconcile.md` — що означає кожне сповіщення і що робити |
| бот у `RECONCILING` довго, лог `reconcile_escalated` / `periodic_…` | періодична звірка не вдається (розрив WS, біржа недоступна, розбіжність) | `docs/runbooks/periodic-reconcile.md` |
| лог `runtime_task_died` (CRITICAL), боти акаунта в `RECONCILING` | задача акаунта (потік, звірки, Emergency Stop, захист символу) впала; процес перезапускає її з паузою 1 с … 60 с, входи акаунта закриті до нової звірки, захист працює | нічого негайно; часті повтори — дефект: `docs/runbooks/periodic-reconcile.md`, «Задача акаунта впала» |
| бот у `EMERGENCY_STOP`, лог `emergency_stop_*` / `emergency_*` (CRITICAL) | Emergency Stop акаунта (просадка `HALTED`, PPM не зміг закрити позицію, кнопка): нові входи заблоковано, позиції закриваються; вихід — лише вручну | `docs/runbooks/emergency-stop.md` — кроки, сповіщення, умови виходу |
| лог `time_stop_rejected` (CRITICAL) або бот `PAUSED` з `COOLDOWN` після `CLOSED_EXTERNALLY` | біржа відхилила закриття позиції за time-stop (повтор наступним проходом виконавця) / позиція, закрита поза ботом, рахується збитком у серії (рішення 0040) | `docs/runbooks/periodic-reconcile.md`, розділ «Time-stop» |
| лог `slippage_exceeds_cost_model` (warning) | середній фактичний slippage останніх 20 входів (або SL, TP, time-stop) бота гірший за модель витрат артефакту: бектест оптимістичніший за реальність | торгівлю не зупиняє; порівняти `slippage_atr` і `details.expected_slippage_atr` у `decision_log` (`decision = 'SLIPPAGE'`), перекалібрувати модель витрат і перенавчити модель (T5.8) |
| лог `bot_slippage_failed` або `slippage_row_failed` (error) | не вдалося записати slippage (БД, буфер бота) або рядок одного ордера (`order_id` у лозі) | бот працює далі, рядок допише наступна свічка; повторюється щогодини — дивитись `error` у лозі |
| health → 503, `"database": false` | БД недоступна | `docker compose ps`, крок 4 |
| змінюючий запит → 503 `IDEMPOTENCY_STORE_UNAVAILABLE` | не застосовано міграції або БД недоступна | `uv run alembic upgrade head` |
| 403 `HOST_NOT_ALLOWED` / `ORIGIN_NOT_ALLOWED` | запит не на `127.0.0.1:<API_PORT>` або UI з адреси поза `API_ALLOWED_ORIGINS` | відкривати UI з `http://127.0.0.1:5173` або додати адресу в `API_ALLOWED_ORIGINS` |

Повний перелік кодів виходу — `apps/backend/README.md`.

## 8. Після `git pull`

```bash
(cd apps/backend && uv sync && uv run alembic upgrade head)
(cd apps/web && npm ci)
```

Перевірте, чи не з'явились нові обов'язкові змінні: `git diff HEAD@{1} -- .env.example`.

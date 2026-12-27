# `app/api` — REST- і WebSocket-ендпоінти локального API

## Призначення

Приймає команди UI та віддає стан. Працює в торговому процесі (`python -m app`) як робота під single-instance lock
(T0.6), слухає лише `127.0.0.1:API_PORT`; бізнес-логіки не містить — делегує модулям `trading`, `risk`, `reconcile`, `ml`.
Каркас і безпека — T0.7 (рішення `docs/decisions/0007-local-api.md`).

> T6.13: `GET /models/research`, `GET /models/research/{id}`, `GET /models/research/{id}/trials/{trial_id}/gate` — дослідження з вердиктом (частина 1/2, бекенд).
> T6.9: `POST /jobs/optuna`, `POST /jobs/{id}/resume`, журнал експериментів і `GET /models/{version}/slippage`.
> T6.7: `GET /system/heartbeat`, `GET /system/data-delay`, `GET /decisions`.
> T6.8: `GET /data/chart` — закриті свічки й позначки позицій для графіка.
> T6.3: `/ws`, токен підпротоколом, backpressure (рішення 0055) і джерела каналів (`sources.py`). Зараз є `GET /system/health`, `GET /system/keys` (T3.6),
> `POST /system/accounts/{id}/reconcile` і `/system/alerts` (T6.1, частина 1), `/bots`, `/positions`, `/orders`
> (частина 2), `/system/accounts`, `/risk`, `/data`, `/models` (лише читання), `/jobs` (частина 3); підтвердження
> людини (`confirm.py`) для Live-старту, pending-моделі Live, ручного зняття причин паузи (T6.2 1/4), послаблення
> лімітів, approve моделі і позначки спроби (T6.2 2/4), Emergency Stop, вихід, `HALTED` і перезакріплення якорів
> (T6.2 3/4), тестовий вхід і закриття позиції (T6.2 4/4). Групи `/jobs` і `/system/accounts` ТЗ §16 описує після рішення 0053.

## Розділи ТЗ

- ТЗ §6.4 — API працює під single-instance lock торгового процесу
- ТЗ §14 — безпека локального API (bearer-токен, `Origin`/`Host`, CORS), аудит небезпечних дій
- ТЗ §15 — таблиці `audit_log`, `api_idempotency_keys`
- ТЗ §16 — REST-групи, WebSocket-канали, `Idempotency-Key`, коди помилок

## Публічний інтерфейс

| Що | Де | Опис |
| --- | --- | --- |
| `serve_api(settings, lock, *, sock=None)` | `server.py` | робота під lock (`run_exclusive`): сокет `127.0.0.1:API_PORT`, uvicorn до скасування, керована зупинка, закриття пулу БД |
| `bind_api_socket(port)`, `ApiBindError`, `ApiStoppedUnexpectedly` | `server.py` | слухаючий сокет лише на `API_BIND_HOST`; порт зайнятий → `ApiBindError` (`port`, `reason`); сервер зупинився без сигналу → помилка процесу |
| `uvicorn_config(app, settings)`, `GRACEFUL_SHUTDOWN_S`, `SERVER_STOP_TIMEOUT_MS`, `SERVER_FORCE_STOP_MS`, `DISPOSE_TIMEOUT_MS`, `DB_*_TIMEOUT_S` | `server.py` | конфіг uvicorn і таймінги зупинки/БД (розділ «Сервер») |
| `create_app(ctx)`, `LocalApi` | `app.py` | застосунок FastAPI з middleware безпеки і OpenAPI, що описує токен і `Idempotency-Key`; без `API_TOKEN` → `ValueError` |
| `dump_openapi()`, `schema_context()`, `python -m app.api.schema_export` | `schema_export.py` | OpenAPI JSON на stdout без сервера і без `.env` (джерело `npm run gen:api`, T6.4). Фіктивний bearer лише щоб `create_app` прийняв контекст; у схемі його немає |
| `ApiContext`, `LockState`, `HeartbeatView`, `DbPing`, `context(request)`, `db_sessions(request)` | `context.py` | що API отримує від процесу: `settings`, lock, ping БД, сховище ключів, `AuditWriter`, `instance_id`, час старту, `trading` і `alerts` (нижче), `heartbeat` (час останнього ping або `None`), `hub` (`ChannelHub`, T6.3), `sessions` (фабрика сесій БД; `None` → `db_sessions` дає 503 `DATABASE_UNAVAILABLE`) і `model_loader` (завантаження артефакту моделі для команд бота; підміна — лише в тестах) |
| `TradingControl`, `AlertsControl`, `require_assembled_adapter` | `control.py` | порти до торгового процесу й центру сповіщень (T6.1, T6.2): API бачить лише ці протоколи. `TradingControl`: `request_reconcile`, `assembled`, `process_started_at_ms`, `liveness_problems` (порожньо — цикл живий), `ready`, `clock_block_reasons`, `protection_degraded`, `reconcile_confirmed` (T6.17, для «Потребує уваги»), `adapter` (зібраний акаунт, інакше `KeyError`) і `emergency_waker` (задача Emergency Stop або `None`). У процесі — `TradingRuntime` і `AlertCenter`, які `app/__main__.py` передає в `serve_api(trading=, alerts=, heartbeat=)`. `None` — їх немає: ендпоінти, яким потрібен процес, відповідають 503 `TRADING_UNAVAILABLE`; heartbeat без процесу лишає `problems: null` |
| `require_instance_lock` | `context.py` | залежність для ендпоінтів, що збільшують експозицію: lock втрачено → 503 `INSTANCE_LOCK_LOST` |
| `LocalOriginGuard`, `BearerAuth`, `allowed_hosts(port)`, `is_cors_preflight`, `header_values` | `security.py` | ASGI-middleware `Host`/`Origin` (403) і токена (401) |
| `WS_PROTOCOL`, `WS_AUTH_PREFIX`, `ws_token_protocol`, `websocket_auth_reason`, `redact_websocket_token`, `bearer_status` | `security.py` | токен WebSocket підпротоколом; у відповіді handshake його немає (рішення 0055) |
| `router`, `ChannelHub`, `WsClient`, `serve_ui_socket`, `CHANNELS` | `realtime.py` | `/ws`: підписка, `publish` не чекає сокет клієнта |
| `UiFeed`, `UI_FEED_POLL_MS`, `UI_FEED_QUERY_TIMEOUT_S` | `sources.py` | джерела каналів: опитування БД і центру сповіщень, `note_mark` з приватного потоку (розділ «Дані каналів») |
| `CLIENT_QUEUE_MAX`, `MAX_EVENT_BYTES`, `MAX_CLIENT_MESSAGE_CHARS`, `WS_MAX_INCOMING_BYTES`, `WS_INCOMING_QUEUE`, `WS_CLOSE_SLOW`, `WS_CLOSE_BAD_MESSAGE` | `realtime.py` | межі черги, кадру й коди закриття повільного клієнта (4001) та поганого кадру (4002) |
| `RejectionLog`, `REJECTION_LOG_BURST`, `REJECTION_LOG_WINDOW_MS` | `security.py` | обмежений лог відмов (спільний для обох middleware) |
| `CatchUnhandled` | `errors.py` | 500 `INTERNAL_ERROR` усередині CORS для необробленого винятку обробника |
| `IdempotencyMiddleware`, `SAFE_METHODS`, `IdempotencyStore`, `DbIdempotencyStore`, `IdempotencyRecord`, `StoredResponse`, `IdempotencyStatus`, `request_fingerprint`, `skips_idempotency_store` | `idempotency.py` | обов'язковий `Idempotency-Key` і повтор відповіді; запуск Emergency Stop ключ вимагає, але в сховище не пише |
| `MAX_REQUEST_BODY_BYTES`, `MAX_STORED_RESPONSE_BYTES`, `KEY_MIN_LEN`, `KEY_MAX_LEN`, `IDEMPOTENCY_HEADER`, `REPLAYED_HEADER` | `idempotency.py` | межі: тіло запиту й збережена відповідь — по 1 MiB; ключ 16–128 символів |
| `AuditWriter`, `AuditWriter.from_settings(settings)`, `API_ACTOR` | `audit.py` | запис `audit_log` у транзакції викликача з маскуванням секретів |
| `ErrorCode`, `ErrorResponse`, `ApiError`, `install_error_handlers` | `errors.py` | єдиний формат помилок |
| `confirm_action`, `confirmation_headers`, `Confirmation`, `CONFIRM_TOKEN_HEADER`, `CONFIRM_PHRASE_HEADER`, `MAX_CONFIRM_TOKEN_LEN`, `MAX_CONFIRM_PHRASE_LEN`, `start_live_phrase`, `swap_live_phrase`, `rollback_live_phrase`, `resume_live_phrase`, `loosen_risk_phrase`, `approve_model_phrase`, `invalidate_trial_phrase`, `release_emergency_phrase`, `release_emergency_all_phrase`, `release_halt_phrase`, `reset_anchors_phrase` | `confirm.py` | підтвердження небезпечної дії людиною (T6.2, рішення 0054; розділ «Підтвердження людини») |
| `router`, `ResearchList`, `ResearchItem`, `ResearchDetailOut`, `GateOut`, `MetricOut` | `research.py` | дослідження ML Studio (T6.13, розділ «Дослідження ML Studio»): схеми відповіді й запуск `app/ml/research_summary.py` поза циклом подій |
| `ResearchCache`, `run_isolated`, `journal_fingerprint`, `RESEARCH_LOCK_TIMEOUT_MS`, `RESEARCH_STATEMENT_TIMEOUT_MS`, `RESEARCH_CONNECT_TIMEOUT_S`, `RESEARCH_SLOW_MS` | `research_cache.py` | кеш списку досліджень за відбитком журналу (`ApiContext.research_cache`, один на процес, лише в пам'яті), черга розрахунків по одному (`ResearchCache.run`) і розрахунок в окремому потоці з власним пулом, лише читання: `lock_timeout` 5000 мс, `statement_timeout` 30 000 мс, підключення 5 с |
| `ConfirmationGuard`, `GuardVerdict`, `CONFIRM_MAX_FAILURES`, `CONFIRM_LOCKOUT_MS` | `confirm_guard.py` | захист `CONFIRM_TOKEN` від перебору (рев'ю T6.2): 5 невдалих токенів поспіль — блок підтверджень на 900 000 мс (15 хв) за монотонним годинником; об'єкт — `ApiContext.confirm_guard`, лише в пам'яті процесу |
| `router`, `HealthResponse`, `HEALTH_DB_TIMEOUT_MS`, `HeartbeatResponse` | `system.py` | `GET /system/health`, `GET /system/heartbeat` (час останнього доставленого ping і `liveness_problems`; URL не віддається) |
| `DataDelayResponse`, `DataDelayItem`, `candle_delay_ms`, `load_data_delay` | `freshness.py` | `GET /system/data-delay`: відставання останньої закритої свічки торгового символу (`1h`) і кожного бота |
| `router`, `EmergencyStopStarted`, `EmergencyStopAllResult`, `EmergencyReleased`, `EmergencyReleaseAllResult` | `emergency.py` | запуск і вихід Emergency Stop (T6.2 3/4, розділ «Emergency Stop») |
| `ReconcileRequested`, `AlertsResponse`, `AlertItem`, `AlertAcknowledged`, `RECONCILE_REASON` | `system.py` | `POST /system/accounts/{id}/reconcile`, `GET /system/alerts`, `POST /system/alerts/{id}/ack` (T6.1, розділи нижче) |
| `AttentionResponse`, `AttentionItem`, `AttentionSource`, `AttentionAction`; `SPECS`, `SOURCES`, `FAIL_REASONS`; `Scope`, `MEMORY_READERS`, `DB_READERS` | `attention.py`; `attention_catalog.py`; `attention_sources.py` | `GET /system/attention` (T6.17, розділ нижче): збирання зі строками; каталог «код → важливість, довідка, дії» з наявних наборів; читачі джерел |
| `KeysResponse`, `AccountKeyCheck`, `KEYS_DB_TIMEOUT_MS` | `system.py` | `GET /system/keys` — статус перевірки ключів (T3.6); читання БД ≤ 5000 мс |
| `ProcessesResponse`, `ProcessOut`, `PROCESSES_DB_TIMEOUT_MS` | `system.py` | `GET /system/processes` (T6.18, b3-ui.md Е2): `backend` (сам торговий процес: `RUNNING`, поки тримає lock, інакше `UNKNOWN` `lock_not_held`; версія — `ApiContext.code_version`, визначена на старті API), `worker`, `collector` (`app/jobs/processes.py`: `RUNNING` / `NOT_RUNNING` / `UNKNOWN` з `reason`; версія й `job_kinds` — лише для `RUNNING`), `queued_unknown_kinds` — види в черзі, яких воркер не знає (`null`, якщо воркер не `RUNNING`). Лише читання БД ≤ 5000 мс, інакше 503 `DATABASE_UNAVAILABLE` |
| `ApiContext.key_statuses` (`KeyStatusReader`) | `context.py` | читач стану ключів: у процесі — `app.exchange.accounts.key_statuses` з `HOST_ID` і межею `keys_checked_since_ms` (старт роботи процесу, `serve_api`); у тестах — фейк |
| `ApiModel` | `base.py` | база всіх схем: `use_attribute_docstrings` — docstring під полем стає `description` у OpenAPI (розділ «Повнота OpenAPI») |
| `DecimalStr`, `PageLimit`, `PageCursor`, `BotIdPath`, `AccountIdPath`, `JobIdPath`, `PositionIdPath`, `OrderIdPath`, `BotIdFilter`, `AccountIdFilter`, `PositionIdFilter`, `SymbolFilter`, `MAX_PAGE_LIMIT`, `DEFAULT_PAGE_LIMIT`, `encode_cursor`, `decode_cursor`, `fetch_page`, `one_of`, `refusal_error`, `idempotency_key`, `audit_after` | `common.py` | спільні правила обробників (розділ «Спільні правила») |
| `router`, `AccountCreate`, `AccountOut`, `AccountListItem`, `AccountPage`, `AUDIT_ACTION_ACCOUNT_CREATE` | `accounts.py` | `POST/GET /system/accounts` (розділ «`/system/accounts`») |
| `router`, `RiskLimitsIn`, `RiskLimitsOut`, `RiskConfigOut`, `RiskConfigSaved`, `RiskStatusOut`, `EquityOut`, `EmergencyStopOut`, `AUDIT_ACTION_RISK_CONFIG_SAVE` | `risk.py` | група `/risk` (розділ «`/risk`»); послаблення — `risk.config.loosen` після `confirm_action` |
| `router`, `GapOut`, `GapPage`, `BackfillQueued`, `AUDIT_ACTION_DATA_BACKFILL`, `OrderFlowIn`, `OrderFlowQueued`, `OrderFlowEstimateOut`, `AUDIT_ACTION_DATA_ORDER_FLOW` | `data.py` | `GET /data/gaps`, `POST /data/backfill`, `POST /data/order-flow`, `GET /data/order-flow/estimate` (T6.18) |
| `router`, `ChartOut`, `load_chart`, `entry_candle_open_ms` | `chart.py` | `GET /data/chart`: закриті свічки (старіші першими) і позначки позицій символу |
| `router`, `ModelOut`, `ModelCard`, `ModelPage`, `TrialInvalidateIn`, `TrialInvalidated` | `ml_models.py` | `GET /models`, `GET /models/{version}`, `POST /models/{version}/approve`, `POST /models/trials/{id}/invalidate` (файл названо `ml_models`: `models.py` — таблиці API) |
| `router`, `JobOut`, `JobPage`, `job_out`, `AUDIT_ACTION_JOB_CANCEL`, `AUDIT_ACTION_JOB_RESTART` | `jobs.py` | `GET /jobs`, `GET /jobs/{id}`, `POST /jobs/{id}/cancel`, `POST /jobs/{id}/restart`; `JobOut.writes_journal` і `actions` (T6.18) |
| `router`, `BotOut`, `BotCard`, `BotPage`, `BotCreate`, `PendingModelRequest`, `ReleasableReason`, `AUDIT_ACTION_BOT_*` | `bots.py` | група `/bots` (розділ нижче) |
| `router`, `PositionOut`, `PositionPage` | `positions.py` | `GET /positions`, `GET /positions/{id}` |
| `router`, `OrderOut`, `OrderPage` | `orders.py` | `GET /orders`, `GET /orders/{id}` |
| `router`, `DecisionOut`, `DecisionPage` | `decisions.py` | `GET /decisions` — журнал `decision_log`, нові першими |
| `AuditLog`, `ApiIdempotencyKey` | `models.py` | таблиці `audit_log`, `api_idempotency_keys` |
| `AUDIT_ACTION_RISK_LOOSEN`, `AUDIT_ACTION_EMERGENCY_RELEASE`, `AUDIT_ACTION_MODEL_APPROVE`, `AUDIT_ACTION_TRIAL_INVALIDATE` | `models.py` | дії, що підтверджують небезпечні зміни (`risk.config.loosen`, `emergency.release`, `model.approve`, `trial.invalidate`) |
| `AUDIT_ACTION_EMERGENCY_STOP`, `AUDIT_ACTION_EMERGENCY_STOP_ALL` | `models.py` | запуск Emergency Stop з API без `confirmed` (`emergency.stop`, `emergency.stop_all`); на них ніхто не посилається |
| `UNVERIFIABLE_CONFIRM_ACTION` | `app/exchange/accounts.py` | `keys.unverifiable_confirmed` — людина з терміналу підтвердила, що в ключа з результатом `UNVERIFIABLE` немає права виводу (`app/keys.py`, `actor = cli`, `confirmed = true`, `target` = відбиток ключа, набору дозволів і ознаки «лише читання»; запис іншого `actor` допуску не дає; рішення 0032). Через API не пишеться |
| `AUDIT_ACTION_BOT_START_LIVE` | `models.py` | `bot.start.live` — підтвердження старту Live-бота людиною (T5.1, рішення 0045): `bot_id` — бот, `target` — `model_version`; `bot_starts.confirmed_audit_id` (`UNIQUE`), не старший 10 хв (тригер `ctb_require_confirmed_audit('bot.start.live', 'bot_start')`, міграція 0012; перевіряє й `bot_control.start_bot`). Пише `POST /bots/{id}/start` Live після `confirm_action` (T6.2) |
| `AUDIT_ACTION_BOT_MODEL_SWAP_LIVE` | `models.py` | `bot.model.swap.live` — підтвердження призначення pending-моделі Live-бота або відкату (T5.4, рішення 0047): `bot_id` — бот, `target` — нова `model_version`; `bot_model_swaps.confirmed_audit_id` (`UNIQUE`), не старший 10 хв (тригер `ctb_require_confirmed_audit('bot.model.swap.live', 'bot_start')`, міграція 0014; перевіряє й `bot_control.set_pending_model` / `rollback_model`). Пише `PUT /bots/{id}/pending-model` і `POST …/rollback` Live після `confirm_action` (T6.2); `request.kind` — `SET` / `ROLLBACK` |
| `AUDIT_ACTION_BOT_PAUSE_REASON_RELEASE_LIVE` | `models.py` | `bot.pause_reason.release.live` — підтвердження ручного зняття причини паузи Live-бота (T6.2): `bot_id`, `account_id`, `target` = `<причина>@<bots.version>`; перевіряє `bot_control.release_pause_reason` (тригера БД немає), не старший 10 хв, одноразовий (зняття змінює `bots.version`). Пише `DELETE /bots/{id}/pause-reasons/{reason}` Live після `confirm_action` |
| `AUDIT_ACTION_FORCE_TAKEOVER` | `models.py` | `instance.force_takeover` — ручне перехоплення single-instance lock торгового процесу (пише `app/core/instance_lock.py` до завершення сесії-власника, `actor = cli`, `confirmed = true` після введення `TAKEOVER` у терміналі; ні на що не посилається) |

## Безпека запиту (порядок middleware, зовні → всередину)

1. `ServerErrorMiddleware` (Starlette) — запасний 500 лише для збою самих зовнішніх middleware.
2. **`LocalOriginGuard`** (HTTP і WebSocket):
   - `Host` рівно `127.0.0.1:<API_PORT>` або `localhost:<API_PORT>` (без урахування регістру); інший домен (DNS
     rebinding), інший порт, без порту, відсутній чи дубльований `Host` → 403 `HOST_NOT_ALLOWED`;
   - `Origin`, якщо є, — точно один і точно з `API_ALLOWED_ORIGINS` (інакше, зокрема `null`, → 403
     `ORIGIN_NOT_ALLOWED`, у тому числі для CORS-preflight);
   - без `Origin`, але `Sec-Fetch-Site` = `cross-site`/`same-site` (браузерний no-cors запит з іншої сторінки) → 403;
     без обох заголовків (curl, скрипти) — далі за токеном;
   - кожна HTTP-відповідь отримує `Cache-Control: no-store`, `X-Content-Type-Options: nosniff`;
   - WebSocket відхиляється закриттям `1008` до accept (сервер відповідає 403).
3. **`CORSMiddleware`** (Starlette): лише `API_ALLOWED_ORIGINS`; методи `GET, POST, PUT, PATCH, DELETE`; заголовки
   `Authorization`, `Content-Type`, `Idempotency-Key`; expose `Idempotency-Replayed`; **без** credentials (кук немає) і без
   Private Network Access; `max-age` 600 с. Відповідає на preflight без токена.
4. **`CatchUnhandled`** (`errors.py`) — необроблений виняток обробника → 500 `INTERNAL_ERROR` без подробиць,
   **з** CORS і `no-store` (інакше UI бачив би «мережеву помилку» і не відрізнив би її від «результат невідомий»);
   трасування — один маскований запис `api_unhandled_exception`, виняток далі не перекидається.
5. **`BearerAuth`**: `Authorization: Bearer <API_TOKEN>` (схема без урахування регістру, рівно один пробіл);
   немає → 401 `AUTH_REQUIRED`, інша схема/значення/два заголовки → 401 `AUTH_INVALID`, обидва з
   `WWW-Authenticate: Bearer`. Порівняння SHA-256 дайджестів через `hmac.compare_digest`. Токен у query не приймається.
   Стоїть усередині CORS, тож UI бачить 401. WebSocket: `Authorization: Bearer`, якщо заголовок є (не браузер),
   або рівно один підпротокол `tb.token.<base64url>` (браузер). Токен у query — `AUTH_INVALID`, навіть якщо інший
   спосіб валідний. Підпротокол із токеном зі scope прибирається до обробника і в відповіді не повторюється
   (рішення 0055, розділ «WebSocket UI»).
6. **`IdempotencyMiddleware`** — нижче. Стоїть після автентифікації: неавтентифікований запит не займає ключ.
7. Роутер. Swagger UI / ReDoc вимкнені (вантажать JS з CDN в origin API); `/openapi.json` — лише з токеном.

Відмови пишуться в лог `api_request_rejected` (WARNING: `reason`, метод, шлях, клієнт; для `Host`/`Origin` — їхні
значення до 200 символів), значення `Authorization` — ніколи. Будь-яка сторінка в браузері може слати відхилені
запити в циклі, тому лог обмежено (`RejectionLog`): не більше `REJECTION_LOG_BURST` = 20 записів за
`REJECTION_LOG_WINDOW_MS` = 60 с, решта рахується за кодом причини й підсумовується одним
`api_request_rejected_suppressed` (`counts`) на першому запиті (будь-якому) після закінчення вікна. Відмови 401/403
мають `Connection: close` — відхилений клієнт не тримає keep-alive сокет. Ліміту з'єднань (`limit_concurrency`)
**немає** свідомо: uvicorn рахує й простійні з'єднання, тож чужа сторінка могла б вичерпати ліміт і відрізати UI
(зокрема Emergency Stop) відповіддю 503. Успішні запити — `api_request` (DEBUG: статус, `duration_ms`).

## WebSocket UI (`/ws`, T6.3, рішення 0055)

Браузер не вміє задати `Authorization` на WebSocket і не кладе токен у URL (він потрапив би в логи й історію).
Клієнт оголошує два підпротоколи: `tb.v1` і `tb.token.` + base64url UTF-8 токена без символів `=` на кінці
(`/` і `=` у token68 заборонені в імені підпротоколу RFC 6455). Сервер обирає у відповіді лише `tb.v1`, якщо клієнт
його запропонував; підпротокол із токеном не обирається і зі scope прибирається. `Origin` — як для HTTP
(`API_ALLOWED_ORIGINS`, за замовчуванням `http://127.0.0.1:5173`). Без токена або з чужим — закриття `1008` до accept.

Кадри — текст, JSON. Клієнт → сервер: `{"op":"subscribe","channel":"prices"}`, `unsubscribe` з тим самим полем,
`{"op":"ping"}`. Сервер → клієнт: `subscribed` / `unsubscribed` (`channel`, `ts_ms`), `pong` (`ts_ms`),
`error` (`code` = `UNKNOWN_CHANNEL` або `BAD_MESSAGE`, `message`, `ts_ms`), `event` (`channel`, `ts_ms`, `data`).
`data` — JSON без `float` (гроші й ціни — рядки). Повторна підписка на той самий канал не дублює події.
`publish` синхронний і не чекає сокета. Події кладе `UiFeed` (`sources.py`) з циклу подій того самого процесу:
`serve_api(hub=)` отримує хаб, створений у `app/__main__.py` до старту API. Формат `data` — нижче. OpenAPI
вебсокет не описує (FastAPI не вміє); HTTP-дзеркала кадрів немає.

Backpressure: черга на клієнта `CLIENT_QUEUE_MAX` = 32 кадри, кадр не більший за `MAX_EVENT_BYTES` = 65 536 байт.
Спалах, поки відправка не застрягла на сокеті, витісняє старі кадри й лишає найновіші. Якщо відправка вже чекає
сокет, а черга повна — клієнт закривається з кодом `4001` (`slow consumer`) і знімається з підписок; видавець
на це не чекає. Бінарний кадр або текст довший за `MAX_CLIENT_MESSAGE_CHARS` = 4096 — закриття `4002`.
Вхід із боку uvicorn: `ws_max_size` = 4096, `ws_max_queue` = 8, без per-message-deflate. Ліміту числа з'єднань
немає з тієї самої причини, що й `limit_concurrency` (чужа сторінка не повинна відрізати UI).

## Дані каналів (T6.3)

Канал — потік **змін**, не знімок на момент підписки. Рядок, який уже був, коли стрічка стартувала, кадром не
приходить: його віддає REST. Подія `event.data` — один об'єкт (для `alerts` — знімок списку). Гроші й ціни —
рядки, як у REST; `float` у кадрі немає (у `jobs.params` / `jobs.result` число з дробовою частиною теж стає
рядком). Час — мс UTC.

| Канал | Звідки | `data` |
| --- | --- | --- |
| `bots` | таблиця `bots` після коміту (`updated_at_ms`, `version`) | ті самі поля, що елемент `GET /bots` (`BotOut`) |
| `positions` | таблиця `positions` | елемент `GET /positions` (`PositionOut`) |
| `orders` | таблиця `orders` | елемент `GET /orders` (`OrderOut`) |
| `jobs` | таблиця `jobs` (воркер — інший процес, хаба не має) | елемент `GET /jobs` (`JobOut`). Активні (`QUEUED`/`RUNNING`) і щойно завершені; повтор того самого стану не шлеться, зміна `progress` чи heartbeat — шлеться |
| `alerts` | `AlertCenter.active_critical()` (пам'ять, без таблиці) | `{"alerts":[…]}` — повний список активних CRITICAL, поля як `AlertItem`. Порожній список — усі минули. Без `TELEGRAM_*` центру немає, канал мовчить |
| `prices` | `PositionUpdate` приватного потоку, якщо позиція ненульова (`TradingRuntime.on_mark` → `note_mark`) | `{"mode","symbol","mark","ts_ms"}`: `mark` — рядок, `ts_ms` — час кадру біржі, `mode` — `demo`/`testnet`/`live`. Той самий mark підряд не повторюється. Закрита позиція mark не несе, окремої підписки на котирування немає |

Опитування БД і знімка сповіщень — кожні `UI_FEED_POLL_MS` = 500 мс, один прохід не довше `UI_FEED_QUERY_TIMEOUT_S`
= 2 с. Mark не чекає цього інтервалу. Збій проходу — `ui_feed_poll_failed`, стрічка і торгівля живуть далі.
Зіпсований рядок — `ui_row_unreadable` (без тіла) і пропуск, доки рядок не зміниться. Кадр, який не зібрати в JSON
без `float`, — `ui_event_not_json`, видавець не падає.

## Ідемпотентність (`Idempotency-Key`)

Без ключа проходять лише `GET`/`HEAD`/`OPTIONS`; інший метод, крім `POST`/`PUT`/`PATCH`/`DELETE` (`TRACE`, `post`, …),
→ 405 `METHOD_NOT_ALLOWED` ще до обробника. Кожен `POST`/`PUT`/`PATCH`/`DELETE` мусить мати рівно один заголовок `Idempotency-Key` (16–128 символів
`[A-Za-z0-9_.:-]`; UI — UUID на кожну дію людини): немає → 400 `IDEMPOTENCY_KEY_REQUIRED`, некоректний → 400
`IDEMPOTENCY_KEY_INVALID`. Тіло читається повністю (> 1 MiB → 413 `REQUEST_TOO_LARGE`, без виконання), відбиток
запиту — SHA-256 методу, шляху, query і тіла. Запис `IN_PROGRESS` комітиться в `api_idempotency_keys` **до** виконання
обробника (сховище недоступне → 503 `IDEMPOTENCY_STORE_UNAVAILABLE`, дію не виконано). Ключ доступний обробнику як
`request.state.idempotency_key` (для `audit_log`).

| Наявний запис з цим ключем | Відповідь |
| --- | --- |
| немає | обробник виконується; відповідь (статус, заголовки без `content-length`, тіло ≤ 1 MiB) → `COMPLETED` |
| інший відбиток (метод, шлях, query чи тіло) | 422 `IDEMPOTENCY_KEY_REUSED` |
| `COMPLETED` | збережена відповідь + `Idempotency-Replayed: true` (зокрема збережені 4xx) |
| `IN_PROGRESS`, запит якого зараз у цьому процесі (у `begin()` або виконується; лічильники в пам'яті) | 409 `IDEMPOTENCY_REQUEST_IN_PROGRESS` |
| `FAILED` або будь-який інший `IN_PROGRESS` (упалий процес, скасований обробник, не записаний підсумок) | 409 `IDEMPOTENCY_RESULT_UNKNOWN` |

- Необроблений виняток обробника → `FAILED` (500 клієнту); відповідь, яку не можна зберегти (> 1 MiB, неповна), → `FAILED`.
  Скасування обробника (зупинка процесу) лишає `IN_PROGRESS` — повтор отримує «невідомо» (і до, і після рестарту).
- Невідомий результат **ніколи** не виконується повторно з тим самим ключем: людина перевіряє стан і повторює дію з
  новим ключем (як `SUBMISSION_UNKNOWN` для ордерів).
- Збій запису підсумку → ERROR `idempotency_result_not_stored`, клієнт отримує відповідь, запис лишається
  `IN_PROGRESS` → повтор отримає 409 `IDEMPOTENCY_RESULT_UNKNOWN` (fail-closed).
- Ключі не протухають і не видаляються (обсяг команд UI мізерний).
- **Виняток (T6.2 3/4, рішення 0054 п. 10):** `POST /system/emergency-stop` і
  `POST /system/accounts/{id}/emergency-stop` ключ вимагають, але рядок у сховище не пишуть (`skips_idempotency_store`).
  Повтор продовжує активний запуск; недоступне сховище зупинку не блокує. Вихід (`…/release`) сховище використовує
  як усі інші змінюючі запити. Лог — `idempotency_store_skipped`.
- Події логу: `idempotency_key_missing`, `idempotency_key_invalid`, `idempotency_request_too_large`,
  `idempotency_client_disconnected`, `idempotency_store_unavailable`, `idempotency_key_reused`, `idempotency_replayed`,
  `idempotency_request_in_progress`, `idempotency_result_unknown`, `idempotency_response_not_storable`,
  `idempotency_result_not_stored` (з `idempotency_key`, методом і шляхом).

## Помилки (`errors.py`)

Тіло: `{"error": {"code": "<ErrorCode>", "message": "<текст українською>", "details": ...}}` (`details` — лише якщо є,
напр. для `VALIDATION_ERROR`: `loc`, `type`, `msg` без введених значень). OpenAPI описує 401/403 для кожної
операції, 400/409/413/422/503 для змінюючих і 422 для читання з параметрами; 422 — схемою `ErrorResponse` (схеми FastAPI `HTTPValidationError`
прибрано).

| Код | HTTP | Коли |
| --- | --- | --- |
| `HOST_NOT_ALLOWED` | 403 | `Host` не loopback з портом API |
| `ORIGIN_NOT_ALLOWED` | 403 | `Origin` не з allowlist або крос-сайтовий запит без `Origin` |
| `AUTH_REQUIRED` / `AUTH_INVALID` | 401 | немає / неправильний токен |
| `IDEMPOTENCY_KEY_REQUIRED` / `IDEMPOTENCY_KEY_INVALID` | 400 | немає / некоректний ключ |
| `IDEMPOTENCY_KEY_REUSED` | 422 | ключ уже використано для іншого запиту |
| `IDEMPOTENCY_REQUEST_IN_PROGRESS` / `IDEMPOTENCY_RESULT_UNKNOWN` | 409 | див. таблицю ідемпотентності |
| `IDEMPOTENCY_STORE_UNAVAILABLE` | 503 | БД недоступна до виконання — дію не виконано |
| `REQUEST_TOO_LARGE` | 413 | тіло > 1 MiB |
| `VALIDATION_ERROR` | 422 | параметри не пройшли валідацію |
| `NOT_FOUND` / `METHOD_NOT_ALLOWED` / `HTTP_ERROR` | 404 / 405 / інший | помилки роутера; 405 — і для невідомого небезпечного методу |
| `INSTANCE_LOCK_LOST` | 503 | `require_instance_lock`: lock втрачено, процес завершується |
| `DATABASE_UNAVAILABLE` | 503 | БД не підключено до API (`ApiContext.sessions is None`, усі групи з БД) або обробник лише на читання не дочекався БД (`GET /system/keys`, `KEYS_DB_TIMEOUT_MS`). Збій БД посеред запиту іншої групи — 500 `INTERNAL_ERROR` (відображення в 503 — відкрите питання, `docs/ai/TASKS.md` розділ 5) |
| `TRADING_UNAVAILABLE` | 503 | API без торгового процесу (`ApiContext.trading is None`) |
| `ACCOUNT_NOT_ASSEMBLED` | 409 | `POST /system/accounts/{id}/reconcile`: акаунта немає серед зібраних цим процесом (не існує, чужий `HOST_ID`, ключ не пройшов перевірку) |
| `ALERTS_UNAVAILABLE` | 503 | центру сповіщень немає (без `TELEGRAM_*`; центр без Telegram — T6.3) |
| `ALERT_NOT_FOUND` | 404 | сповіщення минуло або було до рестарту |
| `BOT_NOT_FOUND` / `ACCOUNT_NOT_FOUND` / `MODEL_NOT_FOUND` / `POSITION_NOT_FOUND` / `ORDER_NOT_FOUND` | 404 | сутності немає (`ACCOUNT_*`/`MODEL_*` — у тілі `POST /bots`) |
| `COMMAND_REFUSED` | 409 | доменна команда відхилена (`BotControlRefused`); `details`: `command`, `reason` (код `app/trading/bot_control.py`: `not_stopped`, `symbol_busy`, `position_open`, `account_not_assembled`, `trading_blocked`, `model_not_tradable`, `trial_invalidated`, `model_market_differs`, `locked` …) або дія над моделлю чи спробою (розділ «`/data`, `/models`, `/jobs`») і деталі відмови (без секретів). Стан не змінено |
| `CONFIRMATION_REQUIRED` | 403 | дія потребує підтвердження людини: немає `X-Confirm-Token`/`X-Confirm-Phrase` (`details`: `action`, `phrase` — фраза, яку набирає людина) або домен відповів `confirmation_required` (стан бота змінився між читанням обробника й операцією; `details.action` і `details.phrase` — за свіжим рядком бота); `PUT /risk/…/config` з послабленням — ті самі `action`/`phrase` і ще `details.reason = risk_loosening_unconfirmed`, `loosened_fields`; чинну версію не прочитати — `reason = risk_previous_unreadable` і `unreadable_version` |
| `CONFIRMATION_INVALID` | 403 | токен чи фраза не збіглися (без підказки, що саме), або домен відхилив підтвердження (`confirmation_rejected`: чуже, старше 10 хв, використане, стан бота змінився) — підтвердити ще раз з новим `Idempotency-Key` |
| `CONFIRMATION_UNAVAILABLE` | 503 | `CONFIRM_TOKEN` не задано — небезпечні дії вимкнені (решта API працює) |
| `CONFIRMATION_LOCKED` | 429 | підтвердження тимчасово заблоковані після `CONFIRM_MAX_FAILURES` (5) невдалих токенів поспіль (`confirm_guard.py`); `details.retry_after_ms` і заголовок `Retry-After` (с); під блокуванням і правильний токен не звіряється |
| `JOB_NOT_FOUND` / `RISK_CONFIG_NOT_FOUND` / `TRIAL_NOT_FOUND` | 404 | задачі немає / в акаунта немає жодної версії `risk_config` / спроби журналу немає |
| `RISK_CONFIG_INVALID` | 409 | чинну версію `risk_config` не прочитати; `details.version` — її номер. Виправити — `PUT …/config` з підтвердженням |
| `ACCOUNT_EXISTS` / `HOST_ID_NOT_CONFIGURED` | 409 | `POST /system/accounts`: назва чи набір ключів (режим) зайняті / на комп'ютері не задано `HOST_ID` |
| `INTERNAL_ERROR` | 500 | необроблений виняток |

## `GET /system/health`

200 `{"status": "ok", "time_ms", "uptime_ms", "checks": {"instance_lock": true, "database": true}}`; lock втрачено або
`SELECT 1` не пройшов за `HEALTH_DB_TIMEOUT_MS` = 2000 мс → 503 з `"status": "degraded"` і тими самими полями (текст
помилки БД назовні не віддається; у лог — `api_health_db_failed` з типом помилки). Потрібен токен.

## `GET /system/keys`

200 `{"host_id", "accounts": [{"account_id", "name", "mode", "allowed_host_id", "key_check_result", "key_check_at_ms",
"reason", "warnings", "unverifiable_confirmed", "trading_block"}]}` — по рядку на кожен акаунт `exchange_accounts`
(ТЗ §14, §16). Лише результат: ключа, секрету й відбитка ключа у відповіді немає. `key_check_result` — `OK` /
`WITHDRAW_ENABLED` / `KEY_MISSING` / `UNVERIFIABLE` / `KEY_INVALID` / `READ_ONLY` / `TRADE_PERMISSION_MISSING` /
`CHECK_FAILED` або `null` (ще не перевірявся); невідоме значення показується як `CHECK_FAILED`. `reason` — машинний код,
для `TRADE_PERMISSION_MISSING` — `missing_trade_permission:…` з відсутніми дозволами; `warnings` самі не блокують
(перелік — `app/exchange/README.md`). `trading_block` — чому боти акаунта не стартують на
цьому комп'ютері (`TradingBlock`: `HOST_ID_MISMATCH`, `KEY_SET_MISMATCH`, `KEY_NOT_CHECKED`,
`UNVERIFIABLE_NOT_CONFIRMED`, `KEY_CHECK`), `null` — допущений; та сама логіка, що й `account_trading_block`:
результат попереднього запуску процесу або для іншого ключа, ніж у `.env`, показується, але дає `KEY_NOT_CHECKED`.
БД не відповіла за `KEYS_DB_TIMEOUT_MS` = 5000 мс — 503 `DATABASE_UNAVAILABLE`; інший збій читання — 500
`INTERNAL_ERROR` без тексту. Лише читання: `Idempotency-Key` не потрібен. Потрібен токен.

## `POST /system/accounts/{account_id}/reconcile` (T6.1)

Тригер звірки акаунта (`AccountStream.trigger("api_request")`): покоління звірки `+1`, боти акаунта → `RECONCILING`, нові
входи заблоковані, доки звірка не підтвердить нове покоління; після цього боти повертаються в попередній стан (ТЗ §6.1,
§11). 202 `{"account_id", "requested": true}` — тригер прийнято; результат звірки видно в статусах ботів і в логах.
Акаунт, якого процес не зібрав, — 409 `ACCOUNT_NOT_ASSEMBLED`, нічого не змінюється. Дія лише зменшує ризик, тому не
потребує підтвердження людини і `require_instance_lock`; запис — лог `api_reconcile_requested` (з `idempotency_key`) і
`audit_log` `account.reconcile` (T6.17, рішення власника П7) після прийнятого запиту. Повтор того самого
`Idempotency-Key` другого рядка не дає, 409 і 503 — жодного. Збій запису аудиту — помилка в лозі, а не відмова: звірку
вже запущено, і вона лише блокує входи. Потрібні токен і `Idempotency-Key`.

## `GET /system/attention` (T6.17, рішення 0075)

Що потребує уваги, одним запитом: пункти «код → важливість → об'єкт → дії» і стан **кожного** джерела. Лише читає; біржу
не викликає. Відповідає 200 і тоді, коли БД чи торговий процес недоступні: такі джерела мають `checked: false` і
`reason` (`FAIL_REASONS`), решта відповідає. `all_clear` — лише коли всі джерела перевірено, пунктів немає і є хоча б
один акаунт. Акаунтів у БД немає — `no_accounts: true`. Тексти — у `help.uk.json` за `help_id` (`label`, `short`,
`action`).

| Джерело | Пункти |
| --- | --- |
| `protection` | захист зібраного акаунта погіршений (пам'ять PPM) — навіть коли в БД позиція `PROTECTED` |
| `positions` | відкриті позиції не `PROTECTED`; виконаний вхід без позиції (`unlinked_entries`); час закриття минув або його не порахувати (`scan_time_stops`) |
| `orders` | `SUBMISSION_UNKNOWN`; `SUBMITTING`, старший за поріг; вхід бота, живий довше за `entry_timeout_s` |
| `risk` | `RESTRICTED`, `HALTED`, активний Emergency Stop, немає `system_state`; лімітів немає (`RISK_CONFIG`) або рядок зіпсовано (`RISK_CONFIG_INVALID`); обидва ведуть на «Ризики» |
| `bots` | `ERROR`, причини пауз, `EMERGENCY_STOP` без активного запуску (`WARNING`), задовгі `STARTING` і `RECONCILING`, призначену модель не застосовано (`MODEL_SWAP_OVERDUE`): бот уже має угоду за сигналом після запиту або вільний від угод дві свічки (відлік — не раніше старту процесу); у `STOPPED` — лише `UNKNOWN_POSITION` і `FOREIGN_HOST_ORDERS` |
| `entry_blocks` | звірку не підтверджено чи застаріла (і без ботів, якщо є відкрита позиція), знімок капіталу застарів, правила пари (`entry_block`) — пороги `RiskGate`; угоду не оцінено (`CORRIDOR_PENDING`) |
| `entry_gaps` | прогалини, що блокують наступний вхід бота (`blocking_entry_gap`) |
| `keys` | `trading_block` свого акаунта; чужий Live — «керує інший комп'ютер»; свій Live без `HEARTBEAT_URL` |
| `liveness` | `liveness_problems`, ping не доходить або heartbeat не стартував, lock процесу втрачено. `no_own_accounts` на машині розробки — `INFO` |
| `clock` | причини блоку годинника (`ClockBlockReason`) |
| `processes` | воркер (`WARNING`) чи колектор (`INFO`) не працює або стан невідомий; у черзі задача, якої воркер не знає |
| `data_delay` | свічок ряду бота немає або вони запізнюються (`candles_late`) |
| `jobs` | `FAILED` за останню добу, згруповані за видом і помилкою |
| `alerts` | активні CRITICAL центру сповіщень, разом із підтвердженими |

- **Свої акаунти** — один фільтр (`Scope.own`, `allowed_host_id = HOST_ID`). `HOST_ID` не задано — джерела акаунтів
  `host_id_missing`, а не «порожньо».
- **Час:** джерела з пам'яті читаються першими й без БД. На БД — `SOURCE_DB_TIMEOUT_MS` на джерело й
  `ATTENTION_DB_TIMEOUT_MS` разом. Перевірено наживо: штатно медіана 33 мс, за завислої БД — 5,0 с.
- **Запас на штатну роботу** — `SETTLE_GRACE_MS`: закриття за часом, скасування входу й оцінка угоди починаються після
  своєї межі, тож пунктом стають лише через хвилину. Це менше за строк, через який забувається підтверджений CRITICAL.
- **Невідомий код** — `CRITICAL` зі спільним `help_id` `status.attention.unknown`, а не пропуск.
- **Межі, про які треба пам'ятати.** У `text` пунктів `alerts` бувають суми (той самий текст віддає `/system/alerts`,
  секрети замасковано). Блоку входів за живим тикером агрегат не бачить: `RiskGate` перевіряє його лише в мить входу.
  Після «Підтвердити» пункт `alerts` без нових подій зникає, хоч стан може тривати. Для подій, що пишуться раз на
  серію, його тримає інше джерело — таблиця в журналі `docs/ai/tasks/T6.17.md`; нова така подія потребує рядка там і
  свого пункту. Без `TELEGRAM_*` центру немає: `alerts` — `unavailable`, тож `all_clear` не буває. Розкладу рутини
  серед джерел ще немає.
  > Заплановано: T6.20

## `GET /system/alerts` і `POST /system/alerts/{alert_id}/ack` (T6.1)

Список CRITICAL-сповіщень, що тривають, у центрі сповіщень (ТЗ §12; стан у пам'яті процесу): `{"alerts": [{"alert_id",
"key", "text", "acknowledged", "deliveries", "occurrences"}]}`. `text` проходить те саме маскування секретів, що й
повідомлення в Telegram (`AlertCenter.active_critical`); збій маскування — текст прихований. «Підтвердити» (`ack`) лише
зупиняє повтори — торгівля, захист і статуси ботів не змінюються; 200 `{"alert_id", "acknowledged": true}`, невідоме
сповіщення — 404 `ALERT_NOT_FOUND`, `alert_id` поза `^[A-Za-z0-9]{1,64}$` — 422. Без центру (немає `TELEGRAM_*`) обидва
ендпоінти — 503 `ALERTS_UNAVAILABLE`. `audit_log` не пишеться (дія не небезпечна), лог `api_alert_acknowledged`.

## Emergency Stop (T6.2, частина 3)

Запуск лише зменшує ризик: підтвердження людини немає, `audit_log` без `confirmed` (`emergency.stop` /
`emergency.stop_all`). Вихід знову відкриває входи — лише з фразою і токеном. Акаунти — цього `HOST_ID`
(інший комп'ютер — 409 `foreign_host`).

| Ендпоінт | Дія | Відповідь |
| --- | --- | --- |
| `GET /system/accounts/{id}/emergency-stop/steps` | журнал `emergency_steps` активного запуску: останні 48 спроб, від старіших до новіших; довгий текст помилки не віддається | `EmergencyStepsOut` (`truncated`, `steps`) |
| `POST /system/accounts/{id}/emergency-stop` | крок 1, тригер `UI`; повтор продовжує той самий запуск | 202 `EmergencyStopStarted` |
| `POST /system/emergency-stop` | те саме для кожного акаунта цього комп'ютера; цикл під `asyncio.shield` | 202 `EmergencyStopAllResult` (`started`, `failed`) |
| `POST /system/accounts/{id}/emergency-stop/release` | `release_emergency_stop` після `RELEASE EMERGENCY <назва>` | `EmergencyReleased` (`stopped`, `left`, `abandoned`) |
| `POST /system/emergency-stop/release` | вихід кожного активного запуску цього комп'ютера, свій аудит на акаунт, фраза `RELEASE EMERGENCY ALL` | `EmergencyReleaseAllResult`; частково — 409 `partial` |

Запуск не вимагає зібраного акаунта. Задачу шукає `_LateWaker` у мить `wake`. Немає задачі — запуск записано,
у відповіді `unattended` (позиції закрити на біржі; входи вже заблоковано). Сховище ключів ідемпотентності для запуску не використовується (розділ «Ідемпотентність»). Вихід
і ручні дії ризику читають біржу лише адаптером зібраного акаунта; не зібраний — 409 `ACCOUNT_NOT_ASSEMBLED` до
діалогу. Lock втрачено — 503 до запису аудиту виходу. `EmergencyReleaseRefused.problem` → `details.reason`;
`confirmation_rejected` → 403 `CONFIRMATION_INVALID`. `left` — боти, що лишились `EMERGENCY_STOP`. `HALTED` вихід
не знімає.

## Повнота OpenAPI (T6.1, частина 4)

Схема `create_app(ctx).openapi()` — єдине джерело для TS-типів UI (`python -m app.api.schema_export`, далі `npm run gen:api` → `src/api/schema.ts` і `src/help/openapi-fields.json`) і довідки полів (`<FieldHelp>` читає default і діапазон з цього файлу, не з тексту), тож її повноту
перевіряє `tests/api/test_openapi_complete.py` для всіх груп (допоміжні `/test/*` фікстури не рахуються):

- кожна операція має `summary`; 401/403/503 — завжди, 400/409/413/422 — для змінюючих, 404 — для шляху з `{id}` (крім
  `reconcile`: акаунт не шукається в таблиці), 422 — для будь-якої операції з параметрами; усі 4xx/5xx мають опис і
  схему `ErrorResponse` (єдиний виняток — 503 `/system/health`, тіло якого — `HealthResponse`);
- кожен параметр шляху й запиту має опис (спільні типи в `common.py`: `BotIdPath`, `SymbolFilter`, …), а вільний
  текст — патерн, довжину чи перелік;
- кожне поле кожної схеми має `description` — docstring під полем (`ApiModel`), `Field(description=…)` або, для
  `RiskLimits*`, опис у `app/risk/limits.py` (одне джерело default, діапазонів і описів);
- у тілах запитів необов'язкове поле має `default` (або `null`), число — діапазон, рядок — довжину, патерн чи перелік,
  зайві поля відхиляються (`additionalProperties: false`), гроші приймаються рядком;
- усі `$ref` ведуть на наявні схеми (читання з параметрами раніше мало `$ref` на прибрану `HTTPValidationError`).

Нове поле схеми без опису або новий параметр без `description` ламає цей тест.

## Спільні правила (`common.py`, T6.1)

- **Гроші, ціни, кількості** у JSON — рядок без експоненти (`DecimalStr`: `65000.50`, `1E+3` → `1000`); `float` у
  відповіді втратив би точність. Час — `int` мс UTC.
- **Пагінація курсором**: `limit` 1–`MAX_PAGE_LIMIT` (500, за замовчуванням 100), `cursor` — `next_cursor`
  попередньої сторінки. Порядок «нові першими»: `(час створення, id)` за спаданням; `next_cursor = null` — остання
  сторінка. Курсор — непрозорий рядок (позиція в списку, не секрет); чужий чи зіпсований — 422 `VALIDATION_ERROR`.
  Тип `id` у курсорі (UUID, ціле чи текст — `data_gaps.id`, `models.model_version`) `fetch_page` бере з типу стовпця,
  тож курсор іншого списку відхиляється.
  Фільтри — query-параметри з набором значень зі схеми БД (`pattern`); невідоме значення — 422.
- **Відмова команди** (`BotControlRefused`) → відповідь: `bot_not_found` → 404 `BOT_NOT_FOUND`,
  `confirmation_required` → 403 `CONFIRMATION_REQUIRED`, інші `confirmation_*` → 403 `CONFIRMATION_INVALID`, решта →
  409 `COMMAND_REFUSED` з `details.reason` (`command` і `reason` не перекриваються деталями домену). Стан бота не
  змінюється.
- **Аудит після дії**: `audit_after(request, sessions, action=…)` — окрема транзакція для дій, чия доменна операція
  має власну транзакцію (збій запису лише в лог `api_audit_write_failed`); решта дій пише `AuditWriter` у тій самій
  транзакції, що й зміна.
- Обробники з БД беруть сесії через `db_sessions(request)` у тілі, після валідації запиту: без БД — 503
  `DATABASE_UNAVAILABLE`.

## Підтвердження людини (`confirm.py`, T6.2, рішення 0054)

`API_TOKEN` доводить лише, що запит прийшов з UI. Небезпечна дія потребує ще й людини: у діалозі підтвердження вона
вводить `CONFIRM_TOKEN` (окремий секрет з `.env`, ≠ `API_TOKEN`; UI його не зберігає) і набирає фразу дії. Обидва
значення йдуть заголовками **в тому самому запиті**, що й дія:

- `X-Confirm-Token` — токен (≤ `MAX_CONFIRM_TOKEN_LEN` = 512 символів, довше — 422 без значення у відповіді);
- `X-Confirm-Phrase` — фраза в percent-кодуванні UTF-8 (`encodeURIComponent`; версія моделі — довільний текст, а
  заголовок — лише latin-1), ≤ `MAX_CONFIRM_PHRASE_LEN` = 1024; пробіли нормалізуються, регістр — ні.

| Дія | Фраза | `audit_log` (підтвердження) |
| --- | --- | --- |
| старт Live-бота | `START LIVE <symbol> <model_version>` | `bot.start.live`, `target` = модель |
| pending-модель Live | `SWAP LIVE <symbol> <model_version>` | `bot.model.swap.live`, `target` = нова модель, `request.kind = SET` |
| відкат моделі Live | `ROLLBACK LIVE <symbol> <previous_model_version>` | `bot.model.swap.live`, `target` = попередня модель, `request.kind = ROLLBACK` |
| зняття причини паузи Live-бота | `RESUME LIVE <symbol> <reason>` | `bot.pause_reason.release.live`, `target` = `<reason>@<bots.version>` |
| послаблення лімітів (будь-який режим) | `LOOSEN RISK <назва акаунта>` | `risk.config.loosen`, `account_id` акаунта, `target` = послаблювані поля |
| approve моделі | `APPROVE MODEL <model_version>` | `model.approve`, `account_id` порожній, `target` = версія |
| позначка спроби недійсною | `INVALIDATE TRIAL <id> <причина>` | `trial.invalidate`, `account_id` порожній, `target` = id спроби |
| вихід з Emergency Stop | `RELEASE EMERGENCY <назва>` | `emergency.release`, `account_id` акаунта |
| вихід усіх акаунтів цього комп'ютера | `RELEASE EMERGENCY ALL` | окремий `emergency.release` на кожен акаунт |
| вихід з `HALTED` | `RELEASE HALT <назва>` | `risk.halted.release` |
| перезакріплення якорів | `RESET ANCHORS <назва>` | `risk.anchors.reset` |

`confirm_action(request, sessions, confirmation, *, action, phrase, account_id, bot_id, target, payload)`:
`CONFIRM_TOKEN` не задано — 503 `CONFIRMATION_UNAVAILABLE`; заголовків немає — 403 `CONFIRMATION_REQUIRED` з
`details = {action, phrase}`; токен (SHA-256 обох значень і `hmac.compare_digest` — сталий час) чи фраза не збіглися —
403 `CONFIRMATION_INVALID` і warning-лог `api_confirmation_rejected` (лише `mismatch` = `token` / `phrase` / `both`;
назва поля — не `token_*`, бо процесор логера маскує ключі зі словом token); інакше — запис
`audit_log` з `confirmed = true` **окремою закоміченою транзакцією** (`request` — лише фраза, токена ніде немає) і його
`id` повертається обробнику, а той передає його операції (`confirm_audit_id`). Свіжість (10 хв), одноразовість, бот,
акаунт і ціль перевіряє операція (і тригер БД, де він є). Підтвердження, чия дія потім відмовила, лишається
невикористаним: його `id` отримує лише цей обробник.

Чи питати підтвердження, обробник вирішує за рядком бота, прочитаним до операції (Live і стан, у якому дія можлива:
зупинений бот із моделлю — старт, активний бот з іншою цільовою моделлю — pending, наявна причина — зняття); відмови,
видні з цього рядка (`stopped`, `same_model` …), дає операція без діалогу (409). Решту умов (допуск акаунта,
`HOST_ID`, Emergency Stop, пауза дрейфу, придатність моделі, вільний символ) операція перевіряє **після**
підтвердження: її відмова — 409, а підтверджений запис `audit_log` лишається невикористаним (наступна спроба — новим
підтвердженням). Змінився бот між читанням і операцією так, що вона вимагає підтвердження, якого не питали, — 403
`CONFIRMATION_REQUIRED` з `details.action`/`details.phrase` за свіжим рядком (`refusal_error(confirm=)`). Demo і
Testnet заголовки ігнорують **для команд бота**. Послаблення лімітів, approve моделі і позначка спроби потребують
підтвердження в будь-якому режимі: ліміти діють у коді одного адаптера, `APPROVED` відкриває Live, а позначка змінює
DSR/PBO (T6.2 2/4). Вихід з Emergency Stop, з `HALTED` і перезакріплення якорів теж потребують підтвердження в
будь-якому режимі (T6.2 3/4): вони знову відкривають входи. Запуск Emergency Stop підтвердження не потребує. `confirm_action(..., account_id=None)` — для дій без акаунта (approve, позначка). Відповіді
403/429 зберігаються middleware ідемпотентності: підтверджений повтор — новий `Idempotency-Key`.

**Перебір токена** (`confirm_guard.py`, рев'ю T6.2). `CONFIRM_MAX_FAILURES` (5) невдалих токенів поспіль (будь-яких
дій; невдала фраза з правильним токеном — помилка набору людини, вона серію обриває, а не продовжує) вмикають
блокування на `CONFIRM_LOCKOUT_MS` (15 хв): CRITICAL `api_confirmation_bruteforce_suspected` (Telegram з повторами до
«Підтвердити», каталог `app/notify/catalog.py`), далі кожен запит із заголовками підтвердження — 429
`CONFIRMATION_LOCKED` з `Retry-After` і warning `api_confirmation_locked`, токен не звіряється. Вдалий токен обнуляє
лік; після блокування — нова серія. Fail-closed: блокуються лише дії з підтвердженням (вони збільшують ризик);
зупинка, захист і Emergency Stop підтвердження не потребують. Стан — у пам'яті процесу: рестарт (дія людини) його
обнуляє.

## `/bots` (T6.1, частина 2; T6.2 1/4)

Доменні операції — `app/trading/bot_control.py` (умови безпеки перевіряє сама операція); API додає схеми, коди
помилок, `audit_log` і підтвердження людини для Live (розділ вище).

| Метод і шлях | Дія | Успіх |
| --- | --- | --- |
| `POST /bots` | створити бота: `{account_id, symbol, timeframe="1h", model_version, max_hold_bars?}`; режим береться з акаунта; модель — `CANDIDATE`/`APPROVED`, а на акаунті Demo/Testnet — ще `MECHANICAL` (рішення 0065); її символ і таймфрейм збігаються (інакше 422 `details.reason`: `model_symbol_mismatch`, `model_timeframe_mismatch`, `model_not_bindable`, `mechanical_model_live`); немає акаунта/моделі — 404 | 201 `BotOut` (`STOPPED`) |
| `GET /bots` | список; фільтри `status`, `mode`, `account_id`, `symbol`; пагінація | `BotPage` |
| `GET /bots/{id}` | картка: `BotOut` + `account_name`, `open_position`, `active_orders` | `BotCard` |
| `POST /bots/{id}/start` | `STOPPED → STARTING` (`start_bot`; `assembled`, `process_started_at_ms` — з `TradingControl`) | `BotOut` |
| `POST /bots/{id}/pause` | ручна пауза `MANUAL` (`pause_bot`) | `BotOut` |
| `POST /bots/{id}/resume` | зняти `MANUAL` (`resume_bot`) | `BotOut` |
| `POST /bots/{id}/stop` | у `STOPPED` (`stop_bot`); позицію не закриває: відкрита позиція чи живий ордер — 409 | `BotOut` |
| `POST /bots/{id}/test` | `[Test Long]`/`[Test Short]`: `{side, sl_pct?=0.01}` лише Demo/Testnet, бот `RUNNING`, зібраний акаунт; фраза `TEST LONG`/`TEST SHORT <symbol>` (`bot.manual_test`). Live — 409 `manual_test_live` до діалогу. Розмір — `calc_position_size`, без TP і time-stop | `ManualOrderOut` |
| `PUT /bots/{id}/pending-model` | `{model_version}` → pending (`set_pending_model`); модель іншого символу чи таймфрейму — 409 `model_market_differs` (T5.19); на паузі дрейфу — 409 `drift_paused` (T6.2) | `BotOut` |
| `POST /bots/{id}/pending-model/rollback` | pending ← попередня модель (`rollback_model`); вона для іншого символу чи таймфрейму — 409 `model_market_differs` (T5.19); на паузі дрейфу — 409 `drift_paused` | `BotOut` |
| `DELETE /bots/{id}/pending-model` | скасувати pending (`clear_pending_model`); pending немає — без змін | `BotOut` |
| `DELETE /bots/{id}/pause-reasons/{reason}` | зняти причину «лише вручну» (`release_pause_reason`, T6.2): `DRIFT`, `MODEL_UNDERPERFORMS`, `UNKNOWN_POSITION`, `FOREIGN_HOST_ORDERS` (інше — 422; `MANUAL` — `/resume`). Інші причини лишаються; у `RUNNING` — лише при порожньому допуску акаунта (`trading_blocked`); `DRIFT` — не поки остання перевірка дрейфу моделі каже «пауза» (`drift_paused`); причини немає — без змін | `BotOut` |

- `BotOut`: `id`, `account_id`, `mode`, `symbol`, `timeframe`, `status`, `pause_reasons`, `model_version`,
  `pending_model_version`, `previous_model_version`, `mechanical` і `pending_mechanical` (модель бота чи pending —
  механічний артефакт, з `models.metadata_json`; рішення 0065), `max_hold_bars` (з `bots.config`), `version`, `created_at_ms`,
  `updated_at_ms`.
- `start`, `resume`, зняття причини, `PUT`/`rollback` pending мають `Depends(require_instance_lock)`: lock втрачено →
  503 `INSTANCE_LOCK_LOST` до будь-якої дії. `start`, `resume` і зняття причини без торгового процесу — 503
  `TRADING_UNAVAILABLE`; `pause`, `stop`, `DELETE pending-model` працюють лише з БД.
- Вихід бота з `ERROR` — `stop` (у `STOPPED`, без підтвердження: дія лише зменшує ризик), далі звичайний старт.
- Створення бота — `bot_status.insert_stopped_bot` (єдине місце запису в `bots`, тест
  `test_only_the_status_module_writes_bot_status`) у тій самій транзакції, що й запис `audit_log` `bot.create`.
- **`audit_log`:** `bot.create` (та сама транзакція), `bot.start`, `bot.pause`, `bot.resume`, `bot.stop`,
  `bot.model.set`, `bot.model.rollback`, `bot.model.clear`, `bot.pause_reason.release` (`target` = причина) — з
  `bot_id`, `account_id`, `idempotency_key`, `confirmed = false`; для Live перед дією — ще й підтверджений запис
  (розділ «Підтвердження людини»). Доменні операції мають власні транзакції, тож запис команд — окремою транзакцією після успіху; збій запису
  не скасовує виконану команду (відповідь 5xx казала б, що бота не запущено) — error-лог `api_audit_write_failed`.
  Відхилені команди й `DELETE pending-model` без pending в `audit_log` не пишуться (причина — лог
  `bot_command_refused`).
- Повтор запиту з тим самим `Idempotency-Key` повертає збережену відповідь і команду не повторює (напр., один старт).

## `/positions` і `/orders` (T6.1, частина 2; закриття — T6.2 4/4)

`GET /positions` і `GET /orders` лише читають (ордери й позиції веде торговий процес). `GET /positions` — фільтри `status`, `bot_id`, `account_id`,
`symbol`; порядок за `opened_at_ms`. `GET /orders` — фільтри `state`, `bot_id`, `account_id`, `position_id`, `symbol`;
порядок за `created_at_ms`. `GET /…/{id}` — картка (404 `POSITION_NOT_FOUND` / `ORDER_NOT_FOUND`). Кількості й ціни —
рядки (`DecimalStr`). Позиція показує `protection_status` і `unprotected_since_ms` (ТЗ §9.2), ордер — `state`
(зокрема `SUBMISSION_UNKNOWN`), `reject_code`, `exit_reason`.

`POST /positions/{id}/close` — ринковий `reduceOnly` відкритої позиції після `CLOSE <symbol>` (`position.close`,
`orders.exit_reason = MANUAL_CLOSE`). Розмір і сторона мають збігтися з біржею; інакше 409 і ордера немає. Допуск
RiskGate не потрібен. Сховище ключів ідемпотентності закриття використовує.

## `/system/accounts` (T6.1, частина 3)

| Ендпоінт | Дія | Відповідь |
| --- | --- | --- |
| `POST /system/accounts` | `{name, mode}` → акаунт Bybit; `allowed_host_id` = `HOST_ID` цього комп'ютера, `env_key_set` = `BYBIT_<MODE>` | 201 `AccountOut` |
| `GET /system/accounts` | список; фільтр `mode`; пагінація | `AccountPage` (`this_host`, `assembled`) |

Тіло не приймає `allowed_host_id` і `env_key_set` (`extra="forbid"` → 422): акаунт завжди належить комп'ютеру, що його
створив, а змінити власника через API не можна (ТЗ §6.4; перенесення — вручну поза API). Без `HOST_ID` — 409
`HOST_ID_NOT_CONFIGURED`; зайняті назва чи режим — 409 `ACCOUNT_EXISTS` (один акаунт на режим: ключі
`BYBIT_<MODE>`). `audit_log` `account.create` — у тій самій транзакції. Створення торгівлі не запускає: ключ
перевіряється при старті процесу (`assembled = false` до того), без `risk_config` нових входів немає. Ключів і
`key_check_details` відповіді не містять.

## `/risk` (T6.1, частина 3)

Усе окремо для кожного акаунта (ТЗ §8.1): `/risk/accounts/{account_id}/…`.

| Ендпоінт | Дія | Відповідь |
| --- | --- | --- |
| `GET …/config` | чинна версія `risk_config`; 404 `ACCOUNT_NOT_FOUND` / `RISK_CONFIG_NOT_FOUND`; 409 `RISK_CONFIG_INVALID` — рядок є, але його не прочитати | `RiskConfigOut` |
| `PUT …/config` | повний набір лімітів → нова версія; посилення без підтвердження, послаблення — з ним | `RiskConfigSaved` (`changed`, `loosening`) |
| `GET …/status` | `risk_status`, Emergency Stop, звірка, `config_version` (найбільший номер; чи читна версія, каже `GET …/config`), останній знімок капіталу | `RiskStatusOut` |
| `GET /risk/status` | те саме для всіх акаунтів | `RiskStatusList` |
| `POST …/halt/release` | вихід із `HALTED` після `RELEASED` Emergency Stop (`release_halted`) | `RiskAnchorsOut` |
| `POST …/anchors/reset` | перезакріплення якорів (`reanchor_equity`); статус не змінюється | `RiskAnchorsOut` |

`PUT`: схеми `limits` будуються з полів `RiskLimits` (діапазони й значення за замовчуванням в OpenAPI — одне джерело;
поля без значення за замовчуванням, `max_notional_per_symbol_usd` і `min_equity_usd`, обов'язкові). Значення —
`Decimal` рядком чи ціле, `float` → 422. Посилення пише `save_risk_limits` без `confirmed_audit_id` і `audit_log`
`risk.config.save` (`target` = версія) у тій самій транзакції; lock не потрібен. Послаблення (поле ризиковіше за чинну
версію, а для першої — за дефолт `RiskLimits`; вимкнення `max_funding_rate_abs` теж; будь-який режим) — спершу
`require_instance_lock`, потім `confirm_action` (`risk.config.loosen`, фраза `LOOSEN RISK <назва>`, `target` = поля).
Без заголовків — 403 `CONFIRMATION_REQUIRED` з `details.reason = risk_loosening_unconfirmed`, `loosened_fields`,
`action` і `phrase`; хибний токен чи фраза — 403 `CONFIRMATION_INVALID`; немає `CONFIRM_TOKEN` — 503
`CONFIRMATION_UNAVAILABLE`; lock втрачено — 503 `INSTANCE_LOCK_LOST` до запису аудиту. Підтверджений id іде в
`save_risk_limits`; окремого `risk.config.save` для послаблення немає (запис підтвердження і є журнал). Ті самі ліміти
→ 200 `changed = false` без нової версії й аудиту. Паралельна зміна → 409 `COMMAND_REFUSED` (`risk_config_conflict`):
номер нової версії — оцінена + 1, тож версія, закомічена після оцінки, конфліктує за UNIQUE `(account_id, version)`, а
повтор оцінює послаблення заново. `status`: `drawdown_pct` і `day_pnl_pct` — `drawdown_fraction` і `day_pnl_fraction` (частка від 1, шість знаків до нуля),
рішення про ліміти приймає лише `RiskGate`/монітор (`app/risk`); без стану `system_state` — 500, `NORMAL` не вигадується.

Чинну версію не прочитати (`params` не проходять `RiskLimits`; T6.23, рішення 0079): `GET` — 409 `RISK_CONFIG_INVALID`
з `details.version` і warning `api_risk_config_unreadable`. Вмісту рядка немає ні у відповіді, ні в лозі. `PUT` вважає
послабленням будь-яке збереження, навіть суворе: без заголовків — 403 `CONFIRMATION_REQUIRED` з `details.reason =
risk_previous_unreadable`, `unreadable_version` і всіма полями в `loosened_fields`; у `payload` підтвердження —
`unreadable_version`.

Між першим читанням і записом `PUT` чинна версія змінилась (нечитна чи інша читна), а збереження щось послаблює проти
неї, — 409 `risk_config_conflict`, навіть із підтвердженням: воно стосувалося іншого порівняння. Посилення проходить.
Відоме обмеження: між відмовою 403 і повтором із фразою (діалог відкритий) показана версія не передається, тож зміна
рядка за цей час не перепитується (GEN-356).

`POST …/halt/release` і `POST …/anchors/reset` (T6.2 3/4): лише акаунт цього `HOST_ID` і лише його адаптер із реєстру
(`require_assembled_adapter`; інакше 503 `TRADING_UNAVAILABLE` або 409 `ACCOUNT_NOT_ASSEMBLED` — до діалогу). Далі
`require_instance_lock` і `confirm_action`. Відмова домену — 409 `COMMAND_REFUSED` з `details.reason`
(`RiskReleaseRefused.problem`; `journal_behind` і збій біржі — повторити пізніше, `reason` = `exchange_unavailable`).
Запис аудиту, який тригер БД не прийняв, — 403 `CONFIRMATION_INVALID` (`confirmation_rejected`). Якорі у відповіді —
рядки USDT.

## `/data`, `/models`, `/jobs` (T6.1, частина 3)

| Ендпоінт | Дія |
| --- | --- |
| `GET /data/gaps` | прогалини `data_gaps`; фільтри `state` (`open`/`resolved`), `source`, `symbol`, `timeframe`; пагінація за `detected_at_ms` |
| `GET /data/chart` | закриті свічки символу й таймфрейму з `candles` (біржа `bybit`, до 1000, за замовчуванням 300, старіші — `before_open_time_ms`) і позиції цього символу. Позначка — на свічці сигналу, без сигналу — на свічці, у яку потрапив `opened_at_ms`. Поза сторінкою свічок позначки немає, крім `from_open_time_ms`: тоді позначки цього вже завантаженого вікна оновлюються без повторної віддачі старих свічок. Відкриті позиції віддають вхід, SL і TP навіть поза вікном. Ціни — рядки. Дірки не заповнюються. Testnet-свічки в таблицю не пишуться (рішення 0044) |
| `POST /data/backfill` | 202: ставить `backfill_candles` і `backfill_derivatives` для символів налаштувань від `BACKFILL_START_MS` (з API символи й початок не приймаються); активна задача з тим самим `dedup_key` повертається, а не дублюється; `audit_log` `data.backfill` |
| `POST /data/order-flow` | 202 (T6.18, b3-ui.md Е1): ставить `backfill_order_flow`; тіло `symbols` / `start_ms` / `end_ms` (усі необов'язкові, `null` — `RESEARCH_SYMBOLS`, `ORDER_FLOW_START_MS`, до вчора); перевірка та сама, що в CLI (`validate_order_flow_request`): символи лише з налаштувань, межі — початки діб UTC, не раніше `ORDER_FLOW_START_MS`, не пізніше вчора; інакше 422 `VALIDATION_ERROR` з `details.reason` (`symbol_invalid`, `symbol_not_configured`, `not_day_aligned`, `start_before_configured`, `end_after_yesterday`, `range_empty`). Активна задача — одна: повертається вона з `existing: true` і її параметрами; `audit_log` `data.order_flow` у тій самій транзакції; `CONFIRM_TOKEN` не потрібен (не дія М2) |
| `GET /data/order-flow/estimate` | ціна до запуску з тими самими параметрами (query `symbols` через кому): по символу — доби з неповним набором годин і повні доби (з `order_flow_hourly`), сума, `estimated_ms` за швидкістю останньої `DONE`-задачі потоку ордерів (`null` — такої не було), `active_job` (постановка поверне її) і `running_job` (воркер виконує задачі по одній без витіснення). Лише читання БД |
| `GET /models`, `GET /models/{model_version}` | читання: список (фільтри `status`, `trade_symbol`, `label_type`) і картка (`metrics`, `mechanical`, `live_corridor`, правило входу, таргет, витрати). Шляху артефакту й `confirmed_audit_id` немає |
| `POST /models/{model_version}/approve` | `CANDIDATE → APPROVED` (`approve_model`) після `confirm_action` (`model.approve`, фраза `APPROVE MODEL <версія>`, `account_id` порожній). Не `CANDIDATE` (і `MECHANICAL`) чи `direct` — 409 до діалогу (`model_not_candidate`, `direct_not_approvable`); так само модель недійсної спроби (`trial_invalidated`) і модель, яку не простежити до її допуску (`validation_link_broken`, рішення 0077). На лінії йде дослідження — 409 `research_running` уже після підтвердження (нижче). Немає моделі — 404. Lock втрачено — 503 до аудиту. Підтвердження старіше за `CANDIDATE` чи коридор розійшовся — 409 (`approval_not_after_candidate`, `corridor_mismatch`), запис аудиту лишається невикористаним. Відповідь — `ModelCard` без `confirmed_audit_id` |
| `POST /models/trials/{trial_id}/invalidate` | `{reason}` → `invalidate_trial` після `confirm_action` (`trial.invalidate`, фраза `INVALIDATE TRIAL <id> <причина>`, `target` = id). Немає спроби — 404 `TRIAL_NOT_FOUND` до діалогу; уже позначена — 409 `already_invalidated` до діалогу. Порожня причина — 422. Відповідь — `trial_id`, `invalidation_id`, `reason` і кого позначка зупинила: `stopped_models` (`CANDIDATE`/`APPROVED`) та `stopped_bots` (боти з такою моделлю, крім `STOPPED`); `null` — з'ясувати не вдалося, позначка все одно діє. Після коміту — подія CRITICAL `model_trial_invalidated`, якщо зупинено хоч одну модель або список невідомий (рішення 0077). На лінії йде дослідження — 409 `research_running`. Lock процесу не потрібен: дія не збільшує експозицію |
| `GET /jobs`, `GET /jobs/{id}` | задачі воркера; фільтри `status`, `kind`; `progress` — рядок; `writes_journal` (задача пише спроби в журнал: `optuna_meta` і будь-який вид, невідомий бекенду) і `actions` — дії, які API зараз дозволить (`cancel`, `restart`; T6.18) |
| `POST /jobs/{id}/cancel` | `QUEUED`/`RUNNING` → `CANCELED` (`cancel_job`); завершена → 409 `job_not_cancelable`; `drift_check` → 409 `drift_check_not_cancelable` (добова перевірка не губиться) |
| `POST /jobs/{id}/restart` | `FAILED` → `QUEUED` того самого рядка (`restart_failed_job`, `attempt` + 1); 409 `job_not_failed`, `job_kind_not_restartable` (backfill: його ставить `POST /data/backfill` чи `POST /data/order-flow`), `job_writes_journal` (`optuna_meta` і невідомий вид — перезапуск додав би спроби в журнал; Optuna продовжує `POST /jobs/{id}/resume`, T6.18), `job_dedup_active` |

`cancel`/`restart` пишуть `audit_log` (`job.cancel`, `job.restart`, `target` = id задачі) у тій самій транзакції; торгівлі
вони не торкаються, тож підтвердження й lock не потрібні.

**`research_running`** (approve і позначка спроби, рішення 0077): дослідження тримає lock лінії весь час навчання, а
команда чекає його не довше за `LINE_LOCK_TIMEOUT_MS` (5 с) — менше за `DB_COMMAND_TIMEOUT_S`, інакше був би 500. Статус
моделі й позначки не змінено. `confirm_action` закомітив підтвердження до самої операції, тож в `audit_log` лишається
підтверджений, але невикористаний запис. Повтор — з новим підтвердженням і новим `Idempotency-Key`: на старий ключ
повертається збережена 409. Поки позначити не вдається, входи моделі зупиняє пауза її ботів.

`GET /jobs/optuna/spec` — правила, таргет, діапазони LightGBM і символи налаштувань. Тіло задачі їх не змінює.
`POST /jobs/optuna` (202) ставить `optuna_meta` для цих символів; активний пошук того самого торгового символу
повертається, а не дублюється. `POST /jobs/{id}/resume` продовжує `CANCELED` або `FAILED` новим рядком
(`resume_optuna_job`, параметри й `experiment_id` копіюються). Якщо пошук уже активний, повертається він.
`DONE` — `optuna_not_resumable`. Це шлях ML Studio: `restart` лишається для інших `FAILED` (той самий рядок).
Обидві дії пишуть `job.optuna.enqueue` / `job.optuna.resume`.

`GET /models/journal` — N усіх спроб і відкриття hold-out (стеля 2 на відрізок). `GET /models/experiments` і
`GET /models/experiments/{id}/trials` — журнал і метрики фолдів, уже записані в `experiment_trials` (торговий символ,
усі символи, правило без фільтра). Ряди угод не віддаються, метрики не перераховуються.
`GET /models/{version}/slippage` — звіт `calibrate_model`: рекомендація лише з Demo і Live, Testnet окремо,
`cost_model` моделі не змінюється. Немає моделі — 404; витрати не читаються — 409 `calibration_unreadable`.

## Дослідження ML Studio (T6.13)

Вердикти, етапи й причини рахує `app/ml/research_summary.py` (див. `app/ml/README.md`); API лише віддає їх. Усі три
ендпоінти — лише читання, hold-out не відкривають.

- `GET /models/research` — шапка журналу (N усіх спроб, експерименти, моделі `CANDIDATE`+`APPROVED` і `APPROVED` без
  моделей недійсних спроб, відкриття hold-out) і кожен експеримент: вид (`catalog` / `model`), вердикт, етап зупинки, причини, етапи воронки,
  спроба, за якою судять, і чому вона. Список кешується в `ApiContext.research_cache`, доки не змінився відбиток
  журналу (спроби, експерименти, позначки, відкриття й допуски, моделі та їхні статуси).
- `GET /models/research/{id}` — те саме для одного експерименту плюс G1 з числами поруч із порогами, порівняння з
  правилом без фільтра і «завжди FLAT», фолди, крива капіталу walk-forward у R, допуск (умови 2–4 ТЗ §5.3), правила
  каталогу, спроби, моделі (`trial_invalidated` — спроба недійсна, модель не торгує, рішення 0077) й збережені
  параметри. Немає експерименту — 404 `EXPERIMENT_NOT_FOUND`.
- `GET /models/research/{id}/trials/{trial_id}/gate` — G1 будь-якої спроби експерименту на вимогу (Optuna: решта
  спроб, крім найкращої). Спроба іншого експерименту — 404 `TRIAL_NOT_FOUND`.

API працює в торговому процесі, а перегляд G1 рахує DSR і PBO на всьому журналі. Тому розрахунок іде в окремому
потоці з власним циклом подій і пулом (`run_isolated`): з'єднання з `default_transaction_read_only`, `lock_timeout`
5000 мс (advisory-lock журналу, поки воркер пише спробу), `statement_timeout` 30 000 мс і таймаутом підключення 5 с.
Розрахунок у торговому процесі — тимчасовий виняток із правила «важке — у воркері» (рішення 0059): кожен пише в лог
`research_compute` (`duration_ms`), довший за `RESEARCH_SLOW_MS` (3000 мс) — `research_compute_slow`, сигнал переносити у
воркер. Розрахунки всіх трьох ендпоінтів ідуть по одному (`ResearchCache.run`): потік ділить GIL із циклом подій. Замір на
локальній БД (2026-12-11, 38 спроб, 16 експериментів): список ~1 с, затримка циклу подій p99 16 мс, максимум 28 мс.
Скасований запит потік не зупиняє: той дорахує (лише читання) і закриє з'єднання. Збій БД, вичерпаний `lock_timeout`
чи відмова підключення (`OSError`) — 503 `DATABASE_UNAVAILABLE` «повторіть». Відбиток кешу — кількість і найбільший id
спроб, позначок і відкриттів, кількість експериментів і допусків, моделі за кожним статусом і остання мітка переходу.

## Аудит (`audit.py`)

`AuditWriter.write(session, *, action, actor="api", account_id, bot_id, target, reason, confirmed=False,
idempotency_key, request, result) -> id` додає запис у **сесію викликача** (flush, без коміту): небезпечна дія (T6.2) і
її підтверджений запис — в одній транзакції, тригер `ctb_require_confirmed_audit()` бачить запис до коміту, а відкат
дії відкочує й аудит. `action` перевіряється до БД (`^[a-z][a-z0-9_.]*$`), `actor` не порожній. `request`/`result`
маскуються `SecretMasker.mask` з усіма секретами `Settings` (чутливі назви полів → `***`, зареєстровані значення,
`Decimal` і `UUID` → рядок); `reason` і `target` — від зареєстрованих значень і шаблонів (`scrub_text`). `confirmed = true` — лише після явного підтвердження людини в UI (T6.2).

## Сервер (`server.py`)

- Сокет `AF_INET` на `127.0.0.1:API_PORT` (`SO_REUSEADDR`, backlog 128) береться **після** lock; зайнятий порт →
  `ApiBindError` → код виходу 16. Без `API_TOKEN` процес не доходить до lock (код 15, `app/__main__.py`).
- uvicorn: `log_config=None` (записи йдуть до root-хендлерів із маскуванням), `access_log=False`, `proxy_headers=False`
  (`X-Forwarded-*` не довіряються), `server_header=False`, `lifespan="off"` (ресурси створює `serve_api`),
  `ws="websockets"` (T6.3; не `websockets-sansio`: у uvicorn 0.54 ця реалізація не обмежує `ws_max_queue`),
  `ws_max_size` = 4096, `ws_max_queue` = 8, `ws_per_message_deflate` = false,
  `timeout_graceful_shutdown` = `GRACEFUL_SHUTDOWN_S` = 2 с. `capture_signals()` вимкнено: SIGTERM/SIGINT
  обробляє `_run` (`app/__main__.py`).
- Пул БД API: `pool_timeout` 5 с, підключення asyncpg 5 с, `command_timeout` 10 с — запит не висить на недоступній БД.
- `limit_concurrency` не задано (див. «Безпека запиту»).
- Зупинка (сигнал або втрата lock → скасування роботи): `should_exit` (якщо lock уже втрачено — ще й `force_exit`:
  без graceful-очікування; обробники скасовує сам `serve_api` на початку зупинки, вони лише дописують прибирання) → очікування сервера `SERVER_STOP_TIMEOUT_MS` =
  3000 мс (повторне скасування дедлайн не скорочує; не встиг — `force_exit` і скасування задачі сервера) → очікування
  **задач запитів** (`server_state.tasks`; ще не скасовані — скасовуються, уже скасовані uvicorn-ом не скасовуються
  вдруге, щоб не перервати їхнє прибирання) до `SERVER_FORCE_STOP_MS` = 500 мс → закриття пулу (`DISPOSE_TIMEOUT_MS` =
  1000 мс). Разом < `BODY_STOP_TIMEOUT_MS` (5 с, T0.6). `serve_api` **не повертається, поки живі сервер або обробники**
  (інакше обробник дописував би роботу вже після звільнення lock): не встигли — CRITICAL `api_server_stuck` і очікування
  без дедлайну, а дедлайн тримає `run_exclusive` (`on_stuck` → аварійний вихід). Ключ скасованого запиту лишається
  `IN_PROGRESS`.
- Сервер зупинився без сигналу → `ApiStoppedUnexpectedly` → код 1 (служба перезапустить).
- Події логу: `api_starting`, `api_stopped`, `api_stop_timeout`, `api_server_stuck`, `api_server_failed_on_stop`,
  `api_cancel_during_stop`, `api_engine_dispose_failed`.

## Таблиці БД

- `audit_log` — дії користувача: `actor`, `action` (`^[a-z][a-z0-9_.]*$`), `account_id`/`bot_id` (як дані, без FK —
  журнал не залежить від інших таблиць), `target` (інша ціль дії, напр. `model_version`), `reason`, `confirmed`, `idempotency_key`, `request`/`result` (JSONB, без
  секретів), `ts_ms`. **Append-only**: UPDATE/DELETE/TRUNCATE відхиляє тригер `ctb_forbid_mutation()`, а роль
  застосунку `ctb_app` не має ні цих прав, ні права вимкнути тригер (міграція `0023`, рішення 0069).
- На записи `audit_log` посилаються небезпечні дії через `confirmed_audit_id`: `risk_config` (послаблення
  лімітів, дія `risk.config.loosen`), `emergency_runs` (вихід з Emergency Stop, `emergency.release`), `models`
  (`APPROVED`, `model.approve`), `trial_invalidations` (позначка спроби ML недійсною, `trial.invalidate`, міграція
  `0006`, рішення 0015), `bot_starts` (старт Live-бота, `bot.start.live`, міграція `0012`, рішення 0045), `bot_model_swaps` (pending-модель або
  відкат Live-бота, `bot.model.swap.live`, міграція `0014`, рішення 0047). Тригер
  `ctb_require_confirmed_audit()` пропускає лише запис із
  `confirmed = true`, саме цією дією і тією самою ціллю: `account_id` акаунта (`risk_config`, `emergency_runs`),
  `target = model_version` (`models`), `target` = id спроби (`trial_invalidations`) або `bot_id` бота з
  `target = model_version` і не старший 10 хв за часом БД (`bot_starts`, `bot_model_swaps`). Один запис підтверджує лише
  одну дію (`UNIQUE (confirmed_audit_id)` у кожній із шести таблиць). `confirmed = true` пише лише API після підтвердження в UI (T6.2)
  і торговий процес при ручному перехопленні lock після введення `TAKEOVER` у терміналі (`instance.force_takeover`, T0.6).
- `api_idempotency_keys` (міграція `0002`, T0.7) — змінюючі запити API: `idempotency_key` (PK, CHECK формату),
  `method` (`POST`/`PUT`/`PATCH`/`DELETE`), `path`, `request_hash` (SHA-256 hex), `owner` (`instance_id` процесу),
  `status` (`IN_PROGRESS`/`COMPLETED`/`FAILED`), `response_status` (100…599), `response_headers` (JSONB, пари),
  `response_body` (BYTEA), `created_ms`, `completed_ms`. CHECK-и: `completed_ms` є тоді й лише тоді, коли статус
  не `IN_PROGRESS`; відповідь є тоді й лише тоді, коли `COMPLETED`. Переходи лише з `IN_PROGRESS` того самого
  `owner` (умовний `UPDATE` у `DbIdempotencyStore`) і тригер `ctb_api_idempotency_guard()`: ідентичність запиту
  незмінна, із `COMPLETED`/`FAILED` переходів немає (`restrict_violation`). DELETE тригер дозволяє, але майбутнє
  очищення може видаляти лише старі `COMPLETED` (дні), а не `FAILED`/`IN_PROGRESS`: видалений рядок дозволив би
  автоматичному повтору UI з тим самим ключем виконати дію вдруге.

Схема створюється міграціями `migrations/versions/0001_initial_schema.py` і `0002_api_idempotency_keys.py`;
обмеження й тригери перевіряють `tests/db/test_constraints.py`, `tests/db/test_guards.py`,
`tests/db/test_api_idempotency_db.py` і `tests/db/test_migrations.py`.

## Тести

- `tests/api/test_studio_db.py` (T6.9, integration): постановка Optuna без дубля, продовження новим рядком,
  журнал із метриками фолдів і відкриттям hold-out, звіт slippage, список задач із `params` не-об'єктом.
- `tests/api/test_research_db.py` (T6.13, integration): список із шапкою журналу і вердиктом, сторінка і G1 на вимогу, 404 (експеримент, чужа спроба), 503 (збій БД, відмова підключення), лог повільного розрахунку (межа рішення 0059), кеш до зміни журналу, відбиток за статусом моделі, розрахунок лише для читання з advisory-lock.
- `tests/api/test_openapi_complete.py` (T6.1, частина 4; без БД): повнота OpenAPI всіх груп (розділ «Повнота
  OpenAPI»).
- `tests/api/test_chart_db.py` (T6.8, integration): свічки рядками від старішої до новішої, вікно `limit` і
  `before_open_time_ms`, позначка на свічці сигналу, рівні відкритої позиції поза вікном, позначка без сигналу на
  свічці, у яку потрапив час відкриття, 422 на поганий запит.
- `tests/api/test_system_control.py` (T6.1): звірка (202, повтор з тим самим ключем не тригерить вдруге, 409/503/422,
  токен і ключ обов'язкові, збій тригера → 500 і повтор не виконується, працює без lock), список і підтвердження
  сповіщень (404, 503, некоректний `alert_id`, підтвердження без ключа).
- `tests/api/test_groups_api.py` (T6.1, частина 3; без БД): `Idempotency-Key` для нових команд, валідація тіл
  (`/risk`, `/system/accounts`) і query, відсутність маршрутів Emergency Stop (T6.2 3/4), OpenAPI (маршрути, числа рядками,
  default і діапазони `RiskLimitsIn`); `test_system_accounts_db.py`, `test_risk_db.py`, `test_data_db.py`,
  `test_models_db.py`, `test_jobs_db.py` (integration; спільна обв'язка — `tests/api/dbapi.py`, фікстури
  `api_factory`/`engine`/`real_clock` реекспортує `conftest.py`): створення акаунта з `HOST_ID`, дублікати,
  гонка за режим; посилення й послаблення лімітів, гонка версій, статус і похідні; прогалини й курсор, постановка
  backfill без дублів; метрики моделей, approve без підтвердження не змінює статус; скасування, перезапуск і його відмови.
- `tests/api/test_common.py` (T6.1, частина 2; без БД): `DecimalStr`, курсор, мапінг відмов, 503 без БД, lock і
  `Idempotency-Key` для команд, валідація тіла й query, повнота OpenAPI (маршрути, числа рядками, коди помилок, ліміт
  сторінки); `tests/api/test_bots_db.py` (integration, `httpx.AsyncClient` + БД): створення, відмови створення, список
  без втрат і повторів між сторінками, картка, `start`/`pause`/`resume`/`stop`, Live без підтвердження → 403,
  pending-модель, `audit_log`, позиції й ордери.
- `tests/api/test_confirm.py` (T6.2 1/4; без БД): фрази, percent-декодування, порівняння токена, 503 без
  `CONFIRM_TOKEN`, 403 без заголовків / з хибним токеном чи фразою (лог `mismatch` без токена), поля логів
  підтвердження проходять справжній `SecretMasker`, перебір токена (блок після N невдач, CRITICAL один раз, 429 і
  `Retry-After`, кінець блокування за монотонним годинником, правильний токен обриває серію, невдала фраза й відсутні
  заголовки — не невдачі), CORS, задовгий заголовок → 422 без значення; `test_common.py` — `confirmation_required` з
  домену з `action`/`phrase`; фрази послаблення, approve і позначки спроби. `tests/api/test_bots_confirm_db.py` (integration): Live-старт (фраза у 403,
  підтверджений запис і `bot_starts.confirmed_audit_id`, повтор з тим самим ключем, хибні токен/фраза, 503, Demo
  ігнорує заголовки, відмова до діалогу, `drift_paused`, 429 після перебору), pending-модель і відкат Live (хибний
  токен — нічого не записано; модель на паузі дрейфу — `drift_paused`), зняття причин (Demo, Live з прив'язкою до
  версії, Live-`DRIFT` з підтвердженням і звіркою серії, 422 для інших причин, `drift_paused`), вихід з `ERROR` через
  `stop`; без токена в `audit_log`. `tests/api/test_risk_confirm_db.py` і `test_models_confirm_db.py` (T6.2 2/4):
  послаблення без підтвердження, з хибним токеном (`API_TOKEN`) чи фразою, з підтвердженням (один запис, токена в
  аудиті немає, повтор ключа не пише другу версію), 503 без `CONFIRM_TOKEN` і без lock, ізоляція акаунтів; approve
  лише з `CANDIDATE` (не `TRAINED`/`direct` — до діалогу), поверх без `approval_audit_after_id` лишається `CANDIDATE`,
  позначка спроби без підтвердження і вдруге — відмова.
- `tests/api/` (unit, без БД; фейки — `tests/api/fakes.py`): `test_security.py` (`Host`/`Origin` → 403, токен → 401,
  CORS, preflight, WebSocket, заголовки, логи без токена), `test_realtime.py` (T6.3 частина 1: підпротокол без
  відлуння токена, відмова query і чужого токена, підписка й відписка, дубль підписки, обрив клієнта, спалах не
  ростить чергу, повільний клієнт відключається і не блокує `publish`), `test_idempotency.py` (повтор не виконує дію двічі, 400/409/
  413/422/503, збої сховища), `test_health.py`, `test_system_keys.py` (поля, без ключа/секрету/відбитка, 401, збій читання, тайм-аут БД → 503),
  `test_app.py` (OpenAPI, формат помилок, `require_instance_lock`),
  `test_server.py` (реальний uvicorn на ефемерному порту: бінд лише 127.0.0.1, зайнятий порт, зупинка в межах 5 с,
  сигнали не перехоплено, логи uvicorn через root, handshake `/ws` із підпротоколом).
- `tests/db/test_api_idempotency_db.py`, `tests/db/test_audit_writer.py` (integration).

## Стан реалізації

| Задача | Статус | Що зроблено |
| --- | --- | --- |
| T0.4 | `[x]` | модель і таблиця `audit_log` (append-only) |
| T0.7 | `[x]` | каркас FastAPI: `127.0.0.1`, токен, `Host`/`Origin`, CORS, `Idempotency-Key` (таблиця `api_idempotency_keys`), `AuditWriter`, `/system/health` |
| T3.6 | `[x]` | `GET /system/keys` — статус перевірки ключів без самих ключів |
| T6.1 | `[x]` | REST API: частина 1/4 — порти `TradingControl`/`AlertsControl`, `POST /system/accounts/{id}/reconcile`, `/system/alerts`; частина 2/4 — `ApiContext.sessions`, спільні правила, `/bots`, `/positions`, `/orders`; частина 3/4 — `/system/accounts`, `/risk`, `/data`, `/models` (читання), `/jobs`; частина 4/4 — повнота OpenAPI (описи полів і параметрів, коди помилок, `$ref`), ТЗ §16, рішення 0053 |
| T6.2 | `[x]` | Небезпечні дії з підтвердженням людини (рішення 0054): Live-старт, pending-модель, зняття причин, послаблення лімітів, approve, позначка спроби, Emergency Stop, вихід, `HALTED`, якорі, тестовий вхід і закриття позиції |
| T6.3 | `[~]` | WebSocket UI: частина 1/2 — `/ws`, токен підпротоколом (рішення 0055), backpressure. Частина 2 — джерела каналів |
| T6.13 | `[~]` | ML Studio: частина 1/2 — дослідження з вердиктом (`/models/research…`), кеш і розрахунок поза циклом подій; частина 2/2 — UI |
| T6.17 | `[x]` | `GET /system/attention`, `audit_log` ручної звірки (рішення 0075) |
| T6.9 | `[x]` | ML Studio: `POST /jobs/optuna`, `POST /jobs/{id}/resume`, журнал експериментів і фолдів, `GET /models/{version}/slippage` |

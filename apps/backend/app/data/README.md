# `app/data` — Свічки, дані деривативів, потік ордерів, колектор, прогалини, час

## Призначення

Завантаження та зберігання закритих свічок для торгового символу і `research_symbols`, даних деривативів і
ліквідацій (окремий процес `python -m app.data.collector`), виявлення прогалин без інтерполяції, контроль
синхронізації часу.

> Backfill свічок 1h і funding — T1.4 (`backfill.py`). Backfill деривативів — T1.9 (`derivatives.py`; хвіст за
> розкладом — колектор, T1.10; довга історія — воркер).
> Прогалини й постановка backfill через API — `GET /data/gaps`, `POST /data/backfill` (T6.1 3/4, `app/api/data.py`).
> Читання свічок для графіка — `GET /data/chart` (T6.8, `app/api/chart.py`): лише закриті рядки `candles`, без інтерполяції.
> Колектор ліквідацій — T1.10 (`collector.py`): процес працює постійно під агентом launchd; критерій готовності — рішення 0058.
> Потік ордерів з публічного архіву угод Bybit — T2.26 (`order_flow.py`, рішення 0060; лише дослідження, задача воркера).
> Прогалини — T1.5 (`gaps.py`).
> Контроль часу — T1.6 (`time_sync.py`); запуск у торговому процесі (`guard_clock`, `app/trading/runtime.py`) і перехід ботів у `RECONCILING` — T5.1 (є).

## Розділи ТЗ

- ТЗ §4.1 — зберігання свічок
- ТЗ §4.2 — політика пропусків
- ТЗ §4.3 — час (UTC, мс)
- ТЗ §4.4 — кілька символів, дані деривативів і потік ордерів (рішення 0060)
- ТЗ §6.5 — backfill довгої історії не сидить на частці ліміту торгового процесу

## Публічний інтерфейс

| Що | Де | Опис |
| --- | --- | --- |
| `Candle`, `DataGap`, `FundingRate` | `models.py` | `candles`, `data_gaps`, `funding_rates` |
| `OpenInterest`, `PremiumIndex`, `MarkIndexCandle`, `LongShortRatio`, `LiquidationsHourly` | `models.py` | таблиці деривативів (ТЗ §4.4) |
| `GAP_SOURCES`, `PRICE_TYPES`, `OPEN_GAP_INDEX` | `models.py` | джерела прогалин; `mark` / `index`; ім'я часткового UNIQUE відкритих прогалин |
| `backfill_symbol`, `sync_market_data`, `run_backfill_job` | `backfill.py` | докачати один символ; прохід старту/розкладу; виконати задачу воркера (збій біржі на символі — `BackfillIncomplete` після решти символів) |
| `store_candles` | `backfill.py` | записати закриті свічки 1h однією транзакцією, `ON CONFLICT DO NOTHING` (перша версія лишається); свічка, що закривається пізніше за `now + CLOCK_DRIFT_LIMIT_MS`, — `ValueError` (закриття підтвердила біржа, локальний годинник може відставати до 1 с). Пише цикл бота Demo/Live (T5.2, b2 §5 крок 1) |
| `backfill_candle_range` | `backfill.py` | докачати саме інтервал `[start, end)` (не раніше лістингу, не пізніше останньої закритої) і авторитетно перезвести прогалини лише цього інтервалу (`detect_candle_gaps`; шматки рядка поза ним зберігаються). Курсор `max(час)` внутрішню дірку не закриває — цим її закриває бот (T5.2, b2 §5 крок 3) |
| `enqueue_backfill_job`, `JOB_KIND_BACKFILL`, `BACKFILL_DEDUP_KEY` | `backfill.py` | поставити `jobs.kind = backfill_candles` (активна задача з цим ключем лише одна) |
| `MarketDataSync`, `MarketDataSync.from_settings` | `backfill.py` | перший `run_if_due` — старт, далі кожні `BACKFILL_INTERVAL_S` секунд за монотонним годинником; невдалий прохід — повтор через backoff `SYNC_RETRY_BASE_MS` (30 с), ×2 до інтервалу, jitter `[пауза / 2, пауза]` |
| `backfill_symbols`, `forming_open_ms`, `candles_closed_at`, `funding_known_at`, `backfill_is_due` | `backfill.py` | склад символів; межа закритої свічки; фільтр локального годинника; чи настав інтервал |
| `INLINE_MAX_BARS`, `CANDLE_FETCH_LIMIT`, `BACKFILL_TIMEFRAME`, `EXCHANGE` | `backfill.py` | тиждень годинних свічок у процесі, сторінка 1000, таймфрейм `1h`, біржа `bybit` |
| `FUNDING_WINDOW_MS`, `INSERT_CHUNK_ROWS`, `SYNC_RETRY_BASE_MS` | `backfill.py` | вікно funding за виклик (60 діб); рядків в одному INSERT (1000, ліміт asyncpg — 32767 параметрів); перша пауза повтору (30 с) |
| `BackfillStats`, `SyncResult`, `BackfillIncomplete` | `backfill.py` | скільки рядків додано; id задачі, символи, віддані воркеру, і `failed_symbols`; виняток задачі з `failed_symbols` і `stats` |
| `GapRange`, `find_gaps`, `window_has_gap`, `plan_open_gaps` | `gaps.py` | напіввідкритий інтервал; дірки сітки; чи вікно їх перетинає; зведення після скану |
| `sync_derivatives`, `run_derivatives_job`, `enqueue_derivatives_job` | `derivatives.py` | прохід `research_symbols`; задача воркера; поставити `jobs.kind = backfill_derivatives` (активна задача з цим ключем лише одна) |
| `DerivativesSync`, `DerivativesSync.from_settings` | `derivatives.py` | той самий розклад, що в `MarketDataSync`, але лише `research_symbols` і п'ять рядів деривативів |
| `JOB_KIND_DERIVATIVES`, `DERIVATIVES_DEDUP_KEY`, `DERIVATIVES_JOB_PRIORITY`, `DERIVATIVES_TIMEFRAME` | `derivatives.py` | `backfill_derivatives`, ключ дедуплікації, пріоритет 210 (після свічок з пріоритетом 200), інтервал `1h` |
| `DerivativesStats`, `DerivativesSyncResult`, `DerivativesBackfillIncomplete` | `derivatives.py` | скільки рядків додано по рядах; id задачі, символи воркера і `failed_symbols`; виняток задачі |
| `validate_order_flow_request`, `OrderFlowRequest`, `OrderFlowRequestError`, `allowed_order_flow_symbols` | `order_flow.py` | одна перевірка постановки для CLI і `POST /data/order-flow` (T6.18): символи лише з налаштувань (`TRADING_SYMBOL`, `RESEARCH_SYMBOLS`), межі — початки діб UTC, не раніше `ORDER_FLOW_START_MS`, кінець не пізніше початку сьогоднішньої доби; відмова — `reason` для `details.reason` |
| `enqueue_order_flow`, `OrderFlowEnqueued`, `estimate_order_flow`, `OrderFlowEstimate`, `pending_from_ms` | `order_flow.py` | постановка з ознакою `existing`; ціна до запуску (доби з неповним набором годин, час за швидкістю останньої `DONE`-задачі, лише читання); перша доба «ще рано» (T6.18) |
| `run_order_flow_job`, `enqueue_order_flow_job`, `order_flow_job_params`, `parse_order_flow_job_params` | `order_flow.py` | задача воркера `backfill_order_flow`: доби архіву угод → `order_flow_hourly` і прогалини `order_flow`; поставити її (активна з цим ключем лише одна); параметри `symbols`, `start_ms`, `end_ms` (`None` — до початку сьогоднішньої доби), `parallel_days` |
| `JOB_KIND_ORDER_FLOW`, `ORDER_FLOW_DEDUP_KEY`, `ORDER_FLOW_JOB_PRIORITY`, `ORDER_FLOW_GAP_SOURCE` | `order_flow.py` | `backfill_order_flow`, ключ дедуплікації, пріоритет 270 (після свічок 200, деривативів 210 і `drift_check` 260, T6.18), `source` прогалин `order_flow` |
| `DayParser`, `HourFlow`, `parse_archive_timestamp_ms`, `ArchiveFormatError`, `fetch_archive_day` | `order_flow.py` | потоковий розбір gzip-файлу доби в 24 години (колонки за назвою, Decimal, час без float); пошкоджена доба — `ArchiveFormatError` |
| `OrderFlowStats`, `OrderFlowBackfillIncomplete`, `TradeArchiveSource` | `order_flow.py` | лічильники (`hours_inserted`, `days_loaded`, `failed_days`, `gap_hours` за причинами); виняток задачі; протокол джерела (`BybitAdapter.open_trade_archive_day`) |
| `detect_candle_gaps`, `sync_open_gaps`, `GapSync` | `gaps.py` | записати дірки свічок; звести відкриті рядки будь-якого `source` (деривативи і ліквідації викликають його); що змінилось за прохід |
| `LiquidationBook`, `SealedHour`, `save_liquidations`, `sync_liquidation_gaps` | `liquidations.py` | години в пам'яті (підписка по символу, стан годинника); запис `liquidations_hourly` (`ON CONFLICT DO NOTHING`); прогалини `source = liquidations` |
| `SEAL_MARGIN_MS`, `CLOCK_MARGIN_MS`, `liquidation_scan_end_ms`, `hour_start_ms` | `liquidations.py` | 30 с після кінця години; 1 с запасу на зсув годинника (`CLOCK_DRIFT_LIMIT_MS`); кінець сітки прогалин; початок години UTC |
| `ClockView`, `clock_trusted` | `liquidations.py` | стан годинника для книги (`ClockGuard`); чи можна рахувати межі години (немає `CLOCK_UNVERIFIED` / `CLOCK_DRIFT`) |
| `run_collector`, `serve`, `main`, `reconnect_delay_ms` | `collector.py` | цикл підписки й окрема задача запису в БД; процес до SIGTERM; одразу після взяття lock — запис `process_status` (версія коду, T6.18, `app/jobs/processes.py`; збій запису збору не зупиняє); пауза реконекту (1 с, ×2, стеля 60 с, jitter) |
| `watch_clock`, `collect_with_clock` | `collector.py` | `ClockGuard.run` з `book.observe_clock()` після кожного тіку; колектор поруч із ним (збій контролю часу зупиняє колектор) |
| `run_derivatives`, `DERIVATIVES_POLL_MS` | `collector.py` | хвіст деривативів за розкладом `DerivativesSync` (опитування раз на 5000 мс), лише коли годиннику вірять; збій — у лог, ліквідації не зупиняє |
| `RECONNECT_BASE_MS`, `RECONNECT_CAP_MS`, `GAP_SYNC_INTERVAL_MS` | `collector.py` | 1000 мс, 60 000 мс, зведення прогалин під час сесії раз на 60 с |
| `DB_RETRY_BASE_MS`, `DB_RETRY_CAP_MS`, `db_retry_delay_ms`, `FINAL_FLUSH_TIMEOUT_MS` | `collector.py` | пауза після помилки БД 1000 мс, ×2, стеля 60 000 мс; останній запис при зупинці ≤ 3000 мс (менше за `BODY_STOP_TIMEOUT_MS`) |
| `has_open_gap`, `open_gaps_in_window` | `gaps.py` | чи є відкрита прогалина у вікні `[start_ms, end_ms)` і які саме |
| `settled_end_ms`, `CANDLE_SETTLE_MS` | `gaps.py` | кінець сітки, яку вже можна перевіряти; запас після закриття свічки (`KLINE_FINALITY_MARGIN_MS` 500 мс + допуск годинника `CLOCK_DRIFT_LIMIT_MS` 1 с з `app/core/clock.py` = 1500 мс) |
| `is_open_gap_conflict` | `gaps.py` | чи `IntegrityError` — зіткнення двох процесів на `uq_data_gaps_open` (а не інша помилка цілісності) |
| `CANDLE_SOURCE`, `GAP_SYNC_ATTEMPTS` | `gaps.py`, `backfill.py` | `data_gaps.source` для свічок (`candles`); спроб звести ряд при зіткненні (2) |
| `ClockGuard` | `time_sync.py` | стан годинника процесу: `state(scope)`, `tick()`, `check_drift()`, `drift_check_due()`, `request_recheck(reason=)`, `begin_reconcile(scope)` / `confirm_reconciled(ticket)`, `run(on_jump=, sleep=)` (розділ «Час» нижче) |
| `ClockState`, `ClockBlockReason`, `ClockJump`, `ReconcileTicket`, `DriftSample`, `TimeSource` | `time_sync.py` | знімок стану області (`entries_allowed`, `block_reasons`, оцінка зсуву й похибки, епохи); коди `CLOCK_UNVERIFIED` / `CLOCK_DRIFT` / `CLOCK_JUMP_UNRECONCILED`; стрибок; квиток звірки; вимір; протокол `fetch_time` |
| `CLOCK_JUMP_LIMIT_MS`, `JUMP_CHECK_INTERVAL_MS`, `DRIFT_CHECK_INTERVAL_MS`, `DRIFT_RECHECK_MS`, `DRIFT_CHECK_TIMEOUT_MS`, `DRIFT_RESULT_MAX_AGE_MS`, `DRIFT_SAMPLES`, `MAX_SAMPLE_RTT_MS`, `CLOCK_RATE_TOLERANCE_PPM` | `time_sync.py` | 1000 мс (= `CLOCK_DRIFT_LIMIT_MS`); тік 1 с; перевірка 10 хв; повтор 30 с, поки не підтверджено або після невдалої перевірки; дедлайн перевірки 30 с; вимір чинний 20 хв; 3 виміри; RTT ≤ 1000 мс; 100 ppm старіння |

Виклик при старті і за розкладом — `MarketDataSync.run_if_due` у торговому процесі (задача `market_data`,
`app/trading/runtime.py`, T5.2 3/5): лише ринок mainnet, символи ботів Demo/Live цього комп'ютера плюс
`RESEARCH_SYMBOLS`; перший прохід — після першого читання правил інструментів режиму mainnet (T3.15). Testnet-символи сюди не йдуть (рішення
0044). Воркер і далі виконує задачі `backfill_candles` і `python -m app.jobs.enqueue market-data` (рішення 0023). Довша за `INLINE_MAX_BARS` (168 годин) дірка свічок або funding не качається в цьому процесі: створюється
задача `backfill_candles`, її виконує `python -m app.jobs.worker` викликом `run_backfill_job`
(`BackfillIncomplete` → статус `FAILED`, решту символів уже докачано). Хвіст ряду не пишеться раніше за
початок — курсор це `max(час)` у БД. Після проходу свічок (і для символу, який цей прохід не качав) викликається
`detect_candle_gaps` по сітці до `settled_end_ms(now)`: дірки пишуться в `data_gaps`, значення між свічками не
добудовуються. Курсор за діркою позаду не повертається, тож внутрішню дірку цей прохід не закриє — рядок лишається
відкритим, доки дані не з'являться в БД і детектор не пройде знов. Дірку у вікні фіч свого символу закриває бот
викликом `backfill_candle_range` саме цього інтервалу. Зіткнення з іншим процесом на тому самому ряді
прогалин (`uq_data_gaps_open`) повторюється один раз; якщо й повтор зіткнувся — лог `data_gap_sync_conflict`, ряд
пропускається до наступного проходу, решта символів і funding докачуються.

Свічки йдуть сторінками по 1000, funding — вікнами `FUNDING_WINDOW_MS`; кожна сторінка чи вікно комітиться окремо,
тож обірване завантаження продовжується з курсора. Задача воркера ставиться в одній транзакції з читанням курсорів,
до мережі. Збій біржі (`ExchangeError`) на одному символі не зупиняє інші: прохід розкладу повертає його в
`SyncResult.failed_symbols`, задача воркера докачує решту і кидає `BackfillIncomplete`. Інші винятки (БД, помилка в
коді) летять одразу.

Параметри задачі: `symbols`, `timeframe` (`1h`), `start_ms`. Кінець діапазону — годинник у момент виконання.
Поки задача `QUEUED` або `RUNNING`, друга з тим самим `dedup_key` не створюється; її параметри не переписуються.

Конфіг: `TRADING_SYMBOL`, `RESEARCH_SYMBOLS`, `BACKFILL_START_MS`, `BACKFILL_INTERVAL_S` (`app/core/config.py`).

## Прогалини (T1.5, ТЗ §4.2)

Інтервал і вікно — напіввідкриті `[from_ms, to_ms)` / `[start_ms, end_ms)`. Дотик межею не є перетином: дірка, що
закінчується рівно на `start`, і дірка, що починається рівно на `end`, у вікно не входять. Пропуск першого або
останнього слота сітки — входить.

`find_gaps` порівнює наявні мітки з сіткою. Мітка не на кроці, до `start` або на `end` слот не закриває. Нічого не
інтерполюється. `detect_candle_gaps` читає `open_time_ms` свічок і пише результат через `sync_open_gaps`. Кожна дірка
бере відкритий рядок, який перекриває (спершу — з тією самою `from_ms`): id і `detected_at_ms` зберігаються, межі
оновлюються з будь-якого боку (дірка росте в хвості, воркер заповнює її з початку). Середину докачано — друга частина
стає новим рядком із часом виявлення батьківської. Заповнена дірка отримує `resolved_at_ms`; рядок, чия дірка злилась
з іншою (між ними зник слот), закривається як злитий. Повтор без змін нічого не пише і не логує.

Логи: `data_gap` (нова дірка) і `data_gap_extended` (пропущених слотів побільшало) — warning; `data_gap_shrunk`
(дірка лише скоротилась або розпалась), `data_gap_merged`, `data_gap_resolved` — info. Дірка, якої на біржі немає,
лишається відкритою. Закритий рядок не заважає новій дірці з тією самою `from_ms`. Якщо системний годинник
відкотився, `resolved_at_ms` не буває раніше за `detected_at_ms` (CHECK схеми не зупиняє прохід).

Остання свічка входить у сітку лише через `CANDLE_SETTLE_MS` (1500 мс) після закриття за локальним годинником
(`settled_end_ms`): Bybit-адаптер віддає її через `KLINE_FINALITY_MARGIN_MS` (500 мс) за часом біржі, а годинник може
відставати до `CLOCK_DRIFT_LIMIT_MS` (1 с, ТЗ §4.3). Раніше її відсутність — не прогалина, а ще не віддана свічка.

Період до лістингу діркою не є. Початок сітки свічок — `candle_scan_start_ms` (`app/exchange/instruments.py`):
не раніше за `BACKFILL_START_MS` і не раніше за першу точку кроку `1h`, що ≥ `launch_time_ms`. Лістинг посеред
години зсувається на наступну годину: свічка, що відкрилась до лістингу, у сітку не входить. Якщо в кеші кілька
режимів одного символу, береться найраніший лістинг (demo і live ділять таблицю `candles`; пізніший Testnet не
відрізає історію mainnet; різні часи — лог `instrument_launch_modes_differ`). Немає рядка кешу — сітка лишається
з `BACKFILL_START_MS` (T5 має оновити інструменти до першого backfill). Наступний прохід, коли рядок кешу вже є,
закриває або обрізає відкриту долістингову прогалину: авторитетний скан починається з конфігу, а пропущені
свічки шукаються лише від лістингу. Funding цей зсув не застосовує.
Параметри задачі `backfill_candles` не змінювались: підлогу лістингу рахує виконавець у момент проходу.

`has_open_gap` / `open_gaps_in_window` читають лише відкриті рядки. `False` означає «відкритого рядка в цьому вікні
немає», а не «ряд уже перевіряли»: перед тим, як трактувати його як дозвіл торгувати, вікно має пройти детектор
(backfill викликає його після проходу свічок). Джерела деривативів (`open_interest`, `premium_index`,
`mark_candles`, `index_candles`, `long_short`) пише `derivatives.py` тим самим `sync_open_gaps`. `liquidations`
пише `liquidations.py` (розділ нижче). Два процеси, що зводять один ряд
одночасно, можуть зіткнутися на `uq_data_gaps_open` (`IntegrityError`): транзакція відкочується, а виклик розпізнає
це через `is_open_gap_conflict` і повторює (як `_record_candle_gaps` у backfill і `_record_gaps` у derivatives),
не зупиняючи інші ряди.

## Деривативи (T1.9, ТЗ §4.4)

П'ять рядів 1h для `research_symbols`: open interest, premium index, mark-свічки, index-свічки, long/short ratio.
Методи читання є лише в `BybitAdapter` (не в протоколі `ExchangeAdapter`): усі REST ідуть через rate limiter,
пріоритет `DATA`, група `MARKET`. Глибина історії ендпоінтів — `docs/data/derivatives-history.md`. Код не підставляє
дату «раніше біржа не віддає»: сітка починається з `max(BACKFILL_START_MS, лістинг)`, а відсутня точка після
лістингу лишається відкритою прогалиною.

Курсор ряду — `max(ts_ms)` у БД. Вставка `ON CONFLICT DO NOTHING`: повторний прохід не змінює кількість рядків і не
перезаписує вже збережене значення. Точка пишеться, лише якщо інтервал закритий за локальним годинником
(`close_time_ms ≤ now`). Порожнє вікно курсор не зупиняє: дані можуть починатися пізніше за лістинг, і ця дірка
має лишитися видимою. Внутрішню дірку позаду курсора цей прохід не закриває.

Вікно одного коміту — одна сторінка ендпоінта (open interest 200, kline 1000, long/short 500 годин). Символ, у якого
хоч один ряд довший за `INLINE_MAX_BARS` (168 годин), цілком іде в одну задачу `backfill_derivatives` (пріоритет 210,
окремий `dedup_key` від свічок). Її виконує `python -m app.jobs.worker`. Збій біржі на одному символі не зупиняє
інші: прохід розкладу повертає `failed_symbols`, задача кидає `DerivativesBackfillIncomplete` (у `jobs.error` —
той самий код `BACKFILL_INCOMPLETE`, у `result` — лічильники рядів і `failed_symbols`).

Параметри задачі: `symbols`, `interval` (`1h`), `start_ms`. Кінець діапазону — годинник у момент виконання.
`DerivativesSync.from_settings` бере лише `RESEARCH_SYMBOLS` (торговий символ, якого немає в цьому списку, не
качається). Розклад крутить колектор (`python -m app.data.collector`, ТЗ §4.4, §6.4) через свій `BybitAdapter` з
лімітером ролі `COLLECTOR` — розділ «Ліквідації» нижче. Funding лишається в `MarketDataSync` разом зі свічками
(торговий процес, T5; `docs/decisions/0011-funding-with-candles.md`).

`open` premium — close попередньої години й може лежати поза `[low, high]`: така свічка пишеться як є
(`docs/decisions/0009-premium-open.md`, міграція 0004). Зламаний діапазон години premium (`high < low`, `close` поза
`[low, high]`), неузгоджений OHLC і недодатну ціну mark/index адаптер не виправляє і не повертає: у БД дірка, у лог
`derivative_point_rejected`. Зберігається `openInterest` (сума сторін), не `singleOpenInterest`. Mark і index —
окремі `price_type` в одній таблиці й окремі прогалини.

## Потік ордерів (T2.26, ТЗ §4.4, рішення 0060)

Лише дослідження (фічі — T2.27, прогін — T2.28); live-колектора `publicTrade` немає, розкладу теж (T6.20): задачу ставить
`python -m app.jobs.enqueue order-flow` (`docs/runbooks/getting-started.md`, розділ 5А, крок 7) або `POST /data/order-flow`
(T6.18) — та сама перевірка параметрів (`validate_order_flow_request`). Пріоритет 270: задача в черзі не випереджає
`drift_check` (260), але задача, що вже виконується, його затримує — воркер не витісняє (ціна — `GET /data/order-flow/estimate`).

**Джерело.** Публічний архів `https://public.bybit.com/trading/<SYMBOL>/<SYMBOL><YYYY-MM-DD>.csv.gz` — один gzip на добу
UTC з усіма угодами (рядок — одна угода). Ключів немає; запит — `BybitAdapter.open_trade_archive_day` →
`app/exchange/trade_archive.py`, один токен публічної черги mainnet лімітера воркера (пріоритет `DATA`, група `MARKET`).
404 — `ArchiveDayMissing` (не повторюється), 429 — пауза черги, інше — `ExchangeError` (до трьох спроб доби з паузою
5 с і 10 с). Сирий файл не зберігається: шматки тіла розпаковує `zlib.decompressobj(wbits=31)` (і кілька gzip-членів
підряд), рядки розбираються в потоці (`asyncio.to_thread`), тож heartbeat воркера не блокується.

**Розбір.** Колонки — за назвою з заголовка: обов'язкові `timestamp, symbol, side, size, price`, `RPI` необов'язкова
(з'явилась пізніше: у файлах 2021–2023 її немає, у 2026 — є). `timestamp` — секунди з дробом 0–4 знаки рядком → ціле мс без `float`
(дріб обрізається; година — від цілих секунд, тож дріб її не зсуває). `size` і `price` — `Decimal` (точність 60,
неточна операція — помилка). `side` — `Buy`/`Sell` = сторона taker (перевірка — `docs/bybit-assumptions.md`, розділ 19).
Рядок поза добою, чужий символ, інша сторона, `size`/`price` ≤ 0, `RPI` ∉ {0, 1}, обрізаний чи зіпсований gzip, порожній
файл — уся доба пошкоджена (`ArchiveFormatError`), нічого не пишеться. Порядок рядків не важливий (у 2021 — спадний,
з 2023 — зростаючий).

**Години.** На годину: `n_trades`, `rpi_n_trades`, `buy_qty`, `sell_qty`, `buy_notional`, `sell_notional` (сума
`size × price`), `max_trade_notional`; година без угод — рядок нулів. До лістингу (`_series_floor`, як у деривативів)
рядків немає. Доба пишеться **однією транзакцією** (24 рядки, `ON CONFLICT DO NOTHING`) лише після повного розбору:
перервана доба не лишає частини; повтор задачі пропускає доби з повним набором рядків (без мережі) і качає решту по
`parallel_days` (`ORDER_FLOW_PARALLEL_DAYS`, 1…8) одночасно. Збій однієї доби не зупиняє інші доби й символи: наприкінці
`OrderFlowBackfillIncomplete` (`BACKFILL_INCOMPLETE`, у `result` — `failed_days` з причиною `missing`/`corrupt`/
`unavailable`).

**«Ще рано»** (T6.18, b3-ui.md розділ 7). Архів доби D з'являється близько 01:10 UTC доби D+1; термін — початок доби
D+2 UTC (`pending_from_ms`). До терміну 404 — не збій: доба йде в `pending_days` (`not_published`), задача `DONE`,
якщо інших збоїв немає; години такої доби без рядка чи без свічки 1h — `pending_hours`: нової прогалини не відкривають,
але й уже відкритої не закривають (даних немає, правило `data-jobs.md`). Межа рахується на момент кожної відповіді 404
і ще раз перед зведенням прогалин: якщо довгий прохід перетнув термін, доба, що «чекала», стає відсутньою. Після
терміну — звичайна прогалина (`missing_row`, `candle_missing`) і `failed_days`. `volume_mismatch`, `rpi_trades` і пошкоджений
файл — прогалина одразу. `TODO(verify-bybit)`: чи 404 — єдина ознака ще не опублікованої доби.

**Прогалини `order_flow`** (timeframe `1h`) зводяться авторитетно через `sync_open_gaps` на діапазоні задачі
`[start_ms, end)` після кожного проходу (до лістингу — не дірка). Година — прогалина, якщо: немає рядка (`missing_row`), немає свічки 1h (`candle_missing`),
`buy_qty + sell_qty ≠ candles.volume` точно (`volume_mismatch`), `rpi_n_trades > 0` (`rpi_trades` — угоди RPI не
відокремлено від решти, у фічі така година не йде). Колонки причини в `data_gaps` немає: кількість годин за причиною —
`jobs.result.gap_hours` і лог `order_flow_gap_reasons` (з першими годинами); перевірені години — `order_flow_hours_verified`.
Свічки, докачані пізніше, закривають прогалину наступним проходом без повторного завантаження доби: потік, завантажений
раніше за свічки, має одну прогалину на весь ряд, і повторний `enqueue order-flow` замінює її справжніми розбіжностями.
У серпні–грудні 2021 розбіжних годин сотні в кожного з 8 символів (720–1518), з 2022 — 0–9; свічки справні, розходиться
архів (рішення 0060, «Результат перевірок»; `docs/bybit-assumptions.md`, розділ 19). Дослідження викидає рядки, що читають
такі години, у зафіксованих межах (`app/ml/README.md`, «Дослідження потоку ордерів»).

## Ліквідації (T1.10, ТЗ §4.4)

Окремий процес `python -m app.data.collector` (він же качає хвіст деривативів — нижче). Торгових ключів не
використовує і ордерів не ставить. Слухає публічний
WebSocket Bybit `allLiquidation.{symbol}` для `research_symbols` (хост mainnet, як публічні дані воркера). Формат кадру,
сторона позиції і правила закриття години — `docs/data/liquidations.md`. Історії у біржі немає: простій і все, що було
до першої повністю прослуханої години, лишається відкритою прогалиною.

`LiquidationBook` пише годину символу, лише якщо його підписку підтверджено щонайменше за `CLOCK_MARGIN_MS` (1 с) до
початку години, кадр прийшов щонайменше через 1 с після її кінця (`SEAL_MARGIN_MS` = 30 с від кінця, довше за ping
20 с) і весь цей час годиннику вірили. Тиха година, прослухана цілком, — нулі. Недослухана година і година
зі зіпсованим кадром у таблицю не йдуть: їх закриє `sync_liquidation_gaps` як `data_gaps.source = liquidations`,
`timeframe = 1h`. Повторна вставка — `ON CONFLICT DO NOTHING`. Пізній кадр уже записаної години лише логується
(`liquidation_late_event`): id події біржа не дає, тож два однакові кадри в відкритій годині рахуються обидва.

**Годинник.** Межі години — за локальним годинником, події — за `T` біржі. Тому колектор тримає власний
`ClockGuard` (ТЗ §4.3, розділ «Час» нижче): `fetch_time` публічним REST через `BybitAdapter` з лімітером ролі
`COLLECTOR` (частка 20%, ТЗ §6.5). Книга читає `clock.state()` на кожному виклику, а `watch_clock` — після кожного
тіку `ClockGuard`. Годиннику не вірять (`CLOCK_UNVERIFIED`, `CLOCK_DRIFT`) або змінився `jump_epoch` (стрибок) →
відкриті години відкидаються (`liquidation_clock_untrusted`), записані й готові лишаються. Відлік повних годин
починається заново, коли годиннику знову вірять (`liquidation_clock_trusted`). `CLOCK_JUMP_UNRECONCILED` книга не
враховує: це про звірку рахунку, якої в колектора немає. Стрибок вона бачить за `jump_epoch`.

**Запис у БД** — окрема задача (`_Writer`): цикл читання лише смикає її після кожного кадру і БД не чекає, тож
повільна БД не робить здорове з'єднання «тихим». Прогалини зводяться на старті, після кожної сесії, після
невдалого з'єднання і раз на `GAP_SYNC_INTERVAL_MS` (60 с) або щойно годину записано. Після помилки БД
(`liquidation_save_failed` / `liquidation_gap_sync_failed`, з `failures` і `retry_in_ms`) наступна спроба — не
раніше `db_retry_delay_ms`, тож лог не повторюється на кожен кадр. Успіх після помилок —
`liquidation_db_recovered`. Невдалий запис години її не підтверджує: вона лишається в пам'яті. Після `stop` —
останній прохід без паузи, не довше `FINAL_FLUSH_TIMEOUT_MS` (інакше `liquidation_final_flush_timeout`, error).
Період до лістингу діркою не є, щойно в `instruments` є `launch_time_ms` (той самий `candle_scan_start_ms`, що у
свічок). Немає рядка кешу — сітка з `BACKFILL_START_MS`.

**Підписка.** Кожен символ — окремий запит із `req_id` = темою: mainnet відхиляє спільний запит цілком, якщо хоч
одна тема невідома. Відхилений символ — `liquidation_topic_rejected` (error) і прогалини лише для нього. Відхилено
всі — нове з'єднання.

**Деривативи** (ТЗ §4.4, §6.4). Поруч із потоком `run_derivatives` крутить `DerivativesSync.run_if_due` з того самого
`BybitAdapter` (частка `COLLECTOR`): перший прохід — щойно годиннику вірять, далі раз на `BACKFILL_INTERVAL_S`, після
збою — пауза самого `DerivativesSync`. Хвіст ≤ `INLINE_MAX_BARS` (168 год) качає колектор, довшу історію — воркер
(задача `backfill_derivatives`, її ставить той самий прохід). Поки годиннику не вірять, прохід не запускається
(`derivatives_waiting_for_clock`, warning): межа «закритої» години рахується за локальним годинником, а незакриту
біржову годину вставка `ON CONFLICT DO NOTHING` уже не виправила б. Підсумок проходу — `derivatives_synced` (лічильники
рядів, `job_symbols`, `failed_symbols`). Збій — `derivatives_sync_failed` (error; несподіваний виняток — з
трасуванням), і колектор ліквідацій працює далі: деривативи можна докачати пізніше, ліквідації — ні. `stop`
перериває прохід посеред (`derivatives_sync_interrupted`): вікна комітяться окремо, повтор ідемпотентний.

На одній БД — один колектор
(`COLLECTOR_LOCK_ID` = 3, `ctb-collector pid=N`). Реконект: від `RECONNECT_BASE_MS` (1 с), подвоєння, стеля
`RECONNECT_CAP_MS` (60 с), jitter `[пауза / 2, пауза]`; підтверджена підписка знову ставить паузу на базову.
Обрив, відхилено всі символи, тиша понад 60 с і немає відповіді на будь-яку підписку за 10 с
(`liquidation_subscribe_timeout`) — нове з'єднання. Відкриття з'єднання — не довше 15 с. SIGTERM/SIGINT зупиняють
колектор одразу: `stop` перериває і очікування кадру (після `stop` ping не йде, тож у тихому потоці кадру може не
бути хвилинами), і встановлення з'єднання; сокет, що відкрився разом зі `stop`, закривається без підписки.
Пріоритет ОС не знижується.

Коди виходу і команда — `apps/backend/README.md`. Добова перевірка за відкритими `data_gaps` — `docs/data/liquidations.md`,
«Як перевірити добу»; поодинокі годинні прогалини з підтверджених зовнішніх причин (сон Mac, обрив мережі)
допустимі, якщо колектор відновився сам (рішення 0058). Префікс від `BACKFILL_START_MS` або лістингу до першої повної години — очікуваний і
постійний. Дірка всередині вже зібраного хвоста — втрата.

## Час (T1.6, ТЗ §4.3)

`ClockGuard` блокує лише **нові входи**; захист і закриття стан годинника не питають. Коди причин — `ClockBlockReason`.
> Перед входом `state(scope).entries_allowed` читають `RiskGate` (T4.1) і цикл бота (T5.2, `CLOCK_BLOCKED`); у
> торговому процесі `ClockGuard` веде `guard_clock` (T5.1). У колекторі ліквідацій (T1.10) він не блокує входи, а
> вирішує, чи можна закривати години (розділ «Ліквідації» вище).

**Розбіжність з біржею.** `check_drift()` — при старті (ТЗ §11.1 п. 6) і кожні 10 хв. Один вимір — `fetch_time`
між двома читаннями годинника: локальний час — середина запиту, похибка — `⌈RTT / 2⌉` плюс `CLOCK_RATE_TOLERANCE_PPM`
(100 ppm) від віку виміру (монотонний і системний годинники йдуть з різною швидкістю; 120 мс за 20 хв). З трьох вимірів
береться той, що з найменшим RTT; вимір з RTT > `MAX_SAMPLE_RTT_MS` (1000 мс) відкидається
(`clock_drift_check_inconclusive`, `reason = high_rtt`); уся перевірка — не довше `DRIFT_CHECK_TIMEOUT_MS` (30 с,
реальний час циклу подій; інакше черга лімітера чи завислий запит зупинили б нові перевірки). Межа розбіжності
`|зсув| + похибка` **не менша** за `CLOCK_DRIFT_LIMIT_MS` (1000 мс) → `CLOCK_DRIFT` (`clock_drift_exceeded`, warning, з
`offset_ms`, `rtt_ms`, `bound_ms`, `local_clock` = `behind`/`ahead`). ТЗ: «більше 1 с» — блок, а повернення — лише коли
розбіжність «менша за 1 с», тож рівно 1000 мс блокує. Fail-closed: 900 мс зсуву при RTT 300 мс теж блокують.
Успіх — `clock_drift_ok` (info; якщо частина вимірів упала — з `partial_error_type`). Між перевірками зсув оцінюється
безперервно за зсувом системного годинника відносно монотонного: два кроки NTP по 0,6 с дають `CLOCK_DRIFT` без нового
запиту. Збій (`clock_drift_check_failed`, warning; не `ExchangeError` і не дедлайн — з трасуванням) або непереконлива
перевірка лишають попередній вимір, доки йому ≤ `DRIFT_RESULT_MAX_AGE_MS` (20 хв); далі й до першого виміру —
`CLOCK_UNVERIFIED`. Після першого збою решта вимірів перевірки не робиться. Поки годинник не підтверджено (немає
виміру, дрейф, після стрибка чи `request_recheck`) і після кожної невдалої перевірки (збій, лише виміри з завеликим
RTT, скасування) — навіть коли попередній вимір ще чинний — перевірка повторюється кожні `DRIFT_RECHECK_MS` (30 с).
Раніше після невдалої планової перевірки з чинним виміром наступна йшла через повний інтервал (10 хв) — рівно тоді,
коли вимір старів; на час останньої перевірки годинник ставав `CLOCK_UNVERIFIED`, і колектор ліквідацій 2026-12-08
втратив через це годину 15:00 UTC (T1.10).
Паралельна перевірка, що завершилась пізніше, старішим виміром новіший не замінює. `fetch_time` іде через rate limiter
з пріоритетом `RECONCILE` (група `MARKET`, IP-вага 1 на вимір).

**Сумнів у годиннику.** `request_recheck(reason=...)` (`clock_recheck_requested`, warning) скасовує чинний вимір
(`CLOCK_UNVERIFIED` до свіжого успішного) і просить перевірку негайно; вимір, початий до запиту, не зараховується.
Звірки не вимагає — це не стрибок. Викликатимуть: торговий клієнт при відмові за `recvWindow` (retCode `10002`, T3.2) і
приватний WS після реконекту (T3.5).

**Стрибок годинника.** `tick()` щосекунди порівнює, на скільки зрушили системний і монотонний годинники з попереднього
тіку. Розходження понад `CLOCK_JUMP_LIMIT_MS` (1000 мс; рівно 1000 — не стрибок, ТЗ: «понад 1 с») у будь-який бік —
`ClockJump` (`clock_jump_detected`, warning) і нова епоха: пробудження після сну на macOS / Linux (монотонний годинник
ОС у сні стоїть: macOS `mach_absolute_time`, Linux `CLOCK_MONOTONIC`), ручна зміна часу, крок NTP. Простій циклу подій
стрибком не є (обидва годинники пройшли однаково). Після стрибка:
- вимір попередньої епохи не чинний (`CLOCK_UNVERIFIED`), перевірка — одразу; вимір, початий до стрибка, відкидається
  (`reason = invalidated_during_check`, якщо інших немає);
- `CLOCK_JUMP_UNRECONCILED` для кожної **області звірки** (`scope`, акаунт — ТЗ §8.1), доки її звірку не підтверджено:
  квиток `begin_reconcile(scope)` береться до старту звірки, після успіху — `confirm_reconciled(ticket)`. Стрибок під
  час звірки лишається непідтвердженим (квиток старший за епоху); старіший квиток нічого не змінює; підроблений
  (епоха з майбутнього) чи не квиток — `ValueError`. Звірка одного акаунта не знімає блок іншого. Область, що ще не
  звірялась (новий бот після стрибка), заблокована до власної звірки (стартова звірка ТЗ §11.1 теж бере квиток).
  `state()` без `scope` — як для такої області: для рішення про вхід лише `state(scope)`. Підтвердження звірки не
  замінює свіжого виміру.

Так правило ТЗ «повертається в `RUNNING` лише тоді, коли розбіжність < 1 с і звірка пройшла» тримає сам годинник, окремо
для кожного акаунта, навіть якщо обробник стрибка не спрацював. `run(on_jump=..., sleep=...)` — тік щосекунди і
перевірка за розкладом; перевірка й обробник — окремі задачі (`TaskGroup`): завислий `fetch_time` не зупиняє детектор,
і друга перевірка поверх завислої не запускається. Помилка обробника — `clock_jump_handler_failed` (error), детектор
працює далі. `run` завершується лише скасуванням або винятком (`sleep`, помилка в коді) — тоді контролю часу більше
немає, і викликач має блокувати нові входи.

**Обмеження: пауза віртуальної машини.** Коли засинає Windows, VM WSL2 стоїть разом з обома локальними годинниками —
`tick()` різниці не бачить, а після пробудження годинник WSL2 може відставати. Це ловить лише час біржі: планова
перевірка (до 10 хв) або `request_recheck` від торгового клієнта (`10002` на першому ж приватному запиті, реконект WS).
Тест `test_paused_vm_is_invisible_to_ticks_and_caught_by_the_exchange` фіксує це обмеження; перевірка на реальній
WSL2 — T5.10 (ТЗ §12.1 вимикає сон).

Годинник не коригується: Bybit радить підписувати запити локальним часом із синхронізацією NTP (документація v5,
Authentication). `recvWindow` — `Settings.recv_window_ms` (`RECV_WINDOW_MS`, 5000 мс, `app/core/config.py`, діє з
T3.2); правило біржі `server_time − recv_window ≤ timestamp < server_time + 1000`: відставання годинника терпиться до
вікна мінус час передачі, а годинник, що випереджає біржу приблизно на 1 с і більше, ламає **всі** приватні запити,
включно з SL і закриттям (відкрите питання до ТЗ §4.3 — `docs/ai/tasks/T1.6.md`).

> T5.1 (є): `ClockGuard` у торговому процесі — один на процес, на публічному mainnet (`guard_clock`), `on_jump` → усі
> боти в `RECONCILING`, вихід — після звірки акаунта й `confirm_reconciled`, вихід з `run` → блок нових входів.
> Заплановано: T4.4 — перевірка часу і квиток у стартовій звірці; T4.5 — квиток у періодичній звірці після
> стрибка; T4.1/T5.2 — `state(scope).entries_allowed` перед входом, причина в `decision_log`; T3.2 —
> `options.recvWindow` CCXT з `Settings.recv_window_ms`, retCode `10002` → `request_recheck`; T3.5 — реконект WS →
> `request_recheck`. `clock_drift_exceeded`, `clock_jump_detected`, `clock_recheck_requested` — WARNING у Telegram
> (`app/notify/`).

## Таблиці БД

- `candles` — hypertable, PK `(exchange, symbol, timeframe, open_time_ms)`; `open/high/low/close/volume` — `NUMERIC`;
  лише закриті свічки (`CHECK (is_closed)`); `high ≥ max(open, close)`, `low ≤ min(open, close)`, `low > 0`,
  `volume ≥ 0`. Chunk — 7 днів, **compression після 7 днів** (`segmentby` = exchange, symbol, timeframe), retention
  немає (ТЗ §4.1). Вставка — `ON CONFLICT DO NOTHING`.
- `data_gaps` — `[from_ms, to_ms)` з `source` (`candles`, `open_interest`, `premium_index`, `mark_candles`,
  `index_candles`, `long_short`, `liquidations`, `order_flow`; mark і index — окремі ряди з окремими прогалинами),
  `detected_at_ms`, `resolved_at_ms` (дані докачано й перевірено). Частковий `UNIQUE (source, exchange, symbol,
  timeframe, from_ms) WHERE resolved_at_ms IS NULL` (`uq_data_gaps_open`): відкрита прогалина не дублюється
  (рядок зберігає id і `detected_at_ms`, межі оновлюються, T1.5), а закрита не заважає зареєструвати нову.
- `funding_rates` — PK `(exchange, symbol, funding_time_ms)`, `rate` (може бути від'ємним). Рядки пишуться за тим часом
  виплати, який дала біржа: крок між ними не завжди 8 год (`SOLUSDT` 2022-11-10…2022-12-20 платив кожні 2 год) і тут не
  перевіряється. Поточний інтервал символу — `instruments.funding_interval_min` (T2.31, рішення 0073).
- Деривативи — hypertables (chunk 30 днів, без compression), PK `(exchange, symbol, interval, ts_ms)`:
  `open_interest` (`open_interest ≥ 0`), `premium_index` (OHLC, можуть бути від'ємними; CHECK лише
  `high ≥ low`, `low ≤ close ≤ high`, `open` не обмежений — міграція 0004, рішення 0009), `long_short_ratio`
  (`buy_ratio`, `sell_ratio` ∈ [0, 1]), `liquidations_hourly` (`long_/short_` `count`, `qty` у базовій валюті,
  `notional` у USDT, усе ≥ 0; `ts_ms` — початок години). `mark_index_candles` — PK
  `(exchange, symbol, price_type, interval, ts_ms)`, `price_type` = `mark` / `index` (`docs/decisions/0005-schema-t0-4.md`).
- `order_flow_hourly` (T2.26, міграція 0019) — hypertable (chunk 30 днів, без compression), PK
  `(exchange, symbol, open_time_ms)` (початок години, `% 3600000 = 0`); `n_trades`, `rpi_n_trades` — `BIGINT`
  (`rpi_n_trades ≤ n_trades`); `buy_qty`, `sell_qty` (базова валюта), `buy_notional`, `sell_notional`,
  `max_trade_notional` (USDT) — `NUMERIC ≥ 0`; `n_trades = 0` ⇒ усі суми 0; `source` ∈ (`archive`, `ws`). Вставка —
  `ON CONFLICT DO NOTHING`.
- Таймфрейм/інтервал — `^[0-9]+(m|min|h|d|w)$`; символ — канонічний CCXT (`app.core.db.SYMBOL_RE`).

Схема створюється міграцією `migrations/versions/0001_initial_schema.py`; CHECK-и `premium_index` замінює
`0004_premium_open_unbounded.py`; обмеження й тригери перевіряють `tests/db/test_constraints.py`, `tests/db/test_guards.py` і `tests/db/test_migrations.py`.

## Стан реалізації

| Задача | Статус | Що зроблено |
| --- | --- | --- |
| T0.4 | `[x]` | таблиці свічок, прогалин, funding і деривативів; hypertables, compression `candles` |
| T1.4 | `[x]` | інкрементальний backfill закритих свічок 1h і funding; довга історія — задача `backfill_candles`; після проходу — детектор прогалин |
| T1.5 | `[x]` | детектор прогалин свічок → `data_gaps`; запит вікна `[start, end)`; без інтерполяції; запас остаточності останньої свічки; повтор при зіткненні процесів |
| T1.6 | `[x]` | `time_sync.py`: розбіжність з `fetch_time` (старт, 10 хв, з похибкою RTT і старіння), детектор стрибків щосекунди, епохи стрибків і квитки звірки по акаунтах, `request_recheck`, `RECV_WINDOW_MS` |
| T1.7 | `[x]` | початок сітки свічок від `launch_time_ms` (найраніший серед режимів); funding без цього зсуву |
| T1.9 | `[x]` | інкрементальний backfill п'яти рядів деривативів 1h для `research_symbols`; довга історія — `backfill_derivatives`; прогалини в `data_gaps` |
| T1.10 | `[x]` | колектор `python -m app.data.collector`: публічний WS `allLiquidation`, агрегат 1h long/short, реконект, прогалини; добова перевірка — за рішенням 0058 |
| T2.26 | `[~]` | архів угод Bybit → `order_flow_hourly`, прогалини `order_flow`, задача `backfill_order_flow`; повний backfill — частина 2/2 |

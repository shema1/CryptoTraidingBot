# Припущення про Bybit: результати перевірки (T3.7)

Перевірка припущень ТЗ §19 і всіх `TODO(verify-bybit)` торгового шляху на Bybit Testnet і Demo Trading.
Дата прогонів — **2026-11-19**, API v5, CCXT 4.5.91. Тут записані факти, які спостерігались на біржі. Що
з них випливає для коду, сказано в рядку «Наслідок».

Як відтворити: експерименти лежать у `apps/backend/experiments/`. Кожен друкує JSON з фактичними відповідями
біржі, без ключа, секрету й UID. Запуск з `apps/backend`: `PYTHONPATH=. uv run python -m experiments.<модуль>`.
Contract-набір на Demo — `uv run pytest -q -m demo tests/exchange/test_bybit_demo_contract.py`.

| Модуль | Що перевіряє | Де |
|---|---|---|
| `order_semantics` | `orderLinkId`, reduceOnly, IOC/PostOnly, TP/SL `Full`, trading-stop, плече, комісії, `endTime`, `recvWindow`, спрацювання SL, `minNotional` | Testnet |
| `private_ws` | auth, pong, порядок кадрів, кадр `wallet` | Testnet, Demo |
| `journal_lag` | затримка `execution/list` і журналу транзакцій | Testnet, Demo |
| `funding_settlement` | запис `SETTLEMENT` (funding) у журналі | Testnet |
| `kline_finality_mainnet` | остаточність свічки після `KLINE_FINALITY_MARGIN_MS` | mainnet, лише публічні дані без ключа |
| `key_permission_pairs` | яка пара дозволів ключа потрібна для linear (T3.9, розділ 15) | Testnet, окремі ключі `BYBIT_TESTNET_PROBE_*` |
| `kline_ws_parity` | свічка публічного WS (`confirm`, перше оновлення) проти REST; години деривативів на testnet-хості (T5.2, розділ 17) | mainnet і Testnet, лише публічні дані без ключа |
| `candle_feed_live` | `CandleFeed` на справжньому WS і REST: закриті свічки й `open[t]` проти REST; `fetch_candle_open` свічки, що формується (T5.2, розділ 18) | mainnet і Testnet, лише публічні дані без ключа |

Testnet не є mainnet: стакан тонкий, комісії інші (див. нижче), mark і last ціни розходяться сильніше. Тому
комісії й slippage на стопах тут перевірені лише як механіка. Реальні значення дадуть Demo-прогін (T5.11) і
7-денний Testnet-прогін (T7.2).

## 1. Тип акаунта Demo: статус UTA 1.0, поведінка UTA 2.0 (рішення 0033)

> Підсумок: Demo повертає `unifiedMarginStatus` 3, але за розрізняльними ознаками документації поводиться як UTA 2.0.
> `verify_account_config` на Demo приймає статус 3 лише за пробою `wallet-balance?accountType=CONTRACT`
> (`docs/decisions/0033-demo-uta-status-by-behaviour.md`). Підтримка Bybit (2026-11-20) підтвердила: обидва
> демо-акаунти власника — UTA 2.0. Нижче — хронологія з'ясування.

- `GET /v5/account/info` на Demo повертає `unifiedMarginStatus = 3`, тобто **UTA 1.0**. На Testnet — `5`
  (UTA 2.0). Режим маржі обох — `ISOLATED_MARGIN`.
- (До рішення 0033.) Адаптер підтримував лише UTA 2.0 (`SUPPORTED_UNIFIED_STATUSES = {5, 6}`), тому
  `verify_account_config` на Demo кидав `AdapterConfigError`: contract-набір Demo падав ще в фікстурі, і бот режиму Demo
  не стартував.
- За документацією v5 UTA 1.0 відрізняється саме там, де це важливо: маржа linear задається на символ
  (`switch-isolated`), а закриті ордери шукаються з `openOnly=2`, а не `1`.
- **Рішення власника (2026-11-19):** оновити акаунт до UTA 2.0 в інтерфейсі Bybit. Підтримку UTA 1.0 в адаптер не
  додавати. Після оновлення — повторити `test_bybit_demo_contract.py`.
- **Спроба оновлення (2026-11-19):** в інтерфейсі Bybit ні в основному акаунті, ні в демо немає ні версії UTA, ні
  кнопки оновлення. Новий стандартний субакаунт, створений того ж дня, у Demo Trading — **теж UTA 1.0**
  (`unifiedMarginStatus` 3; ключ Demo з нього пройшов `test_key_check_network.py` з `OK`). Тобто демо-акаунт
  створюється як UTA 1.0 незалежно від типу основного акаунта. Поле `uta` у `GET /v5/user/query-api` (`1`) лише
  ознака уніфікованого акаунта, версію UTA воно не показує.
- `POST /v5/account/upgrade-to-uta` на `api-demo.bybit.com` (ключ Demo, тіло `{}`; 2026-11-19, двічі: ~18:50 UTC і
  19:06 UTC — поза вікном «з :50 до :05», яке документація радить уникати) → `retCode 10016` «Internal System Error»;
  `unifiedMarginStatus` лишився `3` (перевірка `account/info` 30 с після кожної спроби). Третя спроба (19:18 UTC)
  ключем Demo з дозволами `Wallet: AccountTransfer, SubMemberTransferList` і `Exchange: ExchangeHistory` — той самий
  `10016`, статус `3`: справа не в дозволах ключа. Четверта спроба (19:30 UTC) — на Demo **основного** акаунта
  (ключ звідти, лише торгові дозволи; на цьому акаунті немає обмеження переказів, яке Bybit наклав на субакаунт при
  створенні) — теж `10016`, статус `3`. Ендпоінт оновлення на Demo не працює незалежно від акаунта й дозволів.
- **Рішення власника (2026-11-19):** звернутися в підтримку Bybit щодо переведення Demo на UTA 2.0; до відповіді
  мережеві перевірки — на Testnet (UTA 2.0), підтримку UTA 1.0 в адаптер не додавати. Звернення заповнено у
  формі Help Center (Tools → Demo Trading), 2026-11-19; відправка — після CAPTCHA, яку проходить власник.
- Інтерфейс (2026-11-19): у Demo основного акаунта інверсний `BTCUSD` торгується з панелі «Unified Trading Account»
  (ізольована маржа), кнопки чи банера «Upgrade to UTA 2.0» немає ні там, ні на сторінці активів. В UTA 1.0 інверсні
  контракти мали б окремий рахунок, тож за поведінкою інтерфейсу Demo схожий на UTA 2.0, хоча `account/info`
  повертає `3`. Гіпотеза (не перевірено): Demo функціонально UTA 2.0, а `unifiedMarginStatus` на Demo не відображає
  версію. Узгоджується з пробним прогоном 17/18 (зокрема `set-margin-mode` на рівні акаунта).
- **Перевірка гіпотези (2026-11-19, Demo основного акаунта проти Testnet `unifiedMarginStatus` 5 як контролю;
  ознаки — таблиця «API usage changes for UTA 2.0», docs v5 `acct-mode`):**

  | Ознака | UTA 2.0 за документацією | UTA 1.0 за документацією | Testnet (5) | Demo (3) |
  |---|---|---|---|---|
  | `wallet-balance?accountType=CONTRACT` | не підтримується | підтримується | `10001` «accountType only support UNIFIED.» | `10001` «accountType only support UNIFIED.» |
  | `order/history` без `orderStatus`, поки ордер активний | лише фінальні | активні й фінальні | активного немає | активного немає |
  | `instruments-info` inverse `BTCUSD` `unifiedMarginTrade` | `true` | `false` | `true` | `true` |
  | inverse `BTCUSD` позиція | `positionIdx` 0 | hedge можливий | `0` | `0` |
  | `order/realtime` linear, скасований ордер | `openOnly=1` | `openOnly=2` | видно з `1` і з `2` | видно з `1` і з `2` |

  Ордер для другої ознаки — LIMIT PostOnly BTCUSDT на мінімальну кількість за 60% ціни, скасований одразу;
  відкритих ордерів після прогону немає. **Висновок:** за обома розрізняльними ознаками (`CONTRACT`, історія ордерів)
  Demo поводиться як UTA 2.0; `unifiedMarginStatus` 3 на Demo не відображає фактичну поведінку акаунта. Як з цим
  бути в `verify_account_config` (зараз приймає лише 5/6) — рішення власника.
- **Рішення власника (2026-11-19):** перевіряти UTA 2.0 на Demo за поведінкою (рішення 0033); попереднє рішення
  «не додавати підтримку UTA 1.0» лишається в силі — справжній UTA 1.0 (проба `CONTRACT` успішна) відхиляється.
- Пробний прогін набору на Demo **без** перевірки UTA (тимчасовий модуль, видалено) пройшов **17 з 18** тестів:
  ордери, скасування, trading-stop, позиції, `execution/list`, баланс, журнал транзакцій, приватний WS з
  реконектом. Отже, усі потрібні ендпоінти й потоки в Demo доступні. Єдиний збій — журнал транзакцій відстає від
  виконань (розділ 6).
- **Відповідь підтримки Bybit (Customer Support, лист, отримано 2026-11-20):** обидва демо-акаунти власника
  (основного акаунта й субакаунта) уже на **UTA 2.0**, оновлення не потрібне. Чому `account/info` на Demo повертає
  `unifiedMarginStatus` 3, лист не пояснює; з питаннями щодо API підтримка радить звертатися в API Support Team
  (офіційний Telegram-канал Bybit). Висновок експерименту (Demo поводиться як UTA 2.0) підтверджено біржею. Статус
  на Demo лишається `3`, тож виняток і проба рішення 0033 лишаються: без них Demo не стартує.

## 2. `orderLinkId` (`clientOrderId`)

| Перевірка | Результат (Testnet) |
|---|---|
| Повтор id активного ордера | `110072` «OrderLinkedID is duplicate» |
| Повтор id після скасування ордера | `110072` |
| Повтор id після виконання ордера | `110072` |
| Довжина 36 (`tb` + `HOST_ID` + uuid4 hex) | приймається |
| Довжина 37 | теж приймається (документація каже «до 36») |

**Наслідок:** id не можна використати вдруге ні під час життя ордера, ні після нього. Це підтримує ідемпотентність
write-ahead (ТЗ §7.2): повторна відправка того самого запиту не створить другий ордер. Як довго біржа пам'ятає
id, не перевірялось (дні). Код і так ніколи не повторює id (`new_client_order_id`). Формат на 36 символів
укладається в ліміт.

## 3. reduceOnly

| Перевірка | Результат (Testnet) |
|---|---|
| reduceOnly MARKET і LIMIT без позиції | `110017` «current position is zero, cannot fix reduce-only order qty»; ордер **не створено** (у realtime його немає) |
| reduceOnly MARKET `qty` = 2 × позиція | прийнято; **біржа урізає `qty` ордера до розміру позиції** (`qty` = `cumExecQty` = позиція), статус `Filled`, `PartiallyFilledCanceled` немає; позиції після — 0, протилежна не відкривається |
| reduceOnly з номіналом нижче `minNotional` (DOGE: 0,06 USDT при мін. 5) | прийнято: `minNotional` на reduceOnly не діє |

**Наслідки:**
- `110017` означає саме «немає позиції для reduceOnly». Мапінг `OrderRejected` правильний: ордера на біржі немає.
- **Враховано в T3.10 (рішення 0035):** `_matches_intent` (`app/trading/submission.py`) приймає для виходу
  `0 < qty біржі ≤ qty наміру`, тож урізаний вихід після `SUBMISSION_UNKNOWN` стає `FILLED` без ескалації; приватний
  потік (`app/reconcile/stream.py`) закриває урізаний вихід `FILLED` за статусом біржі, коли fills досягли урізаної
  `qty` (`qty` наміру в БД не змінюється); `FakeExchangeAdapter` урізає `qty` reduceOnly так само і дає `FILLED`.
  Contract-тести `test_position_round_trip_with_protection` і `test_private_stream_delivers_a_protected_round_trip`
  закривають позицію виходом удвічі більшим за неї: REST і кадр WS `order` віддають `Filled` з `qty` = `cumExecQty` =
  позиція (Testnet і Demo, 2026-11-20).

## 4. Статуси ордерів (рішення 0027)

| Ситуація | `orderStatus` | Інше |
|---|---|---|
| LIMIT IOC без виконання | `Cancelled` | `rejectReason = EC_NoImmediateQtyToFill`, `cumExecQty = 0` |
| PostOnly, що забрав би ліквідність | `Cancelled` | `rejectReason = EC_PostOnlyWillTakeLiquidity` |
| TP/SL позиції після закриття позиції | `Deactivated` | `cancelType = CancelByTpSlTsClear` |
| SL спрацював | `Untriggered` → `Filled` (опитування раз на секунду; `Triggered` не встигли побачити) | у `order/history` — `Filled`, `orderLinkId` порожній |

`PartiallyFilledCanceled` побачити не вдалось: reduceOnly більший за позицію урізається (розділ 3), а
частковий IOC на тонкому стакані Testnet не відтворився. Лишається в мапінгу як документований статус.

## 5. TP/SL позиції в режимі `Full` і `trading-stop`

- Нативні SL/TP входу з'являються **окремими умовними ордерами**: `orderStatus = Untriggered`,
  `orderType = Market`, `stopOrderType = StopLoss`/`TakeProfit`, `createType = CreateByStopLoss`/
  `CreateByTakeProfit`, `orderLinkId = ""`, `reduceOnly = true`, `closeOnTrigger = true`, `timeInForce = IOC`,
  **`qty` = розмір позиції** (не `0`).
- `order/realtime` **без `orderFilter`** повертає їх разом зі звичайними ордерами. Список той самий, що з
  `orderFilter=StopOrder`.
- `trading-stop` з тим самим SL — `retCode 0` (не `34040`). Без позиції — `10001` «can not set tp/sl/ts for zero
  position».
- `trading-stop` **без `slTriggerBy` скидає тип тригера SL на `LastPrice`** (до того був `MarkPrice`). Адаптер
  завжди передає `slTriggerBy`/`tpTriggerBy` разом із ціною (`_protection_fields`), тож його це не зачіпає.
- Спрацювання SL (тригер за `MarkPrice` на 0,05% нижче mark): позицію закрито за ~27 с; виконання — taker,
  `execType = Trade`. Slippage від тригера на Testnet −0,16% (виконання **вище** тригера). Причина в розриві
  mark/last на Testnet, а не в реальному slippage. Реальне значення — T5.11/T7.2.

**Наслідок (T3.10, рішення 0035):** фейк показує TP/SL позиції умовними ордерами так само, а contract-тест
`test_position_round_trip_with_protection` вимагає цього від обох. Споживачам (PPM T4.3, звірка T4.4, Emergency Stop
T4.6) треба знати, що в списку відкритих ордерів будуть біржові ордери з `client_order_id = None`, `stop_order_type`
і `qty` = розмір позиції. Чи змінює `trading-stop` id умовного ордера — не перевірялось (фейк лишає той самий).

## 6. Затримки: realtime, `execution/list`, журнал транзакцій

| Що | Testnet | Demo |
|---|---|---|
| Ордер у `order/realtime` за `orderLinkId` після відповіді `order/create` (з RTT запиту ≈ 0,3 с) | 331–915 мс (5 замірів) | — |
| MARKET `Filled` одразу після відповіді | так | так (contract-набір) |
| Виконання в `execution/list` після закриття позиції | ≈ 0,4–0,5 с | **5,3–9,1 с** |
| Виконання в журналі транзакцій (`TRADE`) після `execTime` | ≈ 0,7–0,9 с | **5,5–10,1 с** (верхня межа, опитування раз на секунду) |
| `cashBalance` останнього запису = `walletBalance`, коли журнал наздогнав | так (6 циклів) | так (3 цикли) |
| WS: кадри execution/order/position/wallet після відповіді на ордер | 0,28–1,4 с | 0,25–1,3 с |

**Наслідки:**
- `LEDGER_OVERLAP_MS` (1 год) перекриває затримку журналу з великим запасом.
- На Demo REST-виконання відстають до ~10 с. Звірка (T4.4/T4.5), що порівнює позицію з fills одразу після події,
  має це враховувати: WS-кадр execution приходить раніше за `execution/list`.
- Contract-тест `test_position_round_trip_with_protection` перевіряє журнал одразу після виходу. На Demo він падає
  через цю затримку, тож тест треба навчити чекати (з межею).
- `FINAL_CHECK_MARGIN_MS` — запас на появу ордера в realtime після закриття вікна `recvWindow`. Спостережена
  затримка разом із RTT доходила до 0,9 с, тож у T3.10 запас збільшено з 1 с до 2 с (рішення 0035, ТЗ §7.2).

## 7. `recvWindow` (`10002`, рішення 0028 п. 11)

- Запит, підписаний на 30 с у минулому: `10002` «invalid request, please check your server timestamp or
  recv_window param: req_timestamp[…], server_timestamp[…], recv_window[5000]». Ордер **не створено**.
- Запит, підписаний на 30 с у майбутньому: те саме, ордер не створено.
- Отже, вікно перевіряє шлюз при отриманні запиту, до matching engine. Повідомлення містить час сервера.

**Наслідок:** код лишається як є. `10002` і далі веде в `SUBMISSION_UNKNOWN` і розв'язання за `clientOrderId`:
один експеримент не доводить, що так буде завжди, а ціна обережності — лише один цикл розв'язання.

## 8. Плече, режим маржі, маржа, ліквідація

- `set-leverage`: `1.23` приймається, `1.234` і `1.235` після `1.23` дають `110043` «leverage not modified»
  (біржа відкидає третій знак). **Крок 0,01 підтверджено** (`LEVERAGE_STEP`).
- `set-margin-mode` тим самим режимом (`ISOLATED_MARGIN`) — `retCode 0` «Request accepted», окремого коду «вже
  встановлено» немає.
- `wallet-balance` UNIFIED в isolated: `totalAvailableBalance`, `totalInitialMargin`, `availableToWithdraw` —
  порожні рядки. Доступна маржа адаптера `walletBalance − totalPositionIM − totalOrderIM − locked − bonus`
  збіглась із розрахунком за полями тієї ж відповіді.
- Ціна ліквідації біржі для лонга (MMR 0,5%): плече 10 → 57 316,2, `isolated_liq_price` → 57 414,1; плече 5 →
  50 947,6 проти 51 034,6. Оцінка на **0,17% ближча до входу**, тобто консервативна для перевірки «ліквідація не
  ближче за SL» (T2.2).

## 9. Комісії і `feeCurrency`

- Testnet: taker `feeRate = 0.001` (0,1%), `feeCurrency = "USDT"`, `execFee = execValue × feeRate`.
- **Demo: taker `feeRate = 0.000605` (0,0605%)**, `feeCurrency = "USDT"` (14 виконань SOL). Це було **більше** за
  taker 0,055% у `cost_model`; з T2.22 (рішення 0056) `CostModel()` за замовчуванням — 0,0605% для taker і maker
  (`app/risk/costs.py`, ТЗ §5.4).
- Mainnet перевірити не можна: потрібен live-ключ, а агент live-ключі не використовує (AGENTS.md). Ставку свого
  рівня VIP власник звіряє в акаунті (`GET /v5/account/fee-rate` або сторінка комісій) перед Live (чекліст T8.1).
  Див. «Відкриті питання».
- **Наслідок:** порожній `feeCurrency` → `USDT` в адаптері відповідає факту (поле на Testnet непорожнє, `USDT`).

## 10. `execution/list`

- `endTime` **включний**: запит зі `startTime = endTime = execTime` повертає це виконання.
- **`stopOrderType` у виконанні** (T5.3 3/3, Testnet 2026-12-02 — і REST `execution/list`, і приватний WS
  `execution`): спрацювання SL позиції дає виконання з `orderLinkId = ""` і `stopOrderType = StopLoss` (TP —
  `TakeProfit`, лише за документацією: на Testnet не відтворювалось); звичайний ордер — `UNKNOWN` або поля немає. Адаптер кладе тип у `Fill.stop_order_type`, `fills.py` —
  у `payload` події імпорту ордера біржі: за ним цикл бота пише slippage SL / TP, а ручне закриття без `orderLinkId`
  — ні. Тест: `tests/exchange/test_bybit_testnet_contract.py::test_triggered_stop_loss_execution_carries_stop_order_type`
  (SL на 0,03% нижче mark спрацював, прогін 26–31 с; тест читає потік увесь час очікування — без читання приватний
  WS «застаріває» за `ws_stale_s`).

## 11. Приватний WebSocket (T3.5)

| Перевірка | Testnet | Demo (`stream-demo`) |
|---|---|---|
| auth / subscribe | `op`, `success: true`, `ret_msg: ""`, `req_id`, `conn_id` | так само |
| відповідь на `{"op": "ping"}` | `{"op": "pong", "req_id", "args", "conn_id"}`, **без `success`** | так само |
| порядок кадрів одного MARKET | `execution` і `order` в одну мить (order — 3 рядки: ордер + SL + TP), далі `position` і `wallet` (+0–65 мс) | так само |
| кадр `wallet` | лише `USDT` (у REST теж лише `USDT`) | **лише `USDT`, хоча REST має `BTC`, `ETH`, `USDC`, `USDT`** |

**Наслідки:**
- Кадр `wallet` несе лише змінені монети, тож його значення використовувати не можна. Поточна схема
  (`BalanceUpdate` — лише сигнал перечитати баланс, `app/reconcile/stream.py`) правильна.
- Pong розпізнається за `op`, без `success`.
- `execution` приходить не пізніше за `order`, тож `order Filled` без fills у БД — рідкість (зайвий REST
  `execution/list` здебільшого не потрібен).
- Формат Demo збігається з Testnet.

**З документації Bybit** (v5, `websocket/private/position`, context7 2026-12-25; на біржі не перевірялось): кадр
`position` приходить після кожного створення, зміни чи скасування ордера, навіть якщо в позиції нічого не змінилося.
Тобто кадр може повторювати старий стан, і кадр без `stopLoss` не доводить, що SL зник: PPM перевіряє його свіжим
REST-читанням (рішення 0072).

## 12. Остаточність свічки на mainnet (`KLINE_FINALITY_MARGIN_MS`, T1.3)

- 10 хвилинних меж × 4 символи (BTC, ETH, SOL, DOGE). Свічку M1 запитано одразу після межі +
  `KLINE_FINALITY_MARGIN_MS` (500 мс) + 50 мс; усі чотири отримано за 0,55–1,5 с після межі (за часом біржі).
- Ті самі свічки, запитані знову через 5 с і 60 с, **не змінились у жодному з 40 випадків**; пропусків немає.
- **Наслідок:** запасу 500 мс на mainnet вистачає; `TODO(verify-bybit)` з T1.3 закрито. Свічки 1h мають ту саму
  механіку закриття, але окремо їх не перевіряли.

## 13. Funding у журналі транзакцій (рішення 0029)

Testnet, LONG `ETHUSDT` 0.01 (вхід 2026-11-19 ~16:15 UTC, закриття після funding 2026-11-20 00:00 UTC).

| Перевірка | Результат |
|---|---|
| поява запису `SETTLEMENT` | `transactionTime` = межа funding рівно (0 мс); у журналі — не пізніше ніж через 6,8 с |
| поля запису | `side` `Buy`, `size` = позиція, `tradePrice` — ціна розрахунку (1770.6), `feeRate` — **ставка funding** (0.000025), `funding` −0.00044265, `change` = `funding`, `cashFlow` 0, `fee` 0, `orderLinkId` порожній, `orderId`/`tradeId` — UUID |
| знак | LONG при додатній ставці платить → `funding` < 0: знак — з боку акаунта («+» — отримано), як у `AccountTransaction` |
| `change = cashFlow + funding − fee` | так, точно, у всіх 4 записах за прогін |
| округлення | `funding` — 8 знаків; `feeRate` у записі округлено до 6 знаків, тож перерахунок `size × tradePrice × feeRate` збігається не завжди (0.01 × 1791.45 × 0.000077 = 0.00137942, факт 0.00137369) |
| гаманець після запису | `walletBalance` = `cashBalance` запису точно, розбіжності округлення немає |
| розбір адаптером | `fetch_transactions` → `FUNDING` з тими самими `funding`/`change`, `fee` 0 |
| журнал `TRADE` після закриття | 774 мс |
| інтервал funding | **Testnet `ETHUSDT` — 120 хв** (`fundingInterval`; записи о 18:00, 20:00, 22:00, 00:00) |

Інтервал funding на mainnet (публічні дані, 2026-11-20): 828 USDT-перпетуалів — 451 по 480 хв, 372 по 240 хв,
5 по 60 хв. Усі 8 символів `DEFAULT_RESEARCH_SYMBOLS` — 480 хв.

**Наслідки:**
- Мапінг `SETTLEMENT` → `FUNDING` і рівність `change = cashFlow + funding − fee` (`LedgerMismatch`) правильні.
  Округлення funding не ламає точну рівність «приріст гаманця = сума `change`» (рішення 0029).
- Funding береться з поля `funding`, а не перераховується: ставка в `feeRate` округлена.
- Облік (`ledger`) від інтервалу не залежить: він читає журнал. Від інтервалу 8 год залежать бектест
  (`_FUNDING_INTERVAL_MS`, `app/ml/backtest.py`) і свіжість фічі (`FUNDING_MAX_STALE_MS`, `app/ml/features.py`).
  Для поточних символів це правильно. Символ з іншим або невідомим інтервалом до входу не допускається (T2.31,
  рішення 0073).
- На Testnet витрати на funding прогону T7.2 не переносити на mainnet: там інші ставки. Сам коротший інтервал витрат не
  збільшує — базова ставка менша пропорційно (ETH 0,000025 за 2 год = 0,0001 за 8 год).

**Інтервал станом на 2026-12-25 (T2.31, публічні GET без ключів):**

| Символ (USDT) | Mainnet | Testnet |
|---|---|---|
| BTC, XRP, BNB, ADA | 480 хв | 480 хв |
| ETH | 480 хв | 120 хв |
| SOL | 480 хв | 240 хв (значення міняється) |
| DOGE | 480 хв | 60 хв (значення міняється) |
| LTC | 480 хв | 480 хв, `Closed`; у тікері поля немає |

- **Поля.** `instruments-info.fundingInterval` — ціле число хвилин; `tickers.fundingIntervalHour` — рядок цілих годин
  (документація v5, context7: «only supports whole hours»). Для всіх символів таблиці, де є обидва поля, вони збіглися.
- **Історія mainnet.** `SOLUSDT` 2022-11-10 08:00 … 2022-12-20 08:00 UTC платив кожні 2 год, до й після — кожні 8;
  BTC і ETH весь листопад–грудень 2022 — кожні 8 год.
- **Інтервал міняється сам (Testnet, історія виплат за 60 діб).** SOL: коли ставка доходила до межі 0,005, виплати
  ставали щогодинними (12-11, 12-17, 12-18, 12-22), далі 2 год і знову 4. DOGE: те саме з межею 0,0058 (12-11, 12-20,
  12-22), далі 6 год і знову 8. ETH — стабільно 2 год.
- **Mainnet — не перевірено, `TODO(verify-bybit)`.** За прес-релізом Bybit
  (<https://www.prnewswire.com/news-releases/bybit-launches-dynamic-settlement-frequency-system-for-perpetual-contracts-302598179.html>)
  така сама система діє з 2025-10-30: ставка дійшла до межі — виплати щогодини, повернення без попередження, зміна видна
  не одразу (близько 4 хв). На старті з неї виключено, зокрема, `BTCUSDT` і `ETHUSDT`; `SOLUSDT`, `XRPUSDT`, `DOGEUSDT`
  у винятках не названо. Живого переходу на mainnet ми не бачили.
- **Витрати за 30 діб** (сума ставок, LONG): Testnet ETH 0,0450, SOL 0,3795, DOGE 0,1476, BTC −0,0303; mainnet BTC
  0,0027, ETH 0,0026, SOL 0,0022, DOGE 0,0017. Різницю дають ставки Testnet: і BTC з 8 год відрізняється так само сильно.

## 14. Ліміти запитів (документація v5, context7 2026-11-19)

`/v5/account/info` — 50/с, `/v5/account/transaction-log` — 25/с, `/v5/account/wallet-balance` — 50/с (усі
«not upgradable»). Консервативні групи `RateLimiter` (`ACCOUNT_INFO` 5/с, `TRANSACTION_LOG` 10/с) нижчі за ці
ліміти, тож лишаються. Для `/v5/user/query-api` ліміту в таблиці немає, лишається 5/с.

**IP-ліміт за хостами (документація v5, 2026-11-20, T3.11).** `/docs/v5/rate-limit`: 600 запитів / 5 с на IP
«applies to all traffic directed to `api.bybit.com`, `api.bybick.com`, and local site hostnames» (напр.
`api.bybit.kz`); перевищення — HTTP 403 «access too frequent», чекати щонайменше 10 хв. `api-testnet` і `api-demo` на
сторінці не згадано; сторінка Demo (`/docs/v5/demo`) — лише «Default rate limit, not upgradable». `/docs/v5/error`:
`10018` — «Exceeded the IP Rate Limit» (HTTP-статус і тривалість паузи не вказано), `10006` — «Too many visits.
Exceeded the API Rate Limit», HTTP 403 — серед причин «IP rate limit breached». Чи ділять `api-demo` / `api-testnet`
лічильник IP з mainnet — неперевірюване без навмисного бану; лімітер ставить паузу IP-подій на хост, що їх повернув,
а IP-вікно частки процесу тримає одне на всі хости (рішення 0034, «Доповнення T3.11»).

## 15. Пара дозволів ключа для linear (T3.9, Testnet, 2026-11-20)

Ключ створено в кабінеті Testnet (API трансакція, «Читання і запис») лише з галочками «Єдиний торговий акаунт →
Контракт: Ордери, Позиції». Окремої галочки для `Derivatives: DerivativesTrade` у формі немає: у розділі єдиного
торгового акаунта є лише «Контракт», «Контракти USDC» (за документацією — `Options: OptionsTrade`) і SPOT.

- `query-api` повертає `ContractTrade: Order, Position` **і** `Derivatives: DerivativesTrade`, `uta: 1`; класифікація —
  `OK`.
- `position/list` — `0`; LIMIT `PostOnly` Buy `BTCUSDT` 0.001 на ≈ 50% нижче ринку — `0`; скасування — `0`; відкритих
  ордерів після прогону немає.
- Ключі ботів Testnet і Demo (`test_key_check_network.py`) теж мають обидві пари.

Наслідок: у кабінеті пари не розділяються; ключ «лише `DerivativesTrade`» там створити неможливо, а чи можна
розділити пари через API керування ключами — не перевірялось. `TRADE_PERMISSIONS` вимагає обидві пари й
`ContractTrade: Position` (окрема галочка; без неї SL через `trading-stop`, ймовірно, не пройде — не перевірялось).
Бракує хоча б одного — `TRADE_PERMISSION_MISSING`, боти режиму не стартують (T3.12, рішення 0032, доповнення 2026-12-24).

## 16. Котирування і тир 1 risk limit (T4.1, mainnet і Testnet, 2026-11-21)

Read-only публічні запити без ключів (`BTCUSDT`, `category=linear`); контракт-тести `fetch_ticker` /
`fetch_risk_limit_tier1` пройшли на Testnet (`-m testnet`) і Demo (`-m demo`, публічні дані Demo — mainnet).

- `/v5/market/tickers`: `bid1Price`, `ask1Price`, `lastPrice`, `markPrice`, `fundingRate` (частка зі знаком),
  `nextFundingTime` (мс, рядок), `fundingIntervalHour`. Власної мітки часу в рядку немає — час дає `time` конверта.
  Поля, яких немає для контракту (`basis`, `deliveryTime` тощо), — порожні рядки; порожні `bid1Price`/`ask1Price`
  адаптер вважає нерозбірною відповіддю (вхід без книги неможливий).
- **Порожні поля, замір 2026-12-26** (T4.11, один знімок усіх `category=linear`, публічні запити без ключів):

  | USDT-перпетуали | mainnet | Testnet |
  |---|---|---|
  | усього | 847 | 853 |
  | порожня `fundingRate` або `nextFundingTime` | 0 | 0 |
  | є лише `bid1Price` / лише `ask1Price` | 0 / 0 | 53 / 64 |
  | немає обох сторін | 0 | 684 |

  Рядки без funding є в тій самій категорії, по 40 на кожному хості: `fundingRate = ""`, `nextFundingTime = "0"`,
  `fundingIntervalHour = ""`; переглянуті — строкові ф'ючерси. Щойно зняті з торгів `FLEXUSDT` і `BOBAUSDT` (mainnet)
  дають порожній `list`, стакан `FLEXUSDT` — порожній з обох боків. BTC, ETH, SOL і DOGE мають обидві сторони й funding
  на обох хостах.
- Наслідок: вхід (`fetch_ticker`) вимагає всіх полів, а ціна закриття Emergency Stop (`fetch_close_quote`) — лише
  потрібної сторони книги (рішення 0078).
- `/v5/market/risk-limit`: 35 тирів `BTCUSDT` однією сторінкою (`nextPageCursor` порожній). Тир 1: `id = 1`,
  `isLowestRisk = 1`, `riskLimitValue` 300 000, `maintenanceMargin` 0.0033, `maxLeverage` 150, `mmDeduction` —
  **порожній рядок** (нуль); тир 2: 2 000 000, 0.005, `mmDeduction` 510. Mainnet і Testnet збігаються.
- Наслідок для `RiskGate`: MMR тиру 1 `BTCUSDT` — 0,33%, а не 0,5% з досліджень; розмір рахується за MMR і
  deduction біржі (T2.2), а номінал входу не вищий за `riskLimitValue` тиру 1.

## 17. Публічний WS kline проти REST і деривативи Testnet (T5.2, mainnet і Testnet, 2026-11-27)

`experiments/kline_ws_parity.py`, 12 хв (20:59–21:11 UTC), без ключів. Тема `kline.{1|60}.{BTC,ETH,SOL,DOGE}USDT`
на `wss://stream.bybit.com/v5/public/linear` і `wss://stream-testnet.bybit.com/v5/public/linear`. Кожну свічку з
`confirm = true` після кінця прогону запитано через `fetch_candles` адаптера (вже після `KLINE_FINALITY_MARGIN_MS`) і
порівняно `open`, `high`, `low`, `close`, `volume` як `Decimal`.

- **`confirm` = REST.** Mainnet — 52 свічки (48 M1 і 4 H1, межа 21:00), Testnet — 53 (49 M1 і 4 H1): **розбіжностей
  0**. `confirm` для кожної свічки прийшов рівно один раз, оновлень тієї самої свічки після `confirm` не було.
- **`open` першого оновлення свічки `t` = `open` REST.** 44 перевірки на кожному хості (свічки, що почались після
  підписки), розбіжностей 0. Перше оновлення `t` приходить разом із `confirm` свічки `t-1`.
- **Затримка `confirm` від кінця свічки** (за часом біржі): mainnet 100–1310 мс, медіана 194; Testnet 710–1150 мс
  у звичайних хвилинах, але одна хвилина тонкого DOGEUSDT отримала перше оновлення й `confirm` лише через **24 с** після
  кінця (у хвилині, схоже, не було угод). H1 межі 21:00: mainnet 143–371 мс, Testnet 710–1150 мс.
- **Деривативи Testnet.** testnet-хост віддає години OI, premium, mark, index, long/short (`BTCUSDT`, 1h, останні
  6 год — 6 рядків, остання година `[T-2h, T-1h)` уже є) і funding (9 подій за 72 год) — так само, як mainnet.
- **Наслідок:** `TODO(verify-bybit)` b2 §5 «Звідки свічка» і крок 7 закрито — підтверджена WS-свічка торгує одразу,
  `open[t]` береться з першого оновлення `t`. REST-резерв після `settled_end_ms + KLINE_FINALITY_MARGIN_MS` потрібен
  не лише при розриві потоку: на тонкому ринку `confirm` може прийти на десятки секунд пізніше (сигнал тоді однаково
  stale, вхід не йде). Testnet-бот із моделлю на деривативах стартувати може (b2 §14 п. 2): години беруться з
  testnet-хоста. Перевірено на 1h лише одну межу; механіка закриття та сама, що на M1.

## 18. REST свічки, що формується, і наскрізний `CandleFeed` (T5.2, mainnet і Testnet, 2026-11-29)

**`open` свічки, що формується.** Разовий запит без ключів (2026-11-29, 10:50–10:56 UTC): REST kline
`start = end = t` (`category=linear`, `interval=1`) за 3–5 с після початку хвилини `t`, і той самий запит після кінця
`t`. BTC, ETH, DOGE M1, три хвилини на mainnet і Testnet. Свічка, що формується, приходить одним рядком, її `open`
дорівнює `open` остаточної REST-свічки: **18 з 18**, `high`/`low`/`close`/`volume` змінюються, `open` — ні. На цьому
стоїть `fetch_candle_open` (резерв `open[t]`, b2 §5 крок 7). Коли в свічці ще не було угод, рядок може бути
відсутній — тоді адаптер повертає `None`, і входу немає. Цей випадок не відтворився.

**Наскрізний `CandleFeed`** (`experiments/candle_feed_live.py`, 2026-11-29, два прогони — 6 і 3 хв, без ключів). Той
самий код, що й бот (`BybitAdapter.subscribe_kline_stream`, `fetch_candle_open`, `CandleFeed`), M1 BTC і DOGE на
mainnet і Testnet. Після прогону кожну віддану свічку порівняно з `fetch_candles`, а `open_price(t)` і
`fetch_candle_open(t)` — з `open` REST-свічки `t`.

- 36 свічок, усі закрив WS `confirm`; REST-резерв не знадобився. Дублів 0, розбіжностей OHLCV з REST 0.
- `open_price(t)` = REST — 28 з 28. Останню свічку кожної серії не перевірено: її `t` ще формувалась. `None` — 0.
- `fetch_candle_open` свічки, що формується, одразу після закриття `t-1` = REST — 28 з 28.
- Від межі до закриття свічки потоком: mainnet 150–250 мс (перша свічка після підписки — до 1150 мс), Testnet
  890–1110 мс. Це в межах розділу 17.
- `open[t]` відомий через 0,4–0,6 с після відкриття `t` на mainnet і 1,2–1,8 с на Testnet. Сюди входить і REST-запит
  `fetch_candle_open`, який експеримент робить перед `open_price`.
- **Наслідок:** на Testnet `open[t]` стає відомим лише після 1 с, тож ціль ТЗ §5.5 «менше 1 с» там недосяжна вже на
  вході в цикл. Жорстка межа `max_signal_age_ms` (5 с) запас лишає. Вимір затримки сигналу — частина 4/5.

## 19. Публічний архів угод `public.bybit.com/trading` (T2.26, mainnet без ключів, 2026-12-12)

Рішення 0060, розділ 1, чотири `TODO(verify-bybit)`. Лише GET публічних файлів і REST kline без ключів.
Скрипти перевірки — поза репозиторієм. Висновки:

- **Повнота (перевірка 4) — так, крім ADA 2021.** Для кожної години доби сума `size` (точно, `Decimal`) порівнювалась
  з `volume` REST kline 1h (`/v5/market/kline`, `category=linear`). Збіг 24/24 на 11 добах: LTC, DOGE, BTC 2026-12-10;
  ETH 2026-06-01; BNB 2025-09-01; XRP 2023-05-01; SOL 2022-03-01; ADA 2022-06-01; BTC 2021-08-22 і 2021-10-15;
  ETH 2021-09-01. **ADAUSDT 2021-08-22 — 11/24 годин розходяться** (до ±0,3 %, в обидва боки, сума доби теж);
  2021-10-15 — 3/24. Код не допускає розбіжності: така година — прогалина `order_flow` (`volume_mismatch`).
  Огляд після повного backfill — частина 2/2 T2.26.
- **RPI (перевірка 2).** Колонка `RPI` є лише в нових файлах: 2021–2023 — немає, 2026 — є, у всіх угодах `0`.
  Угод `RPI = 1` не знайдено. Парсер приймає обидва заголовки (колонки за назвою), `RPI` ∉ {0, 1} — доба пошкоджена,
  `RPI = 1` рахується в `rpi_n_trades`, і година стає прогалиною.
- **Сторона taker (перевірка 1) — так на добі 2026-12-11; доба 2026-12-12 ще не звірена.** У WS `publicTrade`
  `S` — сторона taker. Записано ≈ 75 хв WS `publicTrade` LTCUSDT і DOGEUSDT (2026-12-11 23:48:54 — 2026-12-12
  01:03:36 UTC, 15 778 угод, файл поза репо). Частина 2026-12-11 (23:48:54–23:59:59, LTC 724 і DOGE 560 угод) —
  збіг 1:1 в обидва боки за `trdMatchID` = `i`: `side` = `S`, `size` = `v`, `price` = `p`, `timestamp` у мс = `T`,
  `RPI` 0 = `false` у всіх 1 284 угодах. Решта ≈ 14 500 угод — доба 2026-12-12; файл доби з'являється ≈ 01:12 UTC
  наступної доби (`Last-Modified` файлів 2026-12-11), тож звірка — після 2026-12-13 01:12 UTC.
- **Блок-угоди (перевірка 3) — не спостерігалось.** У записі WS 0 угод з `BT = true`, тож чи потрапляють блок-угоди
  в архів (колонки `BT` там немає), цим записом не з'ясувати.
- **Формат.** Заголовок 2021: `timestamp,symbol,side,size,price,tickDirection,trdMatchID,grossValue,homeNotional,
  foreignNotional`; 2026 — те саме плюс `RPI`. `timestamp` — секунди з дробом 0–4 знаки (SOL і ADA 2022 — лише цілі
  секунди). Порядок рядків: 2021 — спадний за часом, з 2023 — зростаючий. `trdMatchID` без дублів у межах доби,
  `foreignNotional` = `size × price`. Доба, якої ще немає (чи до лістингу), — HTTP 404 від CloudFront/S3.
- **Обсяг і швидкість.** BTC 2026-12-10 — 4 545 243 угоди, 155 МБ gzip. Одне з'єднання CDN дає ≈ 2,6 МБ/с, чотири
  паралельні — ≈ 11,5 МБ/с разом (звідси `ORDER_FLOW_PARALLEL_DAYS` = 4). Розбір — ≈ 280 тис. угод/с на ядро.

## Не перевірено і куди передано

- Поля записів `LIQUIDATION` / `ADL` у журналі та чи входять бонуси й airdrop у `equity` і `change` → **T7.1**
  (chaos на Testnet: ліквідація мінімальної позиції) і **T7.2**. До того невідомий тип запису й далі дає
  `MalformedResponse` (fail-closed).
- `PartiallyFilledCanceled` і поведінка прив'язаних TP/SL при **частковому** виконанні входу → **T7.1**:
  частковий fill на тонкому стакані Testnet не відтворився.
- Чи росте `updatedTime` позиції при зміні SL (REST і WS) і на скільки `position/list` відстає від приватного WS після
  постановки чи зняття SL → задачі ще немає, підходить **T7.1**. До того код на це не спирається: кадр без SL
  перевіряє REST-читання, а відставання покриває повторна перевірка через `STOP_RECHECK_MS` (2 с; рішення 0072).
- Чи міняє Bybit інтервал funding на mainnet за тими самими правилами, що на Testnet, і за скільки часу нове значення
  з'являється в `fundingIntervalHour` (розділ 13) → **T8.1**.
- Чи порожніють `fundingRate`, `nextFundingTime` або сторони книги USDT-перпетуала між оголошенням делістингу й
  закриттям торгів: документація Bybit про це не каже, а символів з оголошеною датою в замірі 2026-12-26 не було
  (розділ 16) → задачі немає. Закриття від funding не залежить, вхід без нього відхиляється (рішення 0078).
- Реальний slippage стопів і комісії свого рівня VIP → **T5.11**, **T7.2**, **T8.1**.
- Округлення rebate мейкера в журналі (на Testnet rebate немає) → **T8.1**.
- Сторона taker на добі 2026-12-12 (≈ 14 500 угод запису WS) і видимість блок-угод (`BT`) в архіві угод
  (розділ 19) → **T2.26, частина 2/2** (у записі WS блок-угод не було).
- Як довго біржа пам'ятає використаний `orderLinkId` і як довго закритий ордер видно в `order/realtime` → **T7.2**
  (потрібні дні).

## Відкриті питання власнику

Питання про урізаний reduceOnly-вихід і `FINAL_CHECK_MARGIN_MS` вирішено в T3.10 (рішення 0035).

1. **Комісія taker у `cost_model`** (розділ 9): на Demo фактична ставка 0,0605%, у моделі витрат було 0,055% (ТЗ §5.4).
   Модель, що занижує комісію, завищує очікувану вигоду (`min_edge`) і бектест. **Вирішено 2026-12-08
   (рішення 0056):** default піднято до 0,0605% (T2.22, виконано); ставку mainnet звіряє власник у T8.1.
2. **Інтервал funding** (розділ 13): бектест і фіча funding припускають 8 год, а на mainnet 45% USDT-перпетуалів
   мають 4 год. Bybit може змінити інтервал символу. **Вирішено 2026-12-22 (напрям — власник) і 2026-12-25 (рішення
   0073, T2.31):** вхід і дослідження торгового символу — лише з інтервалом 480 хв, за кешем і за свіжим тікером,
   однаково в Demo, Testnet і Live; захист і закриття від інтервалу не залежать. Після повернення до 8 год входи
   відновлюються з новим знімком кешу: до 24 год або після рестарту.

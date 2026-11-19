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

Testnet не є mainnet: стакан тонкий, комісії інші (див. нижче), mark і last ціни розходяться сильніше. Тому
комісії й slippage на стопах тут перевірені лише як механіка. Реальні значення дадуть Demo-прогін (T5.11) і
7-денний Testnet-прогін (T7.2).

## 1. Тип акаунта Demo: UTA 1.0 (блокер Demo)

- `GET /v5/account/info` на Demo повертає `unifiedMarginStatus = 3`, тобто **UTA 1.0**. На Testnet — `5`
  (UTA 2.0). Режим маржі обох — `ISOLATED_MARGIN`.
- Адаптер підтримує лише UTA 2.0 (`SUPPORTED_UNIFIED_STATUSES = {5, 6}`), тому `verify_account_config` на Demo
  кидає `AdapterConfigError`. Contract-набір Demo падає ще в фікстурі, і бот режиму Demo не стартує.
- За документацією v5 UTA 1.0 відрізняється саме там, де це важливо: маржа linear задається на символ
  (`switch-isolated`), а закриті ордери шукаються з `openOnly=2`, а не `1`.
- **Рішення власника (2026-11-19):** оновити акаунт до UTA 2.0 в інтерфейсі Bybit. Підтримку UTA 1.0 в адаптер не
  додавати. Після оновлення — повторити `test_bybit_demo_contract.py`.
- Пробний прогін набору на Demo **без** перевірки UTA (тимчасовий модуль, видалено) пройшов **17 з 18** тестів:
  ордери, скасування, trading-stop, позиції, `execution/list`, баланс, журнал транзакцій, приватний WS з
  реконектом. Отже, усі потрібні ендпоінти й потоки в Demo доступні. Єдиний збій — журнал транзакцій відстає від
  виконань (розділ 6).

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
- Урізання `qty` розходиться з `_matches_intent` (`app/trading/submission.py`). Вихід, що потрапив у
  `SUBMISSION_UNKNOWN`, після урізання буде знайдений з іншою `qty` і піде в ескалацію `intent_mismatch`. Це
  безпечно, але потребує людини. Рішення — питання власнику (див. «Відкриті питання» нижче), реалізація — T3.10.
- `FakeExchangeAdapter` моделює це як «виконано на розмір позиції, залишок скасовано» (`CANCELED` з
  `filled_qty > 0`). Bybit натомість змінює саму `qty` ордера і дає `FILLED`. Узгодження фейку — T3.10.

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

**Наслідок для фейку:** Bybit показує TP/SL позиції в `fetch_open_orders`, а фейк — ні. Contract не вимагає
ні того, ні іншого. Споживачам (PPM T4.3, звірка T4.4, Emergency Stop T4.6) треба знати, що в списку відкритих
ордерів будуть біржові ордери з `client_order_id = None`, `stop_order_type` і `qty` = розмір позиції.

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
- `FINAL_CHECK_MARGIN_MS` (1 с) — запас на появу ордера в realtime після закриття вікна `recvWindow`. Спостережена
  затримка разом із RTT доходила до 0,9 с, тобто запас майже вичерпаний. Див. «Відкриті питання».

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
- **Demo: taker `feeRate = 0.000605` (0,0605%)**, `feeCurrency = "USDT"` (14 виконань SOL). Це **більше** за
  taker 0,055% у `cost_model` (`app/risk/costs.py`, значення з ТЗ §5.4).
- Mainnet перевірити не можна: потрібен live-ключ, а агент live-ключі не використовує (AGENTS.md). Ставку свого
  рівня VIP власник звіряє в акаунті (`GET /v5/account/fee-rate` або сторінка комісій) перед Live (чекліст T8.1).
  Див. «Відкриті питання».
- **Наслідок:** порожній `feeCurrency` → `USDT` в адаптері відповідає факту (поле на Testnet непорожнє, `USDT`).

## 10. `execution/list`

- `endTime` **включний**: запит зі `startTime = endTime = execTime` повертає це виконання.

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

## 12. Остаточність свічки на mainnet (`KLINE_FINALITY_MARGIN_MS`, T1.3)

- 10 хвилинних меж × 4 символи (BTC, ETH, SOL, DOGE). Свічку M1 запитано одразу після межі +
  `KLINE_FINALITY_MARGIN_MS` (500 мс) + 50 мс; усі чотири отримано за 0,55–1,5 с після межі (за часом біржі).
- Ті самі свічки, запитані знову через 5 с і 60 с, **не змінились у жодному з 40 випадків**; пропусків немає.
- **Наслідок:** запасу 500 мс на mainnet вистачає; `TODO(verify-bybit)` з T1.3 закрито. Свічки 1h мають ту саму
  механіку закриття, але окремо їх не перевіряли.

## 13. Funding у журналі транзакцій (рішення 0029)

> Прогін триває: позиція ETH на Testnet до funding 2026-11-20 00:00 UTC. Результати — нижче, після завершення.

## 14. Ліміти запитів (документація v5, context7 2026-11-19)

`/v5/account/info` — 50/с, `/v5/account/transaction-log` — 25/с, `/v5/account/wallet-balance` — 50/с (усі
«not upgradable»). Консервативні групи `RateLimiter` (`ACCOUNT_INFO` 5/с, `TRANSACTION_LOG` 10/с) нижчі за ці
ліміти, тож лишаються. Для `/v5/user/query-api` ліміту в таблиці немає, лишається 5/с.

## Не перевірено і куди передано

- Яка пара дозволів ключа обов'язкова для linear → **T3.9** (потрібні два окремі ключі, створює людина).
- Поля записів `LIQUIDATION` / `ADL` у журналі та чи входять бонуси й airdrop у `equity` і `change` → **T7.1**
  (chaos на Testnet: ліквідація мінімальної позиції) і **T7.2**. До того невідомий тип запису й далі дає
  `MalformedResponse` (fail-closed).
- `PartiallyFilledCanceled` і поведінка прив'язаних TP/SL при **частковому** виконанні входу → **T7.1**:
  частковий fill на тонкому стакані Testnet не відтворився.
- Реальний slippage стопів і комісії свого рівня VIP → **T5.11**, **T7.2**, **T8.1**.
- Як довго біржа пам'ятає використаний `orderLinkId` і як довго закритий ордер видно в `order/realtime` → **T7.2**
  (потрібні дні).

## Відкриті питання власнику

1. **reduceOnly-вихід, урізаний біржею** (розділ 3): дозволити в `_matches_intent` для reduceOnly
   `found.qty ≤ row.qty`? Інакше вихід, що потрапив у `SUBMISSION_UNKNOWN` і був урізаний біржею, ескалюється й
   вимагає людини. Зміна R3 (торгове ядро) — задача **T3.10**.
2. **`FINAL_CHECK_MARGIN_MS`** (розділ 6): збільшити з 1 с до 2 с? Затримка появи ордера в realtime разом із RTT
   доходила до 0,9 с. Зміна в бік меншого ризику, але R3 — задача **T3.10**.
3. **Комісія taker у `cost_model`** (розділ 9): на Demo фактична ставка 0,0605%, у моделі витрат — 0,055% (ТЗ §5.4).
   Модель, що занижує комісію, завищує очікувану вигоду (`min_edge`) і бектест. Підняти default до фактичної
   ставки (зміна ТЗ через `docs/decisions/`) чи лишити до звірки ставки mainnet у T8.1?

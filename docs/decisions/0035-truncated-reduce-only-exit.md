# 0035. Урізаний біржею reduceOnly-вихід, запас останньої перевірки 2 с, фейк за фактами Bybit

- **Дата:** 2026-11-20
- **Статус:** прийнято власником (T3.10). ТЗ §7.1 і §7.2 змінено (з підтвердженням).
- **Зачеплені розділи ТЗ:** §7.1 (стани ордера), §7.2 (розв'язання `SUBMISSION_UNKNOWN`, кроки 3–4), §9.1 (TP/SL позиції)
- **Зачеплені задачі:** T3.3 (розв'язання), T3.4 (fills), T3.5 (приватний потік), T3.7 (факти Bybit), T3.10; споживачі —
  T4.3 (PPM), T4.4/T4.5 (звірка), T4.6 (Emergency Stop)

## Контекст

T3.7 перевірила на Bybit Testnet (2026-11-19, `docs/bybit-assumptions.md`, розділи 3, 5, 6):

1. reduceOnly MARKET з `qty` більшою за позицію біржа приймає, **урізає `qty` самого ордера** до розміру позиції і
   дає `Filled` (`PartiallyFilledCanceled` не буває). Код очікував іншого:
   - `_matches_intent` (`app/trading/submission.py`) вимагав `found.qty == row.qty`: вихід, що потрапив у
     `SUBMISSION_UNKNOWN` і був урізаний, ескалювався як `intent_mismatch` і чекав людину;
   - на звичайному шляху fills у сумі дають розмір позиції, менший за `orders.qty`, тож `fills` ставить
     `PARTIALLY_FILLED`, а статус `Filled` з WS стан не міняв (`FILLED` веде лише `fills`). Ордер **назавжди**
     лишався активним `PARTIALLY_FILLED`, хоча на біржі він закритий. Змінити `orders.qty` не можна: тригер БД (міграція
     0001) дозволяє зміну `qty` лише ордеру біржі (`origin = 'EXCHANGE'`), і `qty` — це намір;
   - `FakeExchangeAdapter` моделював урізання як «виконано на позицію, залишок скасовано» (`CANCELED`), тож тести
     цього не бачили.
2. Новий ордер з'являється в `order/realtime` за 0,3–0,9 с після відповіді разом із RTT, а запас останньої перевірки
   «не знайдено» `FINAL_CHECK_MARGIN_MS` був 1 с — майже вичерпаний.
3. TP/SL позиції в режимі `Full` Bybit показує окремими умовними ордерами в `order/realtime` без фільтра
   (`Untriggered`, `client_order_id` порожній, `qty` = позиція), після закриття позиції — `Deactivated`. Фейк їх не
   показував.

## Рішення

1. **Відповідність наміру** (`_matches_intent`): для reduceOnly — `0 < found.qty ≤ row.qty`, для входу — точна
   рівність. Урізаний вихід після `SUBMISSION_UNKNOWN` стає `FILLED` за знайденим статусом `Filled` (одразу, fills
   дозавантажуються окремо) без ескалації; урізана `qty` біржі — `exchange_qty` у payload події. Вихід з `qty` біржі
   більшою за намір і вхід з будь-якою іншою `qty` — `intent_mismatch`, як і раніше.
2. **`FINAL_CHECK_MARGIN_MS` 1 с → 2 с.** Остання перевірка «не знайдено» — не раніше
   `якір + recv_window_ms + 1 с + 2 с`. Найбільше вікно (`recv_window_ms` 10 с) — 13 с, менше за мінімум
   `unknown_escalation_s` (30 с). Зміна в бік меншого ризику хибного «не існує → REJECTED».
3. **Звичайний шлях** (`app/reconcile/stream.py`; правило — `order_state.truncated_exit_filled`, одне для потоку й
   REST-звірки T4.4/T4.5): статус біржі `Filled` для reduceOnly
   ордера бота, у якого `qty` біржі < `orders.qty`, а fills у БД уже ≥ `qty` біржі, — перехід у `FILLED` (`WS`),
   з `exchange_qty` у payload події. `orders.qty` не змінюється. Якщо fills ще не наздогнали (подія виконання
   загубилась чи йде пізніше), `_FillCheck` несе цей статус: після дозавантаження fills за символом диспетчер
   застосовує його ще раз — і тоді, коли REST-дозавантаження впало, а WS-fill тим часом записано (рев'ю T3.10). Fills,
   що так і не наздогнали біржу, — `fills_lag` і звірка, як і раніше: без fills ордер не закривається. Вхід із
   меншою `qty` біржі цим правилом не закривається. Кадр WS `order` урізаного виходу на Testnet і Demo приходить
   з `qty` = `cumExecQty` = позиція і `Filled` (contract `test_private_stream_delivers_a_protected_round_trip`,
   2026-11-20).
4. **Фейк за фактами Bybit** (`app/exchange/fake.py`):
   - reduceOnly, що виконується одразу (MARKET, IOC, маркетабельний LIMIT), більший за позицію — `qty` ордера =
     позиція, `FILLED`. Для LIMIT, що стоїть у стакані, урізання не перевірялось: там лишається обмеження
     виконання розміром позиції;
   - TP/SL позиції — умовні ордери (`UNTRIGGERED`, `MARKET`, IOC, reduceOnly, без `client_order_id`, `qty` =
     позиція) у `fetch_open_orders` і в потоці. Зміна SL/TP чи розміру позиції — той самий ордер з новими полями;
     закриття позиції — `DEACTIVATED`; зняття SL/TP з позиції (`clear_position_protection`) — `CANCELED` (статус
     Bybit при знятті SL не перевірявся; для стану бота `Cancelled` і `Deactivated` однакові — `CANCELED`);
     спрацювання — сам умовний ордер `TRIGGERED → FILLED`, інший — `DEACTIVATED`.
   - Contract-тест `test_position_round_trip_with_protection` перевіряє обидва факти і на фейку, і на Testnet/Demo.

## Наслідки

- `FILLED` бота може мати `filled_qty < qty` (лише reduceOnly-вихід, урізаний біржею). Споживачі, що рахують
  «скільки закрито», беруть `filled_qty` / fills, а не `qty` (так і було: PnL — лише з fills).
- У `fetch_open_orders` фейку тепер є ордери біржі з `stop_order_type` і `client_order_id = None`. PPM (T4.3),
  звірка (T4.4/T4.5) і Emergency Stop (T4.6) мають відрізняти їх від ручних ордерів і не скасовувати SL позиції,
  поки вона відкрита (`.claude/rules/trading-core.md`, Emergency Stop).
- Запас 2 с діє й на виходи: повтор примусового закриття без SL, що потрапило в `SUBMISSION_UNKNOWN`, — не раніше
  `recv_window_ms + 3 с` від якоря (було + 2 с). Це враховує бюджет `protection_timeout_s` у T4.3.
- Не перевірено на Bybit і не змодельовано: чи змінює `trading-stop` id умовного ордера; урізання LIMIT reduceOnly,
  що стоїть, коли позиція зменшилась; поведінка прив'язаних TP/SL при частковому виконанні входу (T7.1).

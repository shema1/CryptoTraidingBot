---
name: order-state-machine
description: Використовуй при будь-якій зміні машини станів ордера, order manager, обробки fills, SUBMISSION_UNKNOWN, clientOrderId або order_events (apps/backend/app/trading/). Містить таблицю переходів і чекліст безпечної зміни.
paths:
  - "apps/backend/app/trading/**"
---

# Машина станів ордера

Джерело вимог: ТЗ §7 (`AppInfo.md`). Ця skill — чекліст, а не заміна ТЗ.

## Таблиця переходів (єдине джерело в коді: `trading/order_state.py`, `TRANSITION_SOURCES` / `ALLOWED_TRANSITIONS`)

| З | В |
|---|---|
| CREATED | SUBMITTING |
| SUBMITTING | OPEN, REJECTED, SUBMISSION_UNKNOWN |
| SUBMISSION_UNKNOWN | OPEN, PARTIALLY_FILLED, FILLED, REJECTED, CANCELED |
| OPEN | PARTIALLY_FILLED, FILLED, PENDING_CANCEL, EXPIRED, CANCELED |
| PARTIALLY_FILLED | FILLED, PENDING_CANCEL, CANCELED |
| PENDING_CANCEL | CANCELED, FILLED, PARTIALLY_FILLED |

Термінальні: FILLED, CANCELED, REJECTED, EXPIRED. Частковий fill + скасування залишку = CANCELED з `filled_qty > 0`.
`OPEN/PARTIALLY_FILLED/SUBMISSION_UNKNOWN → CANCELED` — скасування **біржею** без запиту бота (рішення 0027).
Джерело події задане для кожного ребра (`TRANSITION_SOURCES`): факти біржі (зокрема `OPEN → EXPIRED`) — лише
`WS`/`REST`, рішення бота (`CREATED → SUBMITTING`, `→ PENDING_CANCEL`, `SUBMITTING → SUBMISSION_UNKNOWN`) — лише
`LOCAL`, `SUBMISSION_UNKNOWN → REJECTED` — будь-яке («не знайдено» — бот, «знайдено відхиленим» — біржа). Тайм-аут
входу — скасування через `PENDING_CANCEL`, не локальний `EXPIRED`. Перший факт біржі (`EXCHANGE_ID_EDGES`) несе
`exchange_order_id`. Статус біржі → стан — `exchange_target`.

## Порядок роботи

1. Прочитай ТЗ §7.1–7.2 і поточний `order_state.py`.
2. Опиши зміну в термінах «який перехід додається/змінюється і чому». Якщо зміна не випливає з ТЗ — зупинись і запитай користувача (у `work` — `AGENTS.md`, «Дозволи автономної роботи»).
3. **Спочатку тести** (`tests/trading/test_order_state.py`):
   - кожен дозволений перехід проходить;
   - кожен НЕдозволений перехід (повний декартів добуток станів мінус дозволені) кидає `InvariantViolation` і логується;
   - перехід пише рівно один запис в `order_events` з джерелом (WS/REST/LOCAL);
   - конкурентне оновлення з тим самим `version` — один успішний, другий отримує конфлікт;
   - property-based тест (hypothesis): довільна послідовність подій ніколи не виводить зі множини валідних станів.
4. Реалізуй. Перевір:
   - write-ahead: `SUBMITTING` комітиться ДО мережевого виклику; мережевий виклик поза транзакцією;
   - таймаут/обрив/5xx → `SUBMISSION_UNKNOWN`, не `REJECTED`;
   - з термінальних станів переходів немає; після «не знайдено → REJECTED» **вхідний ордер не повторюється** (сигнал → `EXPIRED_UNEXECUTED`), а вихід `reduceOnly` повторюється **новим** ордером з новим `clientOrderId`, якщо позиція ще відкрита (ТЗ §7.2);
   - `clientOrderId = "tb" + HOST_ID + uuid4().hex` (36 символів, без дефісів; `HOST_ID` — 2 символи з `.env`);
   - fills дедуплікуються за `exec_id` (UNIQUE у БД + `ON CONFLICT DO NOTHING`); подія з WS і REST — одна й та сама; пише в `fills` лише `app/trading/fills.py` (`record_fill`/`ingest_fill`), рядок ордера — `FOR UPDATE` до вставки fill;
   - `filled_qty` — кеш (`order_state.sync_filled_qty`, без зміни `version`); стан від fill — лише `transition_order` з `WS`/`REST`; ордер біржі без `clientOrderId` — `order_state.import_exchange_order` (`EXCHANGE`, `FILLED`); середня ціна, комісії, PnL — лише з `fills` (`app/trading/pnl.py`).
5. Алгоритм `SUBMISSION_UNKNOWN` (ТЗ §7.2, рішення 0028, `app/trading/submission.py`): блок нових **входів** бота (виходи — ні) → `fetch_order_by_client_id` + WS → до 3 перевірок з інтервалом 2–3 с + звірка позиції → знайдено: відповідний стан / не знайдено: REJECTED (вхід — без повтору, вихід — новий ордер) → ескалація через `unknown_escalation_s` (бот `ERROR`, CRITICAL у Telegram). Покрий тестами кожну гілку з `FakeExchangeAdapter`.
6. Запусти `uv run pytest -q tests/trading && uv run mypy app/trading`.
7. Запусти skill `safety-check` (або субагента `trading-safety-reviewer`).

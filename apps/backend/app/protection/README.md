# `app/protection` — Position Protection Manager

## Призначення

Гарантує біржовий SL для кожної позиції: нативні TP/SL, fallback `set_position_protection`, стан `ENTRY_FILLED_UNPROTECTED` з примусовим закриттям після `protection_timeout_s`. Протокол Emergency Stop (ТЗ §10).

> Реалізовано: T4.3 (частина 1/3 — позиція з fills, `positions.py`). Заплановано: T4.3 (частини 2–3 — PPM
> `manager.py`), T4.6 (Emergency Stop, `emergency.py`).

Архітектура блоку Б1 (T4.3, T4.6): `docs/architecture/b1-trading-loop.md`.

## Розділи ТЗ

- ТЗ §9 — Position Protection Manager
- ТЗ §10 — Протокол Emergency Stop

## Публічний інтерфейс

### `positions.py` — позиція з fills (T4.3, Б1 §6.2)

Писачі `positions` — лише цей пакет і звірка (`app/reconcile/`, T4.4/T4.5; статичний тест
`tests/protection/test_track_position.py`). Розмір, середня ціна й PnL — лише з `fills`.

- `track_position(side, legs)` — чиста функція: позиція — fills символу від першого входу, поки нетто-кількість не
  повернеться в 0; `PositionTrack` (`qty`, `opened_qty`, `entry_price`, `realized_pnl`, `fees`, `closed_at_ms`,
  `flipped`). Перший fill не в бік позиції — `ValueError`.
- `apply_fill(session, account_id=, order_id=, finalize_flip=False)` — після запису fill (`fills.ingest_fill`):
  - перший fill **входу** (`reduce_only = False`, походження не `EXCHANGE`) без відкритої позиції → `positions`
    `OPEN`, `ENTRY_FILLED_UNPROTECTED`, `unprotected_since_ms` = час першого fill біржі, і `orders.position_id` входу
    (`order_state.link_position`) — в одній транзакції;
  - вхід, вихід чи ордер біржі при відкритій позиції символу → прив'язка ордера й перерахунок з fills;
  - ордер біржі (`EXCHANGE`: SL/TP позиції, ліквідація, ручна угода без id) позиції **не відкриває**: без відкритої
    позиції — `None` (невідома експозиція — звірка, ТЗ §11.4);
  - вхід проти відкритої позиції іншої сторони чи іншого бота, вхід без бота — `PositionAnomaly` (нічого не записано;
    викликач — CRITICAL і звірка).
- `refresh_position` — перерахунок з fills (`load_position_legs`: fills символу від початку позиції, крім ордерів
  іншої позиції). Сума виходів = сумі входів → `CLOSED`, `realized_pnl` = реалізований − комісії + funding з
  `ledger` (`(opened_at_ms, closed_at_ms]`), `closed_at_ms` — час fill, що закрив, `qty` — розмір угоди,
  `close_reason` — `EXIT` (ордер бота), `EXCHANGE` (ордер біржі), `FLIPPED`. Виходи **більші** за входи —
  позиція не закривається (`needs_backfill=True`: найімовірніше, fill входу ще не дійшов); після дозавантаження
  `finalize_flip=True` → `FLIPPED` і CRITICAL. Запізнілий ранній fill входу зсуває `opened_at_ms` і відлік дедлайну
  лише назад.
- `mark_protected` — біржа підтвердила SL (ненульовий `stop_loss`): `PROTECTED`, `sl_price` — підтверджене значення
  (з нього відновлюється зниклий SL).
- Порядок блокувань: рядок позиції `FOR UPDATE` → рядок ордера; `positions.version + 1` на кожному записі (OCC зі
  звіркою). Рядок `bots` не чіпається.
- Залишковий ризик: funding, якого ще немає в журналі на момент закриття, у `realized_pnl` не потрапляє.

## Стан реалізації

| Задача | Статус | Що зроблено |
| --- | --- | --- |
| T4.3 | `[~]` | частина 1/3: позиція з fills (`positions.py`), `order_state.link_position`, параметри `protection_timeout_s` / `protection_retry_s` |
| T4.6 | `[ ]` | Протокол Emergency Stop |

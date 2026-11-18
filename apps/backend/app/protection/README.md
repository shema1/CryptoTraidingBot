# `app/protection` — Position Protection Manager

## Призначення

Гарантує біржовий SL для кожної позиції: нативні TP/SL, fallback `set_position_protection`, стан `ENTRY_FILLED_UNPROTECTED` з примусовим закриттям після `protection_timeout_s`. Протокол Emergency Stop (ТЗ §10).

> Заплановано: T4.3 (PPM), T4.6 (Emergency Stop, `emergency.py`). Зараз пакет порожній (каркас T0.1).

Архітектура блоку Б1 (T4.3, T4.6): `docs/architecture/b1-trading-loop.md`.

## Розділи ТЗ

- ТЗ §9 — Position Protection Manager
- ТЗ §10 — Протокол Emergency Stop

## Публічний інтерфейс

Поки немає.

## Стан реалізації

| Задача | Статус | Що зроблено |
| --- | --- | --- |
| T4.3 | `[ ]` | Position Protection Manager |
| T4.6 | `[ ]` | Протокол Emergency Stop |

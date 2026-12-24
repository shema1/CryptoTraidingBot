---
name: db-migration
description: Використовуй, коли треба створити або змінити схему БД, SQLAlchemy-моделі, Alembic-міграцію або налаштування TimescaleDB (hypertable, compression).
paths:
  - "apps/backend/migrations/**"
  - "apps/backend/app/**/models.py"
---

# Міграція БД

1. Перевір таблицю ТЗ §15 і правила `.claude/rules/database.md`.
2. Зміни SQLAlchemy-моделі. Інваріанти — як обмеження БД (`UNIQUE`, `CHECK`, FK, часткові індекси), не лише в коді.
3. Створи **нову** міграцію: `uv run alembic revision --autogenerate --rev-id <NNNN> -m "<коротко>"` (номер — наступний за останнім у `migrations/versions/`; модуль нових моделей додай у `app.core.db.MODEL_MODULES`). Існуючі застосовані міграції не редагуй (hook це блокує).
4. Перевір згенерований файл вручну: autogenerate створює `CHECK` і часткові індекси нових таблиць з моделей, але **не помічає змін** `CHECK` в існуючих таблицях і не бачить TimescaleDB-функцій (`create_hypertable`, `set_integer_now_func`, `add_compression_policy`) та тригерів (append-only — `ctb_forbid_mutation()`) — допиши через `op.execute`. Права ролі `ctb_app` (рішення 0069): новій append-only таблиці — `REVOKE UPDATE … FROM ctb_app`, новій чи переписаній тригерній функції `ctb_*` — `SET search_path = pg_catalog, public, pg_temp`; звичайна таблиця дістає права сама.
5. Типи: час — `BIGINT` мс (`TimeMs`/`CreatedMs` з `app/core/db.py`); гроші — `NUMERIC` (`Money`); статуси — `TEXT + CHECK` (`enum_check()`). Назви обмежень ≤ 63 символів (інакше PostgreSQL обріже; довгим — явне `name=`).
6. Для великих таблиць (`candles`, `fills`, `order_events`) — індекси під реальні запити; без блокуючих операцій на заповнених таблицях без пояснення.
7. Допиши крок нової міграції в `test_upgrade_downgrade_upgrade` (`tests/db/test_migrations.py`) і запусти з кореня проєкту:
   ```bash
   scripts/test_backend.sh -q tests/db
   ```
   Тест сам робить `upgrade` → `downgrade` → `upgrade` і шукає розбіжності моделей на окремій тестовій БД. Вручну `alembic downgrade` не запускай: hook питає на нього дозволу, і робота стоїть.
8. У тестах `conn`/`migrated_db` — роль застосунку, `owner_conn`/`owner_db` — власник (підготовка, прибирання, перевірка самих тригерів). Додай тест, що обмеження реально спрацьовує (вставка дубля → `IntegrityError`).

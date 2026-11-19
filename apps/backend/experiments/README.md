# Експерименти над біржею (T3.7)

Скрипти, що перевіряють фактичну поведінку Bybit (ТЗ §19, `TODO(verify-bybit)`). Це не тести й не продакшн-код:
торговий процес їх не імпортує, pytest не збирає. Результати й висновки — `docs/bybit-assumptions.md`.
Пакет окремий від `app/`, бо скрипти навмисно роблять те, чого прод не робить: сирі запити з полями, яких немає в
домені, зсув часу підпису (`recv_window`), утримання позиції до funding.

Запуск — з `apps/backend`:

```bash
PYTHONPATH=. uv run python -m experiments.order_semantics [назва_експерименту ...]   # Testnet
PYTHONPATH=. uv run python -m experiments.private_ws testnet|demo
PYTHONPATH=. uv run python -m experiments.journal_lag testnet|demo
PYTHONPATH=. caffeinate -i uv run python -m experiments.funding_settlement            # Testnet, до 8 год
PYTHONPATH=. uv run python -m experiments.kline_finality_mainnet                      # mainnet, лише публічні дані
```

Безпека (`bybit_common.py`):
- лише режими `testnet` і `demo` з ключами з `.env`. Приватний хост звіряється з `PRIVATE_HOSTS` до першого запиту,
  тому ключ ніколи не піде на mainnet. Mainnet — тільки публічні ринкові дані без ключа (AGENTS.md);
- `HOST_ID` експериментів — `ex`, окремий від ботів і contract-наборів;
- перед відкриттям позиції за символом перевіряється, що її немає. Відкрите закривається reduceOnly у `finally`;
- вивід — JSON з полями відповідей біржі, без ключа, секрету, UID і `conn_id`.

Перевірка коду: `uv run ruff check experiments && uv run mypy --strict experiments`.

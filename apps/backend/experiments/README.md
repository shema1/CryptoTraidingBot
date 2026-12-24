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
PYTHONPATH=. uv run python -m experiments.kline_ws_parity [хвилин]                    # mainnet і Testnet, публічний WS kline проти REST (T5.2)
PYTHONPATH=. uv run python -m experiments.candle_feed_live [хвилин]                   # mainnet і Testnet, CandleFeed + fetch_candle_open проти REST (T5.2)
PYTHONPATH=. uv run python -m experiments.key_permission_pairs                        # Testnet, ключі BYBIT_TESTNET_PROBE_* (T3.9)
```

Безпека (`bybit_common.py`):
- лише режими `testnet` і `demo` з ключами з `.env`. Приватний хост звіряється з `PRIVATE_HOSTS` до першого запиту,
  тому ключ ніколи не піде на mainnet. Mainnet — тільки публічні ринкові дані без ключа (AGENTS.md);
- `HOST_ID` експериментів — `ex`, окремий від ботів і contract-наборів;
- перед відкриттям позиції за символом перевіряється, що її немає. Відкрите закривається reduceOnly у `finally`;
- вивід — JSON з полями відповідей біржі, без ключа, секрету, UID і `conn_id`.
- `key_permission_pairs` (T3.9) бере не ключ бота, а окремі ключі `BYBIT_TESTNET_PROBE_CONTRACT_*` /
  `BYBIT_TESTNET_PROBE_DERIV_*` (читає їх сам, не `Settings`; перевіряє ті, що є). Ордери — лише для ключа з
  класифікацією `OK` або `TRADE_PERMISSION_MISSING` (саме ключ без одного з торгових дозволів тут і перевіряється;
  боти з ним не стартують, T3.12); `Withdraw`, незнайомий дозвіл та інші результати зупиняють прогін. Ордер — далекий
  LIMIT `PostOnly`, скасовується одразу і ще раз у `finally` (якщо зняти не вдалось — вихід з помилкою й `orderLinkId`
  для ручного скасування);
- адаптер із ключем бере чергу акаунта на хості режиму (`limiter.for_account(id, host=PRIVATE_HOSTS[mode])`, T3.8, T3.11): у експерименту акаунта в БД немає — разовий id; лише публічні дані — `limiter.for_public(PUBLIC_HOSTS[mode])`.

Перевірка коду: `uv run ruff check experiments && uv run mypy --strict experiments`.

"""Яка пара дозволів ключа обов'язкова для торгівлі linear на UTA 2.0 (ТЗ §14, §19, рішення 0032, T3.9).

Ключі ботів мають обидві пари: `ContractTrade: Order` і `Derivatives: DerivativesTrade`. Скрипт перевіряє окремі
ключі Testnet без права виводу (ті, що є в `.env`):

- `BYBIT_TESTNET_PROBE_CONTRACT_API_KEY` / `_SECRET` — створений у кабінеті лише з «Контракт: Ордери, Позиції».
  Результат прогону 2026-11-20: біржа повертає й `Derivatives: DerivativesTrade`, ордер ставиться (розділ 15
  `docs/bybit-assumptions.md`);
- `BYBIT_TESTNET_PROBE_DERIV_API_KEY` / `_SECRET` — ключ лише з `DerivativesTrade` (+ `ContractTrade: Position`).
  **У кабінеті Bybit такий не створюється** (окремої галочки немає) — лише через API керування ключами; змінні
  лишено на випадок, якщо такий ключ з'явиться.

Ці змінні читає лише цей скрипт (`ProbeKeys`), а не `Settings`: боти й `credentials_for` їх не бачать.

На кожному ключі: `GET /v5/user/query-api` (дозволи й класифікація `classify_key_info`), читання позицій,
далекий LIMIT `PostOnly` Buy на мінімальну кількість (≈ 50% нижче ринку — не виконається) і негайне скасування.
Ордери — лише для ключа з класифікацією `OK` або `TRADE_PERMISSION_MISSING`: саме ключ без одного з торгових дозволів
скрипт і перевіряє (боти з таким ключем не стартують, T3.12). Будь-який інший результат (`WITHDRAW_ENABLED`,
`UNVERIFIABLE`, `READ_ONLY` …) і ключ без торгового дозволу, але з незнайомим, зупиняють прогін до ордерів.

Запуск з `apps/backend`: `PYTHONPATH=. uv run python -m experiments.key_permission_pairs`. Лише Testnet.
"""

from __future__ import annotations

import asyncio
from decimal import Decimal

from pydantic import SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict

from app.core.config import ENV_FILE
from app.exchange.bybit import ExchangeMode
from app.exchange.bybit_private import BybitCredentials
from app.exchange.key_check import WITHDRAW_PERMISSION, KeyCheckOutcome, KeyCheckResult, classify_key_info
from app.exchange.types import new_client_order_id
from experiments.bybit_common import (
    EXPERIMENT_HOST_ID,
    Session,
    ceil_step,
    emit,
    floor_step,
    instrument,
    last_close,
    raw_request,
    session,
)

SYMBOL = "BTC/USDT:USDT"
EX_SYMBOL = "BTCUSDT"
# З якими результатами перевірки ключа скрипт шле свій далекий LIMIT-ордер Testnet (і одразу скасовує).
ORDER_RESULTS = frozenset({KeyCheckResult.OK, KeyCheckResult.TRADE_PERMISSION_MISSING})


class ProbeKeys(BaseSettings):
    """Два тестові ключі Testnet для T3.9. Не частина конфігу процесу (`Settings`)."""

    model_config = SettingsConfigDict(
        env_file=ENV_FILE,
        env_file_encoding="utf-8",
        case_sensitive=False,
        env_ignore_empty=True,
        extra="ignore",
        frozen=True,
        hide_input_in_errors=True,
    )

    bybit_testnet_probe_contract_api_key: SecretStr | None = None
    bybit_testnet_probe_contract_api_secret: SecretStr | None = None
    bybit_testnet_probe_deriv_api_key: SecretStr | None = None
    bybit_testnet_probe_deriv_api_secret: SecretStr | None = None


def _credentials(key: SecretStr | None, secret: SecretStr | None, name: str) -> BybitCredentials | None:
    """Ключ або `None`, якщо його немає (перевіряються ті ключі, що є; хоча б один обов'язковий)."""
    if key is None and secret is None:
        emit({"key": name, "step": "skip", "reason": f"BYBIT_TESTNET_PROBE_{name.upper()}_API_KEY/_SECRET немає"})
        return None
    if key is None or secret is None:
        raise SystemExit(f"ключ {name} неповний: потрібні і _API_KEY, і _API_SECRET")
    return BybitCredentials(api_key=key, api_secret=secret)


def _code(body: dict[str, object]) -> dict[str, object]:
    return {"retCode": body.get("retCode"), "retMsg": body.get("retMsg")}


def orders_allowed(outcome: KeyCheckOutcome) -> bool:
    """Чи слати ордери цим ключем. Незнайомий дозвіл зупиняє й тоді, коли він лише в попередженнях, бо результат —
    `TRADE_PERMISSION_MISSING`: перевірка не знає, що він дає."""
    return outcome.result in ORDER_RESULTS and not any(w.startswith("unknown_permission:") for w in outcome.warnings)


async def _probe(name: str, credentials: BybitCredentials) -> None:
    async with session(ExchangeMode.TESTNET, credentials) as s:
        info = await s.adapter.fetch_api_key_info()
        outcome = classify_key_info(info)
        emit(
            {
                "key": name,
                "step": "query-api",
                "permissions": {c: list(i) for c, i in info.permissions.items() if i},
                "read_only": info.read_only,
                "uta": info.uta,
                "result": outcome.result.value,
                "reason": outcome.reason,
                "warnings": list(outcome.warnings),
            }
        )
        if any(WITHDRAW_PERMISSION in items for items in info.permissions.values()):
            raise SystemExit(f"ключ {name} має право виводу — замініть ключ; ордери не надсилаються")
        if not orders_allowed(outcome):
            why = "; ".join((outcome.reason, *outcome.warnings))
            raise SystemExit(f"ключ {name}: {outcome.result.value} ({why}) — ордери не надсилаються")
        await _orders(name, s)


async def _orders(name: str, s: Session) -> None:
    positions = await raw_request(s, "v5/position/list", {"category": "linear", "symbol": EX_SYMBOL})
    emit({"key": name, "step": "position/list", **_code(positions)})

    rules = await instrument(s, SYMBOL)
    reference = await last_close(s, SYMBOL)
    price = floor_step(reference * Decimal("0.5"), rules.tick_size)
    # `minNotional` рахується за ціною ордера, а не ринку: інакше відмова за розміром схожа на брак дозволу.
    qty = ceil_step(max(rules.min_qty, rules.min_notional * Decimal("1.1") / price), rules.qty_step)
    link_id = new_client_order_id(EXPERIMENT_HOST_ID)
    try:
        # Виклик create — усередині `try`: таймаут чи 5xx після відправки міг лишити ордер на біржі.
        created = await raw_request(
            s,
            "v5/order/create",
            {
                "category": "linear",
                "symbol": EX_SYMBOL,
                "side": "Buy",
                "orderType": "Limit",
                "qty": str(qty),
                "price": str(price),
                "timeInForce": "PostOnly",
                "orderLinkId": link_id,
                "positionIdx": 0,
            },
        )
        emit({"key": name, "step": "order/create", "qty": str(qty), "price": str(price), **_code(created)})
        if created.get("retCode") == 0:
            cancelled = await raw_request(
                s, "v5/order/cancel", {"category": "linear", "symbol": EX_SYMBOL, "orderLinkId": link_id}
            )
            emit({"key": name, "step": "order/cancel", **_code(cancelled)})
    finally:
        # Страховка: що б не сталося вище, ордер цього прогону знімається з книги; не вдалось — вихід з помилкою.
        realtime = await raw_request(
            s, "v5/order/realtime", {"category": "linear", "symbol": EX_SYMBOL, "orderLinkId": link_id}
        )
        result = realtime.get("result")
        rows = result.get("list") if isinstance(result, dict) else None
        open_rows = [
            r for r in (rows or []) if isinstance(r, dict) and r.get("orderStatus") in ("New", "PartiallyFilled")
        ]
        again: dict[str, object] = {}
        if open_rows:
            again = await raw_request(
                s, "v5/order/cancel", {"category": "linear", "symbol": EX_SYMBOL, "orderLinkId": link_id}
            )
            emit({"key": name, "step": "order/cancel-safety", **_code(again)})
        emit({"key": name, "step": "order/realtime", "open_left": len(open_rows), **_code(realtime)})
        if realtime.get("retCode") != 0 or (open_rows and again.get("retCode") != 0):
            raise SystemExit(f"ордер {link_id} міг лишитися в книзі Testnet {EX_SYMBOL} — скасуйте вручну")


async def main() -> None:
    keys = ProbeKeys()
    probes = {
        "contract": _credentials(
            keys.bybit_testnet_probe_contract_api_key, keys.bybit_testnet_probe_contract_api_secret, "contract"
        ),
        "deriv": _credentials(
            keys.bybit_testnet_probe_deriv_api_key, keys.bybit_testnet_probe_deriv_api_secret, "deriv"
        ),
    }
    present = {name: c for name, c in probes.items() if c is not None}
    if not present:
        raise SystemExit("немає жодного ключа BYBIT_TESTNET_PROBE_* у .env")
    for name, credentials in present.items():
        await _probe(name, credentials)


if __name__ == "__main__":
    asyncio.run(main())

"""Перевірка дозволів ключа на реальній біржі: Bybit Testnet і Demo Trading (ТЗ §14, §19, рішення 0032, T3.6).

Запуск: `uv run pytest -q -m "testnet or demo" tests/exchange/test_key_check_network.py`.
Ключі — `BYBIT_TESTNET_API_KEY/SECRET` і `BYBIT_DEMO_API_KEY/SECRET` у `.env` (лише торгівля, без права виводу).
Немає ключа — тест **падає** з інструкцією, а не пропускається (як contract-набір Testnet).

Що перевіряється (припущення ТЗ §19): `GET /v5/user/query-api` доступний у режимі, відповідь розбирається, ключ
бота класифікується як `OK` (немає `Withdraw`, усі дозволи з `SAFE_PERMISSIONS`, не лише читання) і має обидва
дозволи торгівлі linear з `TRADE_PERMISSIONS` (T3.9). Приватний хост звіряється до першого запиту — ніколи mainnet.
Лише читання: жодного ордера. Ключ і секрет у вивід тесту не потрапляють (лише білий список полів `details`).
"""

from __future__ import annotations

import sys
import uuid
from collections.abc import Iterator

import pytest

from app.core.clock import SystemClock, use_clock
from app.core.config import Settings
from app.exchange.accounts import credentials_for
from app.exchange.bybit import PRIVATE_HOSTS, BybitAdapter, ExchangeMode
from app.exchange.key_check import TRADE_PERMISSIONS, KeyCheckResult, check_key
from app.exchange.rate_limit import ProcessRole, RateLimitConfig, RateLimiter

_HINT = {
    ExchangeMode.TESTNET: "testnet.bybit.com → API Management; BYBIT_TESTNET_API_KEY і BYBIT_TESTNET_API_SECRET",
    ExchangeMode.DEMO: "bybit.com → Demo Trading → API Management; BYBIT_DEMO_API_KEY і BYBIT_DEMO_API_SECRET",
}


@pytest.fixture(autouse=True)
def fake_clock() -> Iterator[None]:
    """Реальний час: підпис запиту порівнюється з часом біржі."""
    with use_clock(SystemClock()):
        yield


async def _check(mode: ExchangeMode) -> None:
    settings = Settings()
    credentials, reason = credentials_for(settings, mode)
    if credentials is None:
        pytest.fail(
            f"немає ключа Bybit {mode.value} ({reason}): створіть API-ключ лише з правом торгівлі (без виводу) — "
            f"{_HINT[mode]} у .env (docs/runbooks/getting-started.md)"
        )
    limiter = RateLimiter(RateLimitConfig(role=ProcessRole.TRADING, share_pct=settings.rate_limit_share_trading_pct))
    adapter = BybitAdapter(
        mode=mode,
        limiter=limiter.for_account(uuid.uuid4(), host=PRIVATE_HOSTS[mode]),
        credentials=credentials,
        recv_window_ms=settings.recv_window_ms,
    )
    try:
        # До першого запиту: приватний хост — рівно хост режиму, ніколи mainnet.
        if adapter.private_origin != f"https://{PRIVATE_HOSTS[mode]}":
            pytest.fail(f"приватний хост не {mode.value}: {adapter.private_origin}")
        info = await adapter.fetch_api_key_info()
        outcome = await check_key(adapter)
    finally:
        await adapter.aclose()
        await limiter.aclose()
    granted = {(category, item) for category, items in info.permissions.items() for item in items}
    # Вивід лише з білого списку (`details`): ключ, UID та IP туди не потрапляють.
    sys.stdout.write(
        f"\n{mode.value}: result={outcome.result.value} reason={outcome.reason} details={outcome.details}\n"
    )
    assert ("Wallet", "Withdraw") not in granted, "ключ бота має право виводу — замініть ключ"
    assert outcome.result is KeyCheckResult.OK, outcome.details
    assert granted >= TRADE_PERMISSIONS, f"немає обох дозволів торгівлі linear (T3.9): {sorted(granted)}"


@pytest.mark.testnet
@pytest.mark.asyncio
async def test_testnet_key_has_no_withdraw_and_can_trade() -> None:
    await _check(ExchangeMode.TESTNET)


@pytest.mark.demo
@pytest.mark.asyncio
async def test_demo_key_has_no_withdraw_and_can_trade() -> None:
    await _check(ExchangeMode.DEMO)

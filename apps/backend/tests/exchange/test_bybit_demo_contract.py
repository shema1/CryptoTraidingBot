"""Contract-набір `ExchangeAdapter` проти Bybit Demo Trading з ключем (T3.7, ТЗ §19, рішення 0003).

Запуск: `uv run pytest -q -m demo tests/exchange/test_bybit_demo_contract.py`.
Ключ — `BYBIT_DEMO_API_KEY` / `BYBIT_DEMO_API_SECRET` у `.env` (Demo Trading → API Management, лише торгівля, без
права виводу; `docs/runbooks/getting-started.md`). Немає ключа — тест **падає** з інструкцією, а не пропускається.

Той самий набір, що на Testnet (`tests/exchange/contract.py`): ордери, позиція з SL/TP, trading-stop, execution list,
журнал транзакцій, баланс, приватний WS. Так перевіряється доступність у Demo усіх потрібних ендпоінтів і потоків
(ТЗ §19; результати — `docs/bybit-assumptions.md`).

Безпека набору: приватний хост — рівно `api-demo.bybit.com`, публічний — mainnet лише для читання ринкових даних
(ТЗ §13: у Demo ринкові дані ті самі, що на mainnet); обидва перевіряються до першого запиту, ключ Demo на mainnet
не потрапляє (`PRIVATE_HOSTS`). Набір відкриває мінімальну позицію за `BTC/USDT:USDT` на віртуальних коштах Demo і
закриває лише власний вхід; чужа позиція (бот Demo, ручна) — тест падає до будь-якого ордера (`contract.py`).
"""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator, Iterator

import pytest
import pytest_asyncio

from app.core.clock import SystemClock, use_clock
from app.core.config import Settings
from app.exchange.accounts import credentials_for
from app.exchange.adapter import ExchangeAdapter
from app.exchange.bybit import PRIVATE_HOSTS, BybitAdapter, ExchangeMode
from app.exchange.rate_limit import BybitHost, ProcessRole, RateLimitConfig, RateLimiter, RequestPriority
from app.exchange.types import MarginMode, Timeframe
from tests.exchange.contract import ContractMarket, ExchangeAdapterContract

_SYMBOL = "BTC/USDT:USDT"
_DEMO_PRIVATE = f"https://{PRIVATE_HOSTS[ExchangeMode.DEMO]}"
_MAINNET_PUBLIC = "https://api.bybit.com"
_MISSING_KEY = (
    "немає ключа Bybit Demo: на bybit.com → Demo Trading → API Management створіть ключ лише з правом торгівлі "
    "(без виводу) і додайте в .env BYBIT_DEMO_API_KEY і BYBIT_DEMO_API_SECRET (docs/runbooks/getting-started.md)"
)


@pytest.fixture(autouse=True)
def fake_clock() -> Iterator[None]:
    """Реальний час: `fetch_time`, підпис запиту й вікна виконань порівнюються з біржею."""
    with use_clock(SystemClock()):
        yield


def _as_adapter(adapter: BybitAdapter) -> ExchangeAdapter:
    return adapter


@pytest_asyncio.fixture
async def adapter() -> AsyncIterator[ExchangeAdapter]:
    settings = Settings()
    credentials, _reason = credentials_for(settings, ExchangeMode.DEMO)
    if credentials is None:
        pytest.fail(_MISSING_KEY)
    limiter = RateLimiter(RateLimitConfig(role=ProcessRole.TRADING, share_pct=settings.rate_limit_share_trading_pct))
    bybit = BybitAdapter(
        mode=ExchangeMode.DEMO,
        limiter=limiter.for_account(uuid.uuid4(), host=BybitHost.DEMO),
        credentials=credentials,
        recv_window_ms=settings.recv_window_ms,
        ws_stale_ms=settings.ws_stale_s * 1000,
    )
    try:
        # До першого запиту: приватний хост — Demo, публічний — mainnet (лише ринкові дані), ніколи testnet.
        if bybit.private_origin != _DEMO_PRIVATE:
            pytest.fail(f"приватний хост не demo: {bybit.private_origin}")
        if bybit.public_origin != _MAINNET_PUBLIC:
            pytest.fail(f"публічний хост demo має бути mainnet: {bybit.public_origin}")
        await bybit.set_margin_mode(priority=RequestPriority.RECONCILE, symbol=_SYMBOL, mode=MarginMode.ISOLATED)
        await bybit.verify_account_config([_SYMBOL])
        yield _as_adapter(bybit)
    finally:
        await bybit.aclose()
        await limiter.aclose()


@pytest.fixture
def contract_market() -> ContractMarket:
    # `host_id` — окремий для набору, не збігається з ботами Demo.
    return ContractMarket(
        symbol=_SYMBOL, host_id="dm", mode="demo", timeframe=Timeframe.H1, history_bars=5, max_time_skew_ms=5_000
    )


@pytest.mark.demo
class TestBybitDemoContract(ExchangeAdapterContract):
    """Contract-набір на Bybit Demo Trading."""

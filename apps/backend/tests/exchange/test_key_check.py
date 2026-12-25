"""Перевірка дозволів ключа Bybit (ТЗ §14, T3.6): розбір `GET /v5/user/query-api`, класифікація, збої.

Відповіді — за документацією Bybit v5 (context7, 2026-11-19). Ключі — вигадані значення, не реальні.
"""

from __future__ import annotations

import traceback
from collections.abc import Mapping
from itertools import combinations

import pytest
from pydantic import SecretStr
from structlog.testing import capture_logs

from app.core.clock import FakeClock
from app.exchange.bybit import BybitRawResponse
from app.exchange.bybit_codes import PATH_API_KEY_INFO
from app.exchange.errors import (
    AdapterConfigError,
    ExchangeAuthError,
    ExchangeTimeout,
    ExchangeUnavailable,
    MalformedKeyInfo,
    MalformedResponse,
    RateLimited,
    RequestRejected,
)
from app.exchange.key_check import (
    NOTE_MAX_LEN,
    TRADE_PERMISSIONS,
    ApiKeyInfo,
    KeyCheckResult,
    check_key,
    classify_key_info,
    key_fingerprint,
)
from app.exchange.models import KEY_CHECK_RESULTS
from app.exchange.rate_limit import EndpointGroup, RequestPriority
from tests.exchange.test_bybit_private import Params, _err, _open
from tests.exchange.test_bybit_public import _ok, _raw

API_KEY = "XXkeyForTests0123"
API_SECRET = "XXsecretForTests0123456789abcdef"  # noqa: S105 — вигаданий рядок
# Дозволи торгівлі linear, без яких ключ — `TRADE_PERMISSION_MISSING` (T3.12). Як ключ бота з кабінету Testnet (T3.9):
# галочка «Контракт: Ордери» дає і `Derivatives: DerivativesTrade`.
TRADE = {"ContractTrade": ("Order", "Position"), "Derivatives": ("DerivativesTrade",)}


def _key_body(**overrides: object) -> dict[str, object]:
    body: dict[str, object] = {
        "id": "13770661",
        "note": "ctb",
        "apiKey": API_KEY,
        "readOnly": 0,
        "secret": "",
        "permissions": {
            "ContractTrade": ["Order", "Position"],
            "Spot": [],
            "Wallet": ["AccountTransfer", "SubMemberTransferList"],
            "Options": [],
            "Derivatives": ["DerivativesTrade"],
            "Exchange": [],
            "Earn": [],
            "FiatP2P": [],
            "BlockTrade": [],
            "Affiliate": [],
            "NFT": [],
            "CopyTrading": [],
        },
        "ips": ["203.0.113.7"],
        "type": 1,
        "deadlineDay": -2,
        "expiredAt": "",
        "createdAt": "2026-11-01T10:00:00Z",
        "uta": 1,
        "userID": 24617703,
        "inviterID": 0,
        "vipLevel": "No VIP",
        "mktMakerLevel": "0",
        "affiliateID": 0,
        "rsaPublicKey": "",
        "isMaster": False,
        "parentUid": "24617000",
        "kycLevel": "LEVEL_DEFAULT",
        "kycRegion": "",
    }
    body.update(overrides)
    return body


def _info(**overrides: object) -> ApiKeyInfo:
    values: dict[str, object] = {
        "read_only": False,
        "permissions": {**TRADE, "Wallet": ("AccountTransfer",)},
        "ip_bound": True,
        "is_master": False,
        "deadline_day": None,
        "expired_at": None,
        "uta": 1,
    }
    values.update(overrides)
    return ApiKeyInfo(**values)  # type: ignore[arg-type]


def _key_handler(body: dict[str, object]):  # type: ignore[no-untyped-def]
    def handler(path: str, _params: Params) -> BybitRawResponse:
        assert path == PATH_API_KEY_INFO
        return _raw(body)

    return handler


# --- Відповідність переліку в БД ---


def test_results_match_the_database_check_constraint() -> None:
    assert set(KEY_CHECK_RESULTS) == {item.value for item in KeyCheckResult}


# --- Розбір відповіді адаптером ---


@pytest.mark.asyncio
async def test_adapter_parses_query_api_without_keeping_the_key(fake_clock: FakeClock) -> None:
    async with _open(fake_clock, _key_handler(_ok(_key_body()))) as (adapter, limiter, private):
        info = await adapter.fetch_api_key_info()
    assert private.calls == [(PATH_API_KEY_INFO, {})]
    assert limiter.priorities == [RequestPriority.RECONCILE]
    assert limiter.groups == [EndpointGroup.API_KEY_INFO]
    assert info.read_only is False
    assert info.permissions["ContractTrade"] == ("Order", "Position")
    assert info.permissions["Wallet"] == ("AccountTransfer", "SubMemberTransferList")
    assert info.ip_bound is True
    assert info.is_master is False
    assert info.uta == 1
    assert info.note == "ctb"
    assert API_KEY not in repr(info)


@pytest.mark.asyncio
@pytest.mark.parametrize(("note", "expected"), [("", None), (5, None), (None, None)], ids=["empty", "int", "null"])
async def test_odd_note_is_ignored_not_malformed(fake_clock: FakeClock, note: object, expected: str | None) -> None:
    async with _open(fake_clock, _key_handler(_ok(_key_body(note=note)))) as (adapter, _limiter, _private):
        info = await adapter.fetch_api_key_info()
    assert info.note is expected


def test_note_is_kept_short_in_details() -> None:
    outcome = classify_key_info(_info(note="n" * 200))
    assert outcome.details["note"] == "n" * NOTE_MAX_LEN


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("ips", "bound"),
    [(["203.0.113.7"], True), (["*"], False), ([], False), ([""], False), (["*", "203.0.113.7"], True)],
    ids=["ip", "star", "empty", "blank", "mixed"],
)
async def test_ip_binding(fake_clock: FakeClock, ips: list[str], bound: bool) -> None:
    async with _open(fake_clock, _key_handler(_ok(_key_body(ips=ips)))) as (adapter, _limiter, _private):
        info = await adapter.fetch_api_key_info()
    assert info.ip_bound is bound


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "overrides",
    [
        {"readOnly": 2},
        {"readOnly": "0"},
        {"readOnly": True},
        {"permissions": []},
        {"permissions": {"Wallet": "Withdraw"}},
        {"permissions": {"Wallet": [1]}},
        {"ips": "*"},
        {"isMaster": "false"},
        {"deadlineDay": "3"},
    ],
    ids=repr,
)
async def test_malformed_key_info_is_not_guessed(fake_clock: FakeClock, overrides: dict[str, object]) -> None:
    async with _open(fake_clock, _key_handler(_ok(_key_body(**overrides)))) as (adapter, _limiter, _private):
        with pytest.raises(MalformedResponse):
            await adapter.fetch_api_key_info()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("overrides", "read_only", "withdraw"),
    [
        ({"readOnly": 1, "ips": None}, True, False),
        ({"readOnly": 0, "ips": None}, False, False),
        ({"readOnly": "1"}, None, False),
        ({"readOnly": 0, "permissions": {"Wallet": [1, "Withdraw"]}}, False, True),
        ({"readOnly": None, "permissions": {"Wallet": ["Withdraw"]}}, None, True),
        # Лише значення: назва категорії — не дозвіл.
        ({"readOnly": 0, "permissions": {"Withdraw": None}}, False, False),
    ],
    ids=["read-only", "write", "flag-broken", "withdraw", "withdraw-and-flag", "category-name"],
)
async def test_malformed_key_info_keeps_known_facts_without_the_answer(
    fake_clock: FakeClock, overrides: dict[str, object], read_only: bool | None, withdraw: bool
) -> None:
    """T3.13: виняток несе лише дві ознаки — ні ключа, ні UID, ні IP, ні іншого вмісту відповіді."""
    async with _open(fake_clock, _key_handler(_ok(_key_body(**overrides)))) as (adapter, _limiter, _private):
        with pytest.raises(MalformedKeyInfo) as caught:
            await adapter.fetch_api_key_info()
    error = caught.value
    assert (error.read_only, error.withdraw) == (read_only, withdraw)
    assert set(vars(error)) == {"read_only", "withdraw"}
    text = "".join(traceback.format_exception(error)) + repr(error) + repr(error.__cause__)
    for value in (API_KEY, "24617703", "24617000", "13770661", "203.0.113.7"):
        assert value not in text


@pytest.mark.asyncio
async def test_missing_optional_fields_are_none(fake_clock: FakeClock) -> None:
    body = _key_body()
    for name in ("isMaster", "deadlineDay", "expiredAt", "uta"):
        del body[name]
    async with _open(fake_clock, _key_handler(_ok(body))) as (adapter, _limiter, _private):
        info = await adapter.fetch_api_key_info()
    assert (info.is_master, info.deadline_day, info.expired_at, info.uta) == (None, None, None, None)


# --- Класифікація ---


def test_trade_only_key_is_ok() -> None:
    outcome = classify_key_info(_info())
    assert outcome.result is KeyCheckResult.OK
    assert outcome.warnings == ()


def test_withdraw_permission_blocks_even_if_read_only() -> None:
    for read_only in (False, True):
        outcome = classify_key_info(_info(read_only=read_only, permissions={"Wallet": ("AccountTransfer", "Withdraw")}))
        assert outcome.result is KeyCheckResult.WITHDRAW_ENABLED


def test_withdraw_in_an_unexpected_category_still_blocks() -> None:
    outcome = classify_key_info(_info(permissions={"SomethingNew": ("Withdraw",)}))
    assert outcome.result is KeyCheckResult.WITHDRAW_ENABLED


@pytest.mark.parametrize(
    "permissions",
    [
        {"Wallet": ("AccountTransfer", "NewWalletRight")},
        {"FiatP2P": ("FiatP2POrder",)},
        {"BitCard": ("BitCard",)},
        {"BrandNew": ("Anything",)},
    ],
    ids=repr,
)
def test_unknown_permission_is_unverifiable_not_ok(permissions: Mapping[str, tuple[str, ...]]) -> None:
    outcome = classify_key_info(_info(permissions={**TRADE, **permissions}))
    assert outcome.result is KeyCheckResult.UNVERIFIABLE
    assert "unknown_permission" in outcome.reason
    # Дозвіл уже в причині — попередження його не дублює.
    assert outcome.warnings == ()


def test_empty_unknown_category_is_harmless() -> None:
    outcome = classify_key_info(_info(permissions={**TRADE, "BrandNew": ()}))
    assert outcome.result is KeyCheckResult.OK


def test_read_only_key_cannot_trade() -> None:
    assert classify_key_info(_info(read_only=True)).result is KeyCheckResult.READ_ONLY


@pytest.mark.parametrize(
    ("overrides", "warning"),
    [
        ({"is_master": True}, "master_account_key"),
        ({"ip_bound": False}, "no_ip_whitelist"),
        ({"deadline_day": 7}, "expires_soon"),
        ({"deadline_day": 0}, "expires_soon"),
    ],
    ids=["master", "ip", "7d", "0d"],
)
def test_warnings_do_not_block(overrides: dict[str, object], warning: str) -> None:
    outcome = classify_key_info(_info(**overrides))
    assert outcome.result is KeyCheckResult.OK
    assert warning in outcome.warnings


def test_far_expiry_and_permanent_keys_have_no_expiry_warning() -> None:
    for days in (8, -2, None):
        assert "expires_soon" not in classify_key_info(_info(deadline_day=days)).warnings


def test_details_are_a_json_whitelist_without_the_key() -> None:
    outcome = classify_key_info(_info(is_master=True))
    assert set(outcome.details) == {
        "read_only",
        "permissions",
        "ip_bound",
        "is_master",
        "deadline_day",
        "expired_at",
        "uta",
        "note",
        "warnings",
        "reason",
    }
    assert outcome.details["permissions"] == {
        "ContractTrade": ["Order", "Position"],
        "Derivatives": ["DerivativesTrade"],
        "Wallet": ["AccountTransfer"],
    }


# --- Дозволи торгівлі linear: бракує хоча б одного — блок (T3.9, T3.12) ---


@pytest.mark.parametrize(
    ("permissions", "missing"),
    [
        ({"ContractTrade": ("Order", "Position")}, "Derivatives.DerivativesTrade"),
        ({"ContractTrade": ("Position",), "Derivatives": ("DerivativesTrade",)}, "ContractTrade.Order"),
        (
            {"ContractTrade": ("Position",), "Derivatives": ()},
            "ContractTrade.Order,Derivatives.DerivativesTrade",
        ),
        (
            {"Spot": ("SpotTrade",), "Options": ("OptionsTrade",)},
            "ContractTrade.Order,ContractTrade.Position,Derivatives.DerivativesTrade",
        ),
        # Без «Позицій» вхід може пройти, а SL (`trading-stop`) і плече — ні (рев'ю T3.9; на біржі не перевірялось).
        ({"ContractTrade": ("Order",), "Derivatives": ("DerivativesTrade",)}, "ContractTrade.Position"),
        ({}, "ContractTrade.Order,ContractTrade.Position,Derivatives.DerivativesTrade"),
        # Дозвіл в іншій категорії не рахується.
        ({**TRADE, "ContractTrade": ("Order",), "Spot": ("Position",)}, "ContractTrade.Position"),
    ],
    ids=[
        "no-derivatives",
        "no-contract-order",
        "position-only",
        "other-trade-only",
        "no-position",
        "none",
        "wrong-category",
    ],
)
def test_key_without_all_linear_permissions_is_blocked(permissions: dict[str, tuple[str, ...]], missing: str) -> None:
    """Потрібні всі три дозволи: ключ без «Позицій» міг би відкрити позицію без біржового SL (T3.12, рішення 0032)."""
    outcome = classify_key_info(_info(permissions=permissions))
    assert outcome.result is KeyCheckResult.TRADE_PERMISSION_MISSING
    # Причина називає саме відсутні дозволи, порядок сталий.
    assert outcome.reason == f"missing_trade_permission:{missing}"
    assert outcome.details["reason"] == outcome.reason
    assert "no_trade_permission" not in outcome.warnings


def test_missing_permissions_are_named_in_a_stable_order() -> None:
    forward = {"Wallet": ("AccountTransfer",), "Spot": ("SpotTrade",)}
    backward = {"Spot": ("SpotTrade",), "Wallet": ("AccountTransfer",)}
    assert (
        classify_key_info(_info(permissions=forward)).reason
        == classify_key_info(_info(permissions=backward)).reason
        == "missing_trade_permission:ContractTrade.Order,ContractTrade.Position,Derivatives.DerivativesTrade"
    )


def test_withdraw_outranks_missing_trade_permissions() -> None:
    permissions = {"ContractTrade": ("Order",), "Wallet": ("Withdraw",)}
    outcome = classify_key_info(_info(permissions=permissions))
    assert outcome.result is KeyCheckResult.WITHDRAW_ENABLED
    # Людина все одно створюватиме новий ключ: одразу видно, що й торгових дозволів бракує.
    assert outcome.warnings == ("no_trade_permission",)


def test_missing_trade_permission_outranks_an_unknown_one_and_names_it() -> None:
    """Інакше ключ без «Позицій» з незнайомим дозволом був би `UNVERIFIABLE`: його можна підтвердити й запустити."""
    permissions = {
        "ContractTrade": ("Order",),
        "Derivatives": ("DerivativesTrade",),
        "FiatP2P": ("FiatP2POrder",),
        "BitCard": ("BitCard",),
    }
    outcome = classify_key_info(_info(permissions=permissions))
    assert outcome.result is KeyCheckResult.TRADE_PERMISSION_MISSING
    assert outcome.reason == "missing_trade_permission:ContractTrade.Position"
    assert outcome.warnings == ("unknown_permission:BitCard.BitCard,FiatP2P.FiatP2POrder",)
    assert outcome.details["warnings"] == list(outcome.warnings)


UNKNOWN_EXTRA: dict[str, tuple[str, ...]] = {"FiatP2P": ("FiatP2POrder",)}
UNKNOWN_WARNING = "unknown_permission:FiatP2P.FiatP2POrder"


@pytest.mark.parametrize(
    ("permissions", "warnings"),
    [
        (TRADE, ()),
        ({**TRADE, **UNKNOWN_EXTRA}, (UNKNOWN_WARNING,)),
        ({"ContractTrade": ("Order",)}, ("no_trade_permission",)),
        ({"ContractTrade": ("Order",), **UNKNOWN_EXTRA}, ("no_trade_permission", UNKNOWN_WARNING)),
    ],
    ids=["read-only", "read-only-unknown", "read-only-no-trade", "read-only-no-trade-unknown"],
)
def test_read_only_key_is_read_only_and_warns_about_the_rest(
    permissions: dict[str, tuple[str, ...]], warnings: tuple[str, ...]
) -> None:
    """T3.13: «лише читання» важливіше за незнайомий дозвіл — `UNVERIFIABLE` людина могла б підтвердити. Брак торгових
    дозволів і незнайомий дозвіл при цьому видно в попередженнях."""
    outcome = classify_key_info(_info(read_only=True, permissions=permissions))
    assert outcome.result is KeyCheckResult.READ_ONLY
    assert outcome.reason == "read_only"
    assert outcome.warnings == warnings
    assert outcome.details["warnings"] == list(warnings)
    assert outcome.details["reason"] == "read_only"
    assert outcome.details["read_only"] is True


def _trade_subsets() -> list[dict[str, tuple[str, ...]]]:
    """Усі 8 підмножин трьох торгових дозволів як `permissions`."""
    subsets: list[dict[str, tuple[str, ...]]] = []
    for size in range(len(TRADE_PERMISSIONS) + 1):
        for subset in combinations(sorted(TRADE_PERMISSIONS), size):
            granted: dict[str, tuple[str, ...]] = {}
            for category, item in subset:
                granted[category] = (*granted.get(category, ()), item)
            subsets.append(granted)
    return subsets


@pytest.mark.parametrize("extra", [{}, UNKNOWN_EXTRA], ids=["known", "unknown"])
@pytest.mark.parametrize("trade", _trade_subsets(), ids=repr)
def test_read_only_key_can_never_be_admitted_or_confirmed(
    trade: dict[str, tuple[str, ...]], extra: dict[str, tuple[str, ...]]
) -> None:
    """T3.13: за будь-якого набору дозволів — `READ_ONLY`, ніколи `OK` чи `UNVERIFIABLE` (його підтверджує людина)."""
    outcome = classify_key_info(_info(read_only=True, permissions={**trade, **extra}))
    assert outcome.result is KeyCheckResult.READ_ONLY
    # Право виводу важливіше: такий ключ — загроза навіть «лише на читання».
    with_withdraw = {**trade, **extra, "Wallet": ("AccountTransfer", "Withdraw")}
    outcome = classify_key_info(_info(read_only=True, permissions=with_withdraw))
    assert outcome.result is KeyCheckResult.WITHDRAW_ENABLED


@pytest.mark.parametrize("extra", [{}, UNKNOWN_EXTRA], ids=["known", "unknown"])
@pytest.mark.parametrize("trade", _trade_subsets(), ids=repr)
def test_order_for_a_key_with_write_access_is_unchanged(
    trade: dict[str, tuple[str, ...]], extra: dict[str, tuple[str, ...]]
) -> None:
    """Ключ на запис — порядок T3.12: вивід → брак торгових дозволів → незнайомий дозвіл → `OK`."""
    complete = sum(len(items) for items in trade.values()) == len(TRADE_PERMISSIONS)
    if not complete:
        expected = KeyCheckResult.TRADE_PERMISSION_MISSING
    elif extra:
        expected = KeyCheckResult.UNVERIFIABLE
    else:
        expected = KeyCheckResult.OK
    assert classify_key_info(_info(read_only=False, permissions={**trade, **extra})).result is expected
    with_withdraw = {**trade, **extra, "Wallet": ("Withdraw",)}
    outcome = classify_key_info(_info(read_only=False, permissions=with_withdraw))
    assert outcome.result is KeyCheckResult.WITHDRAW_ENABLED


def test_no_incomplete_set_of_trade_permissions_can_be_admitted() -> None:
    """Жодна неповна множина трьох дозволів не дає `OK` чи `UNVERIFIABLE` (його підтверджує людина) — навіть разом із
    незнайомим дозволом."""
    checked = 0
    for size in range(len(TRADE_PERMISSIONS)):
        for subset in combinations(sorted(TRADE_PERMISSIONS), size):
            for extra in ({}, {"BrandNew": ("Anything",)}):
                granted: dict[str, tuple[str, ...]] = dict(extra)
                for category, item in subset:
                    granted[category] = (*granted.get(category, ()), item)
                outcome = classify_key_info(_info(permissions=granted))
                assert outcome.result is KeyCheckResult.TRADE_PERMISSION_MISSING, granted
                checked += 1
    assert checked == 14


def test_key_with_all_linear_permissions_has_no_trade_warning() -> None:
    outcome = classify_key_info(_info(permissions=TRADE))
    assert outcome.result is KeyCheckResult.OK
    assert outcome.warnings == ()


# --- Збої перевірки ---


class _Source:
    def __init__(self, result: ApiKeyInfo | BaseException) -> None:
        self._result = result
        self.calls = 0

    async def fetch_api_key_info(self) -> ApiKeyInfo:
        self.calls += 1
        if isinstance(self._result, BaseException):
            raise self._result
        return self._result


@pytest.mark.asyncio
async def test_no_credentials_is_key_missing_without_network() -> None:
    outcome = await check_key(None)
    assert outcome.result is KeyCheckResult.KEY_MISSING


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("error", "result"),
    [
        (ExchangeAuthError("10003: invalid api key"), KeyCheckResult.KEY_INVALID),
        (MalformedResponse("bybit: readOnly"), KeyCheckResult.UNVERIFIABLE),
        (AdapterConfigError("10017: route not found"), KeyCheckResult.UNVERIFIABLE),
        (RequestRejected("10001", "params"), KeyCheckResult.UNVERIFIABLE),
        (ExchangeTimeout("timeout"), KeyCheckResult.CHECK_FAILED),
        (ExchangeUnavailable("502"), KeyCheckResult.CHECK_FAILED),
        (RateLimited(), KeyCheckResult.CHECK_FAILED),
        (RuntimeError("bug"), KeyCheckResult.CHECK_FAILED),
    ],
    ids=lambda value: type(value).__name__ if isinstance(value, BaseException) else str(value),
)
async def test_check_failures_never_become_ok(error: BaseException, result: KeyCheckResult) -> None:
    source = _Source(error)
    outcome = await check_key(source)
    assert outcome.result is result
    assert outcome.details["reason"] == outcome.reason
    assert source.calls == 1


@pytest.mark.asyncio
async def test_check_passes_classification_through() -> None:
    outcome = await check_key(_Source(_info(permissions={"Wallet": ("Withdraw",)})))
    assert outcome.result is KeyCheckResult.WITHDRAW_ENABLED


@pytest.mark.asyncio
async def test_auth_error_from_the_wire_is_key_invalid_and_key_not_logged(fake_clock: FakeClock) -> None:
    async def run() -> KeyCheckResult:
        handler = _key_handler(_err(10003, f"API key is invalid. {API_KEY}"))
        async with _open(fake_clock, handler) as (adapter, _limiter, _private):
            return (await check_key(adapter)).result

    with capture_logs() as logs:
        assert await run() is KeyCheckResult.KEY_INVALID
    assert API_KEY not in repr(logs)


def test_fingerprint_is_stable_short_and_not_the_key() -> None:
    fp = key_fingerprint(SecretStr(API_KEY))
    assert fp == key_fingerprint(SecretStr(API_KEY))
    assert fp != key_fingerprint(SecretStr(API_KEY + "x"))
    assert fp.startswith("sha256:")
    assert len(fp) == len("sha256:") + 16
    assert API_KEY not in fp
    assert API_SECRET not in fp

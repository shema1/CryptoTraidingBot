"""Перевірка дозволів ключа API біржі при старті (ТЗ §14, рішення 0002 і 0032, T3.6, T3.12, T3.13).

Ключ має право лише торгувати: **право виводу** (`Wallet: Withdraw` у `GET /v5/user/query-api`) → боти режиму не
стартують. Ключ лише на читання — теж, за будь-яких дозволів: `READ_ONLY` (ручно не підтверджується). Бракує хоча б
одного з `TRADE_PERMISSIONS` — `TRADE_PERMISSION_MISSING` (вхід міг би пройти, а SL — ні). Правило fail-closed: `OK`
дає лише відповідь, у якій ключ не лише на читання, є всі торгові дозволи, а кожен непорожній дозвіл — з відомого
безпечного переліку `SAFE_PERMISSIONS`. Невідомий дозвіл, незрозуміла відповідь чи маршрут, якого немає, —
`UNVERIFIABLE` (боти режиму стоять до ручного підтвердження людиною, `app/exchange/accounts.py`). Якщо в незрозумілій
відповіді все ж видно право виводу чи «лише читання», — `WITHDRAW_ENABLED` / `READ_ONLY`. Збій мережі чи сервера —
`CHECK_FAILED` (не «ок» і не «вивід»: перевірку можна повторити).

Модуль чистий: не читає `Settings`, не пише в БД. Ключа не зберігає й не логує; у `details` — лише білий список полів
відповіді (без `apiKey`, `userID`, IP-адрес). `key_fingerprint` — короткий sha256 публічної частини ключа (не
секрету), щоб ручне підтвердження стосувалось саме того ключа, з яким його дали.
"""

from __future__ import annotations

import hashlib
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from enum import StrEnum
from types import MappingProxyType
from typing import Any, Final, Protocol

from pydantic import SecretStr

from app.core.logging import get_logger
from app.exchange.errors import (
    AdapterConfigError,
    ExchangeAuthError,
    ExchangeError,
    MalformedKeyInfo,
    MalformedResponse,
    RequestRejected,
)

_log = get_logger("app.exchange.key_check")


class KeyCheckResult(StrEnum):
    """Результат перевірки. Збігається з CHECK `key_check_result` у `exchange_accounts` (тест)."""

    OK = "OK"  # права виводу немає, ключ може торгувати
    WITHDRAW_ENABLED = "WITHDRAW_ENABLED"  # є право виводу — боти режиму не стартують
    KEY_MISSING = "KEY_MISSING"  # у `.env` немає ключа або секрету режиму, або набір не відповідає режиму
    UNVERIFIABLE = "UNVERIFIABLE"  # відповідь не дозволяє вирішити — лише ручне підтвердження
    KEY_INVALID = "KEY_INVALID"  # біржа не прийняла ключ (недійсний, прострочений, підпис, IP)
    READ_ONLY = "READ_ONLY"  # ключ лише на читання — торгувати не може, ручно не знімається
    TRADE_PERMISSION_MISSING = "TRADE_PERMISSION_MISSING"  # бракує дозволу з `TRADE_PERMISSIONS` — ручно не знімається
    CHECK_FAILED = "CHECK_FAILED"  # мережа / 5xx / ліміт — результат невідомий, перевірку повторити


# Дозволи, що не виводять кошти з біржі (документація v5 `apikey-info`, 2026-11-19). `AccountTransfer` і
# `SubMemberTransfer*` переказують між власними акаунтами/субакаунтами Bybit — не вивід. Решта категорій
# (FiatP2P, FiatBitPay, FiatConvertBroker, BitCard, ByXPost, Affiliate, BlockTrade, нові) з непорожнім переліком —
# `UNVERIFIABLE`: оцінює людина.
SAFE_PERMISSIONS: Final[Mapping[str, frozenset[str]]] = MappingProxyType(
    {
        "ContractTrade": frozenset({"Order", "Position"}),
        "Spot": frozenset({"SpotTrade"}),
        "Wallet": frozenset({"AccountTransfer", "SubMemberTransfer", "SubMemberTransferList"}),
        "Options": frozenset({"OptionsTrade"}),
        "Derivatives": frozenset({"DerivativesTrade"}),
        "Exchange": frozenset({"ExchangeHistory"}),
        "Earn": frozenset({"Earn"}),
    }
)
WITHDRAW_PERMISSION: Final = "Withdraw"
# Причина `UNVERIFIABLE`, а за відомих із зіпсованої відповіді `WITHDRAW_ENABLED` / `READ_ONLY` — попередження.
MALFORMED_RESPONSE: Final = "malformed_response"
# Дозволи, без яких бот не торгує й не захищає позицію USDT-perpetual на UTA — потрібні **усі**. Перевірено на Testnet
# (2026-11-20, T3.9, `experiments/key_permission_pairs.py`, рішення 0032): у кабінеті Bybit окремої галочки
# `DerivativesTrade` немає — ключ, створений лише з «Контракт: Ордери, Позиції», біржа повертає з
# `Derivatives: DerivativesTrade`, і він ставить і скасовує LIMIT linear. Ключа лише з однією парою в кабінеті не
# створити; як він поводиться — не перевірялось. `ContractTrade: Position` — окрема галочка: без неї вхід може пройти,
# а SL (`trading-stop`) і плече — ні (рев'ю T3.9; не перевірялось на біржі). Бракує хоча б одного —
# `TRADE_PERMISSION_MISSING`, боти режиму не стартують (T3.12, рішення 0032, доповнення 2026-12-24).
TRADE_PERMISSIONS: Final[frozenset[tuple[str, str]]] = frozenset(
    {("ContractTrade", "Order"), ("ContractTrade", "Position"), ("Derivatives", "DerivativesTrade")}
)
# Скільки днів до завершення дії ключа — уже попередження (ключ без IP whitelist живе 90 днів).
EXPIRY_WARNING_DAYS: Final = 7
_FINGERPRINT_HEX: Final = 16
NOTE_MAX_LEN: Final = 64


@dataclass(frozen=True, slots=True)
class ApiKeyInfo:
    """Розібрана відповідь `GET /v5/user/query-api` — без ключа, UID та IP-адрес."""

    read_only: bool
    # Категорія → дозволи, як їх повернула біржа (порядок збережено).
    permissions: Mapping[str, tuple[str, ...]]
    # Ключ прив'язаний хоча б до однієї конкретної IP (не `*`).
    ip_bound: bool
    is_master: bool | None
    # Скільки днів лишилось (біржа віддає лише для ключів без IP; від'ємне — безстроковий).
    deadline_day: int | None
    expired_at: str | None
    uta: int | None
    # Назва ключа, яку власник задав у кабінеті (`note`): не секрет, щоб упізнати ключ. У `details` — до `NOTE_MAX_LEN`.
    note: str | None = None


class ApiKeyInfoSource(Protocol):
    """Те, що вміє запитати дозволи свого ключа (`BybitAdapter`)."""

    async def fetch_api_key_info(self) -> ApiKeyInfo: ...


@dataclass(frozen=True, slots=True)
class KeyCheckOutcome:
    result: KeyCheckResult
    # Машинний код причини (`withdraw_permission`, `missing_trade_permission:ContractTrade.Position`,
    # `unknown_permission:Wallet.X`, `auth_failed` …), без секретів.
    reason: str
    warnings: tuple[str, ...] = ()
    # Що зберегти в `exchange_accounts.key_check_details` (JSON, білий список).
    details: dict[str, Any] = field(default_factory=dict)


def classify_key_info(info: ApiKeyInfo) -> KeyCheckOutcome:
    """Рішення за відповіддю біржі. Порядок: вивід → лише читання → брак торгових дозволів → невідомий дозвіл → `OK`.

    `UNVERIFIABLE` людина може підтвердити, тому невідомий дозвіл — останній. Ключ без «Позицій» пішов би торгувати без
    біржового SL (T3.12). Підтверджений ключ лише на читання — теж, щойно його перемкнуть у кабінеті на запис: перевірка
    йде лише на старті (T3.13). Невідомий дозвіл за цих двох результатів не губиться — він у попередженнях; брак
    торгових дозволів у ключа лише на читання — теж (`no_trade_permission`).
    """
    granted = [(category, item) for category, items in info.permissions.items() for item in items]
    unknown = [pair for pair in granted if pair[1] not in SAFE_PERMISSIONS.get(pair[0], frozenset())]
    unknown_reason = _permission_reason("unknown_permission", unknown)
    missing = TRADE_PERMISSIONS.difference(granted)
    if any(item == WITHDRAW_PERMISSION for _category, item in granted):
        result, reason = KeyCheckResult.WITHDRAW_ENABLED, "withdraw_permission"
    elif info.read_only:
        result, reason = KeyCheckResult.READ_ONLY, "read_only"
    elif missing:
        result = KeyCheckResult.TRADE_PERMISSION_MISSING
        reason = _permission_reason("missing_trade_permission", missing)
    elif unknown:
        result, reason = KeyCheckResult.UNVERIFIABLE, unknown_reason
    else:
        result, reason = KeyCheckResult.OK, "ok"
    warnings: list[str] = []
    if info.is_master is True:
        warnings.append("master_account_key")
    if not info.ip_bound:
        warnings.append("no_ip_whitelist")
    if info.deadline_day is not None and 0 <= info.deadline_day <= EXPIRY_WARNING_DAYS:
        warnings.append("expires_soon")
    if missing and result is not KeyCheckResult.TRADE_PERMISSION_MISSING:
        warnings.append("no_trade_permission")
    if unknown and result in (KeyCheckResult.READ_ONLY, KeyCheckResult.TRADE_PERMISSION_MISSING):
        warnings.append(unknown_reason)
    details: dict[str, Any] = {
        "read_only": info.read_only,
        "permissions": {category: list(items) for category, items in info.permissions.items()},
        "ip_bound": info.ip_bound,
        "is_master": info.is_master,
        "deadline_day": info.deadline_day,
        "expired_at": info.expired_at,
        "uta": info.uta,
        "note": None if info.note is None else info.note[:NOTE_MAX_LEN],
        "warnings": list(warnings),
        "reason": reason,
    }
    return KeyCheckOutcome(result=result, reason=reason, warnings=tuple(warnings), details=details)


def _permission_reason(code: str, permissions: Iterable[tuple[str, str]]) -> str:
    """`<код>:Категорія.Дозвіл,…` у сталому порядку: від тексту причини залежить `confirmation_target`."""
    return f"{code}:" + ",".join(sorted(f"{category}.{item}" for category, item in permissions))


def failed(result: KeyCheckResult, reason: str) -> KeyCheckOutcome:
    """Результат без відповіді біржі (ключа немає, збій, конфіг)."""
    return KeyCheckOutcome(result=result, reason=reason, details={"reason": reason, "warnings": []})


def _classify_malformed(info: MalformedKeyInfo) -> KeyCheckOutcome:
    """Зіпсована відповідь: видиме право виводу чи «лише читання» не губиться — `UNVERIFIABLE` людина могла б
    підтвердити (T3.13). Порядок той самий: вивід → лише читання. Що відповідь зіпсована, видно в попередженні.
    Інакше — `UNVERIFIABLE` без переліку дозволів (підтвердження одноразове)."""
    if info.withdraw:
        result, reason = KeyCheckResult.WITHDRAW_ENABLED, "withdraw_permission"
    elif info.read_only is True:
        result, reason = KeyCheckResult.READ_ONLY, "read_only"
    else:
        return failed(KeyCheckResult.UNVERIFIABLE, MALFORMED_RESPONSE)
    warnings = (MALFORMED_RESPONSE,)
    details: dict[str, Any] = {"read_only": info.read_only, "warnings": list(warnings), "reason": reason}
    return KeyCheckOutcome(result=result, reason=reason, warnings=warnings, details=details)


async def check_key(source: ApiKeyInfoSource | None) -> KeyCheckOutcome:
    """Запитати дозволи і класифікувати. `None` — ключа немає (без мережі).

    Повтори транспорту й ліміту робить сам адаптер (`read_attempts`, лімітер); тут — один виклик. Будь-який виняток
    дає не-`OK` результат: перевірка ніколи не «проходить» через збій.
    """
    if source is None:
        return failed(KeyCheckResult.KEY_MISSING, "key_not_configured")
    try:
        info = await source.fetch_api_key_info()
    except ExchangeAuthError:
        return failed(KeyCheckResult.KEY_INVALID, "auth_failed")
    except MalformedKeyInfo as exc:
        return _classify_malformed(exc)
    except MalformedResponse:
        return failed(KeyCheckResult.UNVERIFIABLE, MALFORMED_RESPONSE)
    except AdapterConfigError:
        return failed(KeyCheckResult.UNVERIFIABLE, "endpoint_unavailable")
    except RequestRejected as exc:
        return failed(KeyCheckResult.UNVERIFIABLE, f"rejected:{exc.code}")
    except ExchangeError as exc:
        return failed(KeyCheckResult.CHECK_FAILED, f"exchange_error:{type(exc).__name__}")
    except Exception as exc:  # noqa: BLE001 — fail-closed: збій перевірки = не OK; текст винятку не логуємо
        _log.error("key_check_unexpected_error", error_type=type(exc).__name__)
        return failed(KeyCheckResult.CHECK_FAILED, f"unexpected:{type(exc).__name__}")
    return classify_key_info(info)


def key_fingerprint(api_key: SecretStr) -> str:
    """Відбиток публічної частини ключа (`sha256:` + 16 hex). Секрет у відбиток не входить."""
    digest = hashlib.sha256(b"ctb-api-key:" + api_key.get_secret_value().encode("utf-8")).hexdigest()
    return f"sha256:{digest[:_FINGERPRINT_HEX]}"

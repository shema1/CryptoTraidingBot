"""`GET /system/attention` без БД (T6.17): стан кожного джерела, пам'ять процесу, правила бота й затримки, порядок."""

from __future__ import annotations

import asyncio
import uuid
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any

import pytest
from fastapi.testclient import TestClient
from sqlalchemy.exc import OperationalError

from app.api import attention, attention_sources
from app.api.attention_catalog import SOURCES, SPECS, UNKNOWN_HELP_ID, spec_for
from app.api.attention_sources import (
    DB_READERS,
    MEMORY_READERS,
    SETTLE_GRACE_MS,
    Account,
    Accounts,
    BotRow,
    Found,
    Scope,
    bot_items,
    candles_late,
    equity_snapshot_stale,
)
from app.core.clock import FakeClock
from app.core.config import CRITICAL_REPEAT_MIN_S
from app.core.heartbeat import HEARTBEAT_ESCALATION_MS
from app.exchange.accounts import AccountKeyStatus, TradingBlock
from app.notify.center import QUIET_INTERVALS, ActiveAlert, Alert, AlertCenter, Severity
from app.risk.models import EquitySnapshot
from app.trading.liveness import BOT_CANDLE_MARGIN_MS, BOT_START_LIMIT_MS
from app.trading.models import BOT_STATUSES
from tests.api.fakes import (
    AUTH,
    BASE_URL,
    FakeAlerts,
    FakeKeyStatuses,
    FakeLockState,
    FakeTrading,
    make_app,
    make_settings,
)

HOST = "aa"
HOUR = 3_600_000
NOW = 1_767_225_600_000
OWN = uuid.UUID("11111111-1111-4111-8111-111111111111")
FOREIGN = uuid.UUID("22222222-2222-4222-8222-222222222222")
BOT = uuid.UUID("33333333-3333-4333-8333-333333333333")
URL = "https://hc-ping.com/00000000-0000-4000-8000-000000000000"
READERS = {**MEMORY_READERS, **DB_READERS}


@dataclass
class HeartbeatStub:
    last_delivered_at_ms: int | None = None


@dataclass
class World:
    """Штатний стан: джерела БД відповідають порожнім списком, пам'ять — справжні функції над фейками процесу."""

    monkeypatch: pytest.MonkeyPatch
    trading: FakeTrading | None = field(default_factory=lambda: FakeTrading(assembled=frozenset({OWN})))
    alerts: Any = field(default_factory=FakeAlerts)
    heartbeat: HeartbeatStub | None = None
    heartbeat_url: str | None = None
    lock: FakeLockState = field(default_factory=FakeLockState)
    keys: FakeKeyStatuses = field(default_factory=FakeKeyStatuses)
    host_id: str | None = HOST
    accounts: Accounts = field(
        default_factory=lambda: Accounts(
            known={OWN: Account(OWN, "демо", "demo"), FOREIGN: Account(FOREIGN, "чужий", "live")},
            own={OWN: Account(OWN, "демо", "demo")},
            bots={BOT: (OWN, "BTC/USDT:USDT")},
        )
    )

    def stub(self, source: str, reader: Any) -> None:
        table: Any = MEMORY_READERS if source in MEMORY_READERS else DB_READERS
        self.monkeypatch.setitem(table, source, reader)

    def get(self) -> dict[str, Any]:
        app = make_app(
            settings=make_settings(host_id=self.host_id, heartbeat_url=self.heartbeat_url),
            trading=self.trading,
            alerts=self.alerts,
            heartbeat=self.heartbeat,
            lock=self.lock,
            key_statuses=self.keys,
        )
        with TestClient(app, base_url=BASE_URL) as client:
            response = client.get("/system/attention", headers=AUTH)
        assert response.status_code == 200, response.text
        body = response.json()
        body["raw"] = response.text
        return body  # type: ignore[no-any-return]


@pytest.fixture
def world(monkeypatch: pytest.MonkeyPatch) -> World:
    result = World(monkeypatch)

    async def empty(_scope: Scope) -> list[Found]:
        return []

    async def accounts(_scope: Scope) -> Accounts:
        return result.accounts

    for source in DB_READERS:
        monkeypatch.setitem(DB_READERS, source, empty)
    monkeypatch.setattr(attention, "load_accounts", accounts)
    return result


def _failed(body: dict[str, Any]) -> dict[str, str]:
    return {row["source"]: row["reason"] for row in body["sources"] if not row["checked"]}


def _codes(body: dict[str, Any]) -> list[tuple[str, str]]:
    return [(item["source"], item["code"]) for item in body["items"]]


def _raise(error: BaseException) -> Any:
    async def reader(_scope: Scope) -> list[Found]:
        raise error

    return reader


async def _hang(_scope: Scope) -> list[Found]:
    await asyncio.Event().wait()
    raise AssertionError("не досяжно")


# ------------------------------------------------------------------ стан джерел


def test_everything_checked_and_no_items_is_all_clear(world: World) -> None:
    body = world.get()
    assert [row["source"] for row in body["sources"]] == list(SOURCES)
    assert _failed(body) == {}
    assert (body["items"], body["all_clear"], body["no_accounts"]) == ([], True, False)


def test_every_source_has_a_reader() -> None:
    assert set(READERS) == set(SOURCES)
    assert not set(MEMORY_READERS) & set(DB_READERS)


@pytest.mark.parametrize("source", SOURCES)
@pytest.mark.parametrize(
    ("error", "reason"),
    [
        (RuntimeError("secret-host.example/ping/abc"), "unexpected"),
        (OperationalError("SELECT secret", {}, OSError("secret-host.example")), "db_error"),
        (ConnectionRefusedError("secret-host.example"), "db_error"),
        (TimeoutError("secret-host.example"), "timeout"),
    ],
    ids=["unexpected", "db_error", "os_error", "timeout"],
)
def test_a_failing_source_is_reported_and_does_not_hide_the_others(
    world: World, source: str, error: Exception, reason: str
) -> None:
    neighbour = "jobs" if source != "jobs" else "positions"

    async def one(_scope: Scope) -> list[Found]:
        return [Found("STALE_HEARTBEAT", "job", "j")]

    world.stub(neighbour, one)
    world.stub(source, _raise(error))
    body = world.get()
    assert _failed(body) == {source: reason}
    assert body["all_clear"] is False
    assert _codes(body) == [(neighbour, "STALE_HEARTBEAT")]
    assert "secret" not in body["raw"]


@pytest.mark.parametrize("source", list(DB_READERS))
def test_a_hanging_source_times_out_alone(world: World, source: str, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(attention, "SOURCE_DB_TIMEOUT_MS", 30)
    world.stub(source, _hang)
    body = world.get()
    assert _failed(body) == {source: "timeout"}
    assert body["all_clear"] is False


def test_a_hanging_database_keeps_memory_sources_and_the_total_budget(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(attention, "SOURCE_DB_TIMEOUT_MS", 40)
    monkeypatch.setattr(attention, "ATTENTION_DB_TIMEOUT_MS", 100)
    monkeypatch.setattr(attention, "load_accounts", _hang)
    started: list[str] = []

    def hang(source: str) -> Any:
        async def reader(scope: Scope) -> list[Found]:
            started.append(source)
            return await _hang(scope)

        return reader

    for source in DB_READERS:
        world.stub(source, hang(source))
    assert world.trading is not None
    world.trading.degraded = {OWN}
    world.trading.clock = {OWN: ("CLOCK_DRIFT",)}
    world.trading.problems = (f"reconcile_stalled:{OWN}",)
    world.alerts = FakeAlerts([ActiveAlert("a1", "data_gap|x", "текст", False, 1, 1)])
    body = world.get()
    assert "jobs" not in started  # спільний ліміт вичерпано: решту джерел навіть не починали
    assert _failed(body) == dict.fromkeys(DB_READERS, "timeout")
    assert set(_codes(body)) == {
        ("protection", "PROTECTION_DEGRADED"),
        ("clock", "CLOCK_DRIFT"),
        ("liveness", "reconcile_stalled"),
        ("alerts", "data_gap"),
    }


def test_without_a_database_only_memory_sources_are_checked(monkeypatch: pytest.MonkeyPatch) -> None:
    body = World(monkeypatch).get()  # справжні джерела БД, `ctx.sessions is None`
    failed = _failed(body)
    assert set(failed) == set(DB_READERS) - {"keys"}  # `keys` читає окремий порт процесу
    assert set(failed.values()) == {"unavailable"}
    assert body["all_clear"] is False


def test_absent_process_center_and_center_ports_are_failed_not_empty(world: World) -> None:
    world.trading = None
    world.alerts = None
    assert _failed(world.get()) == dict.fromkeys(("alerts", "liveness", "clock", "protection"), "unavailable")


def test_process_that_is_still_assembling_is_not_checked(world: World) -> None:
    assert world.trading is not None
    world.trading.ready = False
    world.trading.assembled = frozenset()
    world.trading.problems = ("runtime_not_assembled",)
    body = world.get()
    assert _failed(body) == {"clock": "not_ready", "protection": "not_ready"}
    assert _codes(body) == [("liveness", "runtime_not_assembled")]


def test_cancelled_request_is_not_swallowed(world: World) -> None:
    async def run() -> None:
        world.stub("positions", _hang)
        app = make_app(settings=make_settings(host_id=HOST), trading=world.trading, alerts=world.alerts)
        task = asyncio.create_task(attention.collect(app.state.ctx))
        await asyncio.sleep(0.01)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    asyncio.run(run())


def test_requires_a_token(world: World) -> None:
    with TestClient(make_app(), base_url=BASE_URL) as client:
        assert client.get("/system/attention").status_code == 401


# ------------------------------------------------------------------ акаунти


def test_no_accounts_in_the_database_is_neither_a_problem_nor_all_clear(world: World) -> None:
    assert world.trading is not None
    world.trading.assembled = frozenset()
    world.trading.problems = ("no_accounts",)
    world.accounts = Accounts(known={}, own={}, bots={})
    body = world.get()
    assert (body["no_accounts"], body["all_clear"], body["items"]) == (True, False, [])
    assert _failed(body) == {}


def test_account_created_after_the_start_needs_a_restart(world: World) -> None:
    assert world.trading is not None
    world.trading.assembled = frozenset()
    world.trading.problems = ("no_accounts",)
    body = world.get()
    assert body["no_accounts"] is False
    assert [(i["code"], i["severity"]) for i in body["items"]] == [("no_accounts", "WARNING")]


@pytest.mark.parametrize(
    ("foreign_mode", "own", "url", "severity"),
    [
        ("demo", False, None, "INFO"),
        ("testnet", False, None, "INFO"),
        ("live", False, None, "CRITICAL"),
        ("demo", False, URL, "CRITICAL"),
        # Свій акаунт, доданий після старту: процес ним не керує.
        ("demo", True, None, "CRITICAL"),
    ],
)
def test_no_own_accounts_is_quiet_only_on_a_development_machine(
    world: World, foreign_mode: str, own: bool, url: str | None, severity: str
) -> None:
    """Рішення 0062: чужі тестові акаунти на машині без `HEARTBEAT_URL` — штатний стан."""
    assert world.trading is not None
    world.trading.problems = ("no_own_accounts",)
    mine = {OWN: Account(OWN, "демо", "demo")} if own else {}
    world.accounts = Accounts(known={FOREIGN: Account(FOREIGN, "чужий", foreign_mode), **mine}, own=mine, bots={})
    world.heartbeat_url = url
    world.heartbeat = None if url is None else HeartbeatStub(NOW)
    items = [(i["code"], i["severity"]) for i in world.get()["items"] if i["code"] == "no_own_accounts"]
    assert items == [("no_own_accounts", severity)]


def test_no_own_accounts_stays_critical_when_accounts_were_not_read(world: World) -> None:
    async def accounts(_scope: Scope) -> Accounts:
        raise OperationalError("SELECT 1", {}, Exception("down"))

    assert world.trading is not None
    world.trading.problems = ("no_own_accounts",)
    world.monkeypatch.setattr(attention, "load_accounts", accounts)
    assert [(i["code"], i["severity"]) for i in world.get()["items"]] == [("no_own_accounts", "CRITICAL")]


def test_without_host_id_account_sources_are_failed(monkeypatch: pytest.MonkeyPatch) -> None:
    async def accounts(_scope: Scope) -> Accounts:
        return Accounts(known={OWN: Account(OWN, "демо", "demo")}, own={}, bots={})

    monkeypatch.setattr(attention, "load_accounts", accounts)
    monkeypatch.setattr(Scope, "session", _no_session)
    body = World(monkeypatch, host_id=None).get()
    failed = _failed(body)
    own_sources = {"positions", "orders", "risk", "bots", "entry_blocks", "entry_gaps", "keys", "data_delay"}
    assert {source: failed.get(source) for source in own_sources} == dict.fromkeys(own_sources, "host_id_missing")


class _NoSession:
    async def __aenter__(self) -> None:
        return None

    async def __aexit__(self, *_exc: object) -> None:
        return None


def _no_session(_scope: Scope) -> _NoSession:
    return _NoSession()


def _key(account: uuid.UUID, mode: str, host: str, block: TradingBlock | None, result: str = "OK") -> AccountKeyStatus:
    return AccountKeyStatus(
        account_id=account,
        name="n",
        mode=mode,
        allowed_host_id=host,
        key_check_result=result,
        key_check_at_ms=1_000,
        reason="secret-reason",
        warnings=(),
        unverifiable_confirmed=False,
        block=block,
    )


@pytest.fixture
def real_keys(world: World, monkeypatch: pytest.MonkeyPatch) -> World:
    monkeypatch.setitem(DB_READERS, "keys", attention_sources.read_keys)
    return world


@pytest.mark.parametrize(("mode", "expected"), [("live", ["HOST_ID_MISMATCH"]), ("demo", []), ("testnet", [])])
def test_foreign_account_is_an_item_only_outside_test_modes(real_keys: World, mode: str, expected: list[str]) -> None:
    real_keys.keys = FakeKeyStatuses([_key(FOREIGN, mode, "zz", TradingBlock.HOST_ID_MISMATCH)])
    body = real_keys.get()
    assert [i["code"] for i in body["items"]] == expected
    assert all(i["severity"] == "WARNING" for i in body["items"])
    assert _failed(body) == {}


def test_key_block_shows_the_check_result_and_live_needs_a_heartbeat(real_keys: World) -> None:
    real_keys.keys = FakeKeyStatuses(
        [
            _key(OWN, "demo", HOST, TradingBlock.KEY_CHECK, "WITHDRAW_ENABLED"),
            _key(FOREIGN, "live", HOST, TradingBlock.KEY_NOT_CHECKED),
        ]
    )
    body = real_keys.get()
    assert [(i["code"], i["severity"], i["help_id"]) for i in body["items"]] == [
        ("WITHDRAW_ENABLED", "CRITICAL", "keys.result.WITHDRAW_ENABLED"),
        ("KEY_NOT_CHECKED", "WARNING", "status.key_block.KEY_NOT_CHECKED"),
        ("LIVE_WITHOUT_HEARTBEAT", "WARNING", "status.attention.LIVE_WITHOUT_HEARTBEAT"),
    ]
    assert "secret-reason" not in body["raw"]
    real_keys.heartbeat = HeartbeatStub()
    assert "LIVE_WITHOUT_HEARTBEAT" not in [i["code"] for i in real_keys.get()["items"]]
    # Адресу задано, а задача не стартувала: порада «задайте `HEARTBEAT_URL`» була б хибною, є свій пункт.
    real_keys.heartbeat, real_keys.heartbeat_url = None, URL
    codes = [i["code"] for i in real_keys.get()["items"]]
    assert "LIVE_WITHOUT_HEARTBEAT" not in codes
    assert "HEARTBEAT_NOT_STARTED" in codes


# ------------------------------------------------------------------ пам'ять процесу


def test_degraded_protection_stays_after_the_alert_is_acknowledged_and_forgotten(
    world: World, fake_clock: FakeClock
) -> None:
    """Е6: сповіщення — пам'ять, а не стан. Підтверджений CRITICAL мовчить і зникає, погіршений захист — ні."""
    center = AlertCenter(_Sender(), repeat_s=300)
    alert_id = center.publish(Alert(Severity.CRITICAL, f"protection_degraded|{OWN}|BTC/USDT:USDT", "захист"))
    assert alert_id is not None
    assert world.trading is not None
    world.trading.degraded = {OWN}
    world.alerts = center
    first = world.get()
    assert _codes(first) == [("protection", "PROTECTION_DEGRADED"), ("alerts", "protection_degraded")]
    assert [i["object"]["account_name"] for i in first["items"]] == ["демо", "демо"]
    assert [a["kind"] for a in first["items"][1]["actions"]] == ["ack_alert", "open_screen"]

    assert center.acknowledge(alert_id)
    acknowledged = world.get()["items"][1]
    assert acknowledged["acknowledged"] is True
    assert [a["kind"] for a in acknowledged["actions"]] == ["open_screen"]

    fake_clock.advance(QUIET_INTERVALS * 300_000 - 1)
    assert len(world.get()["items"]) == 2
    fake_clock.advance(1)
    assert _codes(world.get()) == [("protection", "PROTECTION_DEGRADED")]


class _Sender:
    async def send_message(self, text: str, *, buttons: object = ()) -> int:
        raise AssertionError("доставка тут не йде")


def test_event_outside_the_catalogue_has_a_shared_explanation(world: World) -> None:
    world.alerts = FakeAlerts([ActiveAlert("a1", f"leverage_mismatch|bot_id={BOT}", "плече 5", False, 1, 4)])
    item = world.get()["items"][0]
    assert (item["code"], item["help_id"], item["severity"]) == ("leverage_mismatch", UNKNOWN_HELP_ID, "CRITICAL")
    assert (item["text"], item["count"], item["object"]["symbol"]) == ("плече 5", 4, "BTC/USDT:USDT")
    assert item["object"]["mode"] == "demo"
    assert item["actions"][0] == {"kind": "ack_alert", "screen": None, "target": "a1"}


def test_unknown_code_is_critical_and_visible(world: World) -> None:
    world.stub("bots", _found(Found("BRAND_NEW", "bot", "b")))
    item = world.get()["items"][0]
    assert (item["code"], item["severity"], item["help_id"]) == ("BRAND_NEW", "CRITICAL", UNKNOWN_HELP_ID)


def _found(*items: Found) -> Any:
    async def reader(_scope: Scope) -> list[Found]:
        return list(items)

    return reader


def test_clock_reasons_common_to_the_process_are_one_item(world: World) -> None:
    trading = FakeTrading(assembled=frozenset({OWN, FOREIGN}))
    trading.clock = {OWN: ("CLOCK_DRIFT", "CLOCK_JUMP_UNRECONCILED"), FOREIGN: ("CLOCK_DRIFT",)}
    world.trading = trading
    items = world.get()["items"]
    assert [(i["code"], i["object"]["kind"]) for i in items] == [
        ("CLOCK_JUMP_UNRECONCILED", "account"),
        ("CLOCK_DRIFT", "system"),
    ]
    jump = next(i for i in items if i["object"]["kind"] == "account")
    assert jump["actions"] == [{"kind": "reconcile", "screen": None, "target": str(OWN)}]


def test_unknown_clock_is_failed_and_no_accounts_is_checked(world: World) -> None:
    assert world.trading is not None
    world.trading.clock_unknown = True
    assert _failed(world.get()) == {"clock": "unavailable"}
    world.trading.assembled = frozenset()
    assert _failed(world.get()) == {}


def test_reconcile_action_only_for_an_assembled_account(world: World) -> None:
    assert world.trading is not None
    world.trading.problems = (f"reconcile_stalled:{OWN}", f"reconcile_stalled:{FOREIGN}")
    actions = {i["object"]["account_id"]: i["actions"] for i in world.get()["items"]}
    assert actions[str(OWN)] == [{"kind": "reconcile", "screen": None, "target": str(OWN)}]
    assert actions[str(FOREIGN)] == []


def test_liveness_items_name_their_object(world: World) -> None:
    assert world.trading is not None
    world.trading.problems = ("task_down:guard_clock", f"task_down:stream:{OWN}", f"bot_stalled:{BOT}")
    items = {i["object"]["id"]: i for i in world.get()["items"]}
    assert items["backend:guard_clock"]["object"]["name"] == "guard_clock"
    stream = items[f"stream:{OWN}"]["object"]
    assert (stream["name"], stream["account_name"]) == ("stream", "демо")
    bot = items[str(BOT)]["object"]
    assert (bot["kind"], bot["symbol"], bot["account_name"]) == ("bot", "BTC/USDT:USDT", "демо")


def test_broken_liveness_probe_is_an_item_without_the_exception_text(world: World) -> None:
    assert world.trading is not None
    world.trading.liveness_error = RuntimeError("secret-host.example")
    body = world.get()
    assert _codes(body) == [("liveness", "liveness_check_failed")]
    assert "secret-host" not in body["raw"]
    # Клас винятку — не назва об'єкта: на екрані він нічого не каже.
    assert body["items"][0]["object"]["name"] is None


def test_lost_instance_lock_is_critical_even_with_a_hung_database(world: World) -> None:
    world.lock.held = False
    item = world.get()["items"][0]
    assert (item["source"], item["code"], item["severity"]) == ("liveness", "lock_not_held", "CRITICAL")


def test_heartbeat_silence_distinguishes_a_dead_loop_from_an_unreachable_service(
    world: World, fake_clock: FakeClock
) -> None:
    assert world.trading is not None
    now = fake_clock.now_ms()
    world.heartbeat = HeartbeatStub(now - HEARTBEAT_ESCALATION_MS + 1)
    assert world.get()["items"] == []
    world.heartbeat = HeartbeatStub(now - HEARTBEAT_ESCALATION_MS)
    unreachable = world.get()["items"][0]
    assert (unreachable["code"], unreachable["severity"]) == ("heartbeat_unreachable", "CRITICAL")
    world.trading.problems = ("task_down:guard_clock",)
    assert ("liveness", "heartbeat_not_sent") in _codes(world.get())
    assert ("liveness", "heartbeat_unreachable") not in _codes(world.get())
    # Акаунтів при старті не було: тиша heartbeat свідома.
    world.trading.problems = ("no_accounts",)
    assert _codes(world.get()) == [("liveness", "no_accounts")]


def test_heartbeat_that_did_not_start_is_an_item(world: World) -> None:
    """`heartbeat_start_failed` пишеться раз на старті, а нагляду немає до перезапуску. URL у відповідь не входить."""
    world.heartbeat_url = URL
    body = world.get()
    assert [(i["code"], i["severity"]) for i in body["items"]] == [("HEARTBEAT_NOT_STARTED", "CRITICAL")]
    assert URL not in body["raw"]
    world.heartbeat_url = None
    assert world.get()["items"] == []


def test_a_state_item_appears_before_an_acknowledged_alert_is_forgotten() -> None:
    assert SETTLE_GRACE_MS < QUIET_INTERVALS * CRITICAL_REPEAT_MIN_S * 1000


# ------------------------------------------------------------------ бот


def _bot(status: str, *reasons: str, updated: int = NOW) -> BotRow:
    return BotRow(BOT, OWN, "demo", "BTC/USDT:USDT", "1h", status, reasons, "m", updated)


def _bot_codes(bot: BotRow, *, emergency: bool = False, last: int | None = NOW) -> list[str]:
    found = bot_items(bot, now_ms=NOW, emergency_active=emergency, last_reconcile_at_ms=last, max_reconcile_age_s=60)
    return [item.code for item in found]


@pytest.mark.parametrize(
    ("bot", "kwargs", "expected"),
    [
        (_bot("STOPPED"), {}, []),
        (_bot("STOPPED", "UNKNOWN_POSITION", "FOREIGN_HOST_ORDERS"), {}, ["UNKNOWN_POSITION", "FOREIGN_HOST_ORDERS"]),
        (_bot("STOPPED", "DRIFT", "MANUAL"), {}, []),
        (_bot("RUNNING"), {}, []),
        (_bot("PAUSED", "DRIFT", "MANUAL"), {}, ["DRIFT", "MANUAL"]),
        (_bot("STARTING", updated=NOW - BOT_START_LIMIT_MS), {}, []),
        (_bot("STARTING", updated=NOW - BOT_START_LIMIT_MS - 1), {}, ["STARTING"]),
        (_bot("RECONCILING"), {"last": NOW - 60_000}, []),
        (_bot("RECONCILING"), {"last": NOW - 60_001}, ["RECONCILING"]),
        (_bot("RECONCILING"), {"last": None}, ["RECONCILING"]),
        (_bot("ERROR"), {}, ["ERROR"]),
        (_bot("EMERGENCY_STOP"), {"emergency": True}, []),
        (_bot("EMERGENCY_STOP"), {"emergency": False}, ["EMERGENCY_STOP"]),
        (_bot("SOMETHING_NEW"), {}, ["SOMETHING_NEW"]),
    ],
    ids=lambda value: value.status if isinstance(value, BotRow) else None,
)
def test_bot_statuses(bot: BotRow, kwargs: dict[str, Any], expected: list[str]) -> None:
    assert _bot_codes(bot, **kwargs) == expected


def test_every_bot_status_is_covered_by_the_table_above() -> None:
    marks = test_bot_statuses.pytestmark  # type: ignore[attr-defined]
    covered = {case[0].status for mark in marks for case in mark.args[1]}
    assert set(BOT_STATUSES) < covered


@pytest.mark.parametrize(
    ("reason", "severity", "first"),
    [
        ("UNKNOWN_POSITION", "CRITICAL", ("open_screen", "positions")),
        ("FOREIGN_HOST_ORDERS", "CRITICAL", ("open_screen", "orders")),
        ("MANUAL", "INFO", ("open_screen", "bots")),
        ("COOLDOWN", "INFO", ("open_screen", "bots")),
        ("MODEL_SWAP", "INFO", ("open_screen", "bots")),
        ("DRIFT", "WARNING", ("release_pause", None)),
        ("DAILY_LOSS", "WARNING", ("open_screen", "bots")),
    ],
)
def test_pause_severity_and_first_action(reason: str, severity: str, first: tuple[str, str | None]) -> None:
    spec = spec_for("bots", reason)
    assert spec.severity == severity
    assert (spec.actions[0].kind, spec.actions[0].screen) == first


@pytest.mark.parametrize(
    ("source", "code", "severity", "actions"),
    [
        # Вихід із `HALTED` — на «Ризики», а не на «Emergency Stop».
        ("risk", "HALTED", "CRITICAL", [("open_screen", "risk")]),
        ("risk", "EMERGENCY_STOP", "CRITICAL", [("open_screen", "stop")]),
        # Зіпсовані ліміти виправляє екран «Ризики» (рішення 0079).
        ("risk", "RISK_CONFIG_INVALID", "WARNING", [("open_screen", "risk")]),
        # Звірка живого процесу `SUBMITTING` не чіпає.
        ("orders", "SUBMITTING", "CRITICAL", [("open_screen", "orders")]),
        # Акаунт уже вийшов із зупинки, бот угод не відкриває.
        ("bots", "EMERGENCY_STOP", "WARNING", [("open_screen", "stop"), ("open_screen", "bots")]),
    ],
)
def test_severity_and_actions(source: Any, code: str, severity: str, actions: list[tuple[str, str]]) -> None:
    spec = spec_for(source, code)
    assert spec.severity == severity
    assert [(action.kind, action.screen) for action in spec.actions] == actions


# ------------------------------------------------------------------ затримка свічок


def _late(last_open: int, now: int, interval_s: int = 600) -> bool:
    return candles_late(now_ms=now, last_open_ms=last_open, timeframe_ms=HOUR, backfill_interval_s=interval_s)


@pytest.mark.parametrize("minute", [0, 4, 30])
def test_a_series_several_hours_behind_is_late_at_any_minute(minute: int) -> None:
    now = NOW + minute * 60_000
    assert _late(NOW - 4 * HOUR, now)
    assert not _late(NOW - HOUR, now)  # остання закрита свічка є


def test_the_delay_counts_from_the_close_of_the_first_missing_candle() -> None:
    last_open = NOW - 2 * HOUR  # бракує свічки, що закрилася в NOW
    limit = 600_000 + BOT_CANDLE_MARGIN_MS
    assert not _late(last_open, NOW + limit)
    assert _late(last_open, NOW + limit + 1)
    assert not _late(last_open, NOW + limit + 1, interval_s=1200)


# ------------------------------------------------------------------ знімок капіталу


@pytest.mark.parametrize(
    ("age_s", "peak", "day_start", "stale"),
    [(180, 1, 1, False), (181, 1, 1, True), (0, 0, 1, True), (0, 1, 0, True)],
    ids=["at-limit", "older", "no-peak", "no-day-start"],
)
def test_equity_snapshot_rule(age_s: int, peak: int, day_start: int, stale: bool) -> None:
    noon = NOW + 12 * HOUR
    snapshot = EquitySnapshot(ts_ms=noon - age_s * 1000, peak_equity=Decimal(peak), day_start_equity=Decimal(day_start))
    assert equity_snapshot_stale(snapshot, noon, 180) is stale


# ------------------------------------------------------------------ порядок


def test_order_is_severity_then_unacknowledged_then_source_then_age(world: World) -> None:
    world.stub(
        "bots",
        _found(
            Found("MANUAL", "bot", "b1"),
            Found("DRIFT", "bot", "b2"),
            Found("ERROR", "bot", "b4", since_ms=20),
            Found("ERROR", "bot", "b3", since_ms=10),
            Found("ERROR", "bot", "b5"),
        ),
    )
    world.stub("positions", _found(Found("ENTRY_FILLED_UNPROTECTED", "position", "p")))
    world.alerts = FakeAlerts(
        [
            ActiveAlert("a1", "private_stream_down|x", "т", True, 1, 1),
            ActiveAlert("a2", "private_stream_down|y", "т", False, 1, 1),
        ]
    )
    ids = [i["object"]["id"] for i in world.get()["items"]]
    assert ids == ["p", "b3", "b4", "b5", "a2", "a1", "b2", "b1"]


def test_catalogue_uses_only_known_sources() -> None:
    assert {source for source, _code in SPECS} == set(SOURCES)

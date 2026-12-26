"""Передстартова перевірка комп'ютера: `uv run python -m app.jobs.preflight [--mode dev|run|live] [--fetch]`.

Відповідає на питання перед роботою на комп'ютері (зокрема на другому, куди переносять код і БД):

- `dev` (за замовчуванням) — чи можна продовжувати розробку: інструменти, репозиторій, `.env`, залежності, БД, міграції,
  права ролі застосунку;
- `run` — чи готовий комп'ютер до довгого прогону або дослідження: додатково свіжість свічок, акаунт цього `HOST_ID`,
  копії БД, порт API, сон системи, Telegram, місце на диску;
- `live` — чи готовий до Live: додатково токен підтвердження, Live-ключі без права виводу, Live-акаунт цього `HOST_ID`,
  актуальна копія, обов'язкові Telegram і heartbeat.

Режими вкладені: `live` включає `run`, `run` включає `dev`.

Перевірка нічого не торгує, не запускає процеси і не змінює БД чи файли (крім записів у лог). Значення змінних `.env`
і паролів не друкуються: у звіті лише назви змінних, місця помилок (`loc` pydantic), типи винятків і кількості.

Коди виходу: `0` — немає `fail` (`warn` — на розсуд власника); `1` — є `fail`, продовжувати не можна.
Перевірка не замінює коди виходу процесів (`python -m app`, розділ 7 `docs/runbooks/getting-started.md`) і не робить
перевірку ролі `ctb_readonly` з `scripts/check_db.sh`. Чого вона не бачить, сказано в останньому рядку звіту.
"""

from __future__ import annotations

import argparse
import asyncio
import importlib
import re
import shutil
import socket
import stat
import subprocess
import sys
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Final, Literal, NamedTuple

import asyncpg
from pydantic import ValidationError
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.freshness import DataDelayResponse, load_data_delay
from app.core.clock import now_ms
from app.core.config import APP_DB_ROLE, ENV_FILE, REPO_ROOT, Settings
from app.core.db import create_engine, session_factory
from app.core.db_role import role_problems
from app.jobs.backup import BackupError, StatusResult, run_status

Mode = Literal["dev", "run", "live"]
Status = Literal["ok", "warn", "fail", "info", "skip"]
MODES: Final[tuple[Mode, ...]] = ("dev", "run", "live")

BACKEND_DIR: Final = REPO_ROOT / "apps" / "backend"
WEB_DIR: Final = REPO_ROOT / "apps" / "web"
ENV_EXAMPLE: Final = REPO_ROOT / ".env.example"
GIT_BRANCH: Final = "v1"
NODE_MIN: Final[tuple[int, int]] = (20, 19)
GIB: Final = 1024**3
MIN_FREE_BYTES: Final = 10 * GIB
# Свічка 1h закривається щогодини, докачування — раз на 600 с (`BACKFILL_INTERVAL_S`): відставання більше двох годин —
# ознака того, що воркер або колектор не працюють.
STALE_CANDLE_MS: Final = 2 * 3_600_000
SUBPROCESS_TIMEOUT_S: Final = 60
DB_TIMEOUT_S: Final = 20

_ICON: Final[dict[str, str]] = {"ok": "✓", "warn": "!", "fail": "✗", "info": "·", "skip": "–"}
_ENV_NAME_RE: Final = re.compile(r"^\s*([A-Z][A-Z0-9_]*)\s*=", re.MULTILINE)
_REVISION_RE: Final = re.compile(r"^([0-9A-Za-z_]+)(?: \(head\))?$")
_NOT_CHECKED: Final = (
    "Не перевіряє: актуальність моделей у models/ (старт перевірить і відмовить), стан Emergency Stop, "
    "годинник відносно біржі (процес перевіряє дрейф при старті), "
    "відкриті позиції на біржі (див. «Перед Live» у runbook)."
)


@dataclass(frozen=True)
class Check:
    name: str
    status: Status
    detail: str = ""


class _Run(NamedTuple):
    code: int
    out: str
    err: str


# ------------------------------------------------------------------------------------- чисті функції (тестуються)


def parse_node_version(text_out: str) -> tuple[int, int] | None:
    """`v26.15.1` → `(26, 15)`; нерозпізнане — `None`."""
    match = re.match(r"\s*v?(\d+)\.(\d+)", text_out)
    return None if match is None else (int(match.group(1)), int(match.group(2)))


def parse_revisions(output: str) -> set[str]:
    """Ідентифікатори ревізій з виводу `alembic heads|current`: рядки `<rev>` або `<rev> (head)`.
    Службові рядки логування alembic (з пробілами всередині) пропускаються."""
    found: set[str] = set()
    for line in output.splitlines():
        match = _REVISION_RE.match(line.strip())
        if match is not None:
            found.add(match.group(1))
    return found


def parse_pmset_sleep(output: str) -> int | None:
    """Хвилини до сну з `pmset -g` (рядок `sleep <N> …`); `0` — сон вимкнено; `None` — рядка немає."""
    match = re.search(r"^\s*sleep\s+(\d+)", output, re.MULTILINE)
    return None if match is None else int(match.group(1))


def env_names(text_in: str) -> set[str]:
    """Назви змінних із вмісту `.env`-подібного файлу. Значення не повертаються."""
    return set(_ENV_NAME_RE.findall(text_in))


def parse_git_counts(output: str) -> tuple[int, int] | None:
    """Вивід `git rev-list --left-right --count origin/v1...HEAD` → `(behind, ahead)`."""
    parts = output.split()
    if len(parts) != 2 or not all(part.isdigit() for part in parts):
        return None
    return int(parts[0]), int(parts[1])


def settings_errors(exc: ValidationError) -> list[Check]:
    """Помилки `Settings` без значень: лише місце (`loc`) і тип помилки pydantic."""
    return [
        Check(f"конфіг: {'.'.join(str(part) for part in error['loc']) or '?'}", "fail", str(error["type"]))
        for error in exc.errors()
    ]


def exit_code(checks: Iterable[Check]) -> int:
    return 1 if any(check.status == "fail" for check in checks) else 0


def format_report(mode: Mode, checks: Sequence[Check]) -> str:
    lines = [f"Перевірка готовності · режим {mode}"]
    lines += [
        f"  {_ICON[check.status]} {check.name}" + (f" — {check.detail}" if check.detail else "") for check in checks
    ]
    fails = sum(check.status == "fail" for check in checks)
    warns = sum(check.status == "warn" for check in checks)
    if fails:
        lines.append(f"Не готово: помилок {fails}, попереджень {warns}. Спершу виправте ✗ — інакше не продовжуйте.")
    elif warns:
        lines.append(f"Можна продовжувати: помилок немає, попереджень {warns} — перегляньте «!».")
    else:
        lines.append("Можна продовжувати: помилок і попереджень немає.")
    lines.append(_NOT_CHECKED)
    return "\n".join(lines)


# ------------------------------------------------------------------------------------------------ запуск команд


def _run(cmd: Sequence[str], cwd: Path | None = None) -> _Run | None:
    """Команда з фіксованим списком аргументів. `None` — не вдалося запустити (немає програми, таймаут)."""
    try:
        done = subprocess.run(  # noqa: S603 — аргументи фіксовані в коді, не з вводу користувача
            list(cmd),
            cwd=cwd,
            capture_output=True,
            text=True,
            timeout=SUBPROCESS_TIMEOUT_S,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired):
        return None
    return _Run(done.returncode, done.stdout, done.stderr)


def _first_line(*texts: str) -> str:
    for text_part in texts:
        for line in text_part.splitlines():
            if line.strip():
                return line.strip()[:200]
    return ""


# ------------------------------------------------------------------------------------------------ перевірки


def _tool_checks() -> list[Check]:
    checks: list[Check] = []
    node = _run(["node", "--version"])
    version = None if node is None or node.code != 0 else parse_node_version(node.out)
    if version is None:
        checks.append(Check("node", "fail", f"не знайдено; потрібен Node.js ≥ {NODE_MIN[0]}.{NODE_MIN[1]}"))
    elif version < NODE_MIN:
        checks.append(Check("node", "fail", f"{version[0]}.{version[1]}; потрібен ≥ {NODE_MIN[0]}.{NODE_MIN[1]}"))
    else:
        checks.append(Check("node", "ok", f"{version[0]}.{version[1]}"))
    for tool in ("npm", "git"):
        checks.append(Check(tool, "ok" if shutil.which(tool) else "fail", "" if shutil.which(tool) else "не знайдено"))
    compose = _run(["docker", "compose", "version"])
    if compose is None or compose.code != 0:
        checks.append(Check("docker compose", "fail", "не знайдено (Docker Desktop, OrbStack або docker-compose-v2)"))
    else:
        checks.append(Check("docker compose", "ok"))
    return checks


def _repo_checks(*, fetch: bool) -> list[Check]:
    branch = _run(["git", "rev-parse", "--abbrev-ref", "HEAD"], cwd=REPO_ROOT)
    if branch is None or branch.code != 0:
        return [Check("git", "fail", "це не репозиторій або git недоступний")]
    checks: list[Check] = []
    name = branch.out.strip()
    checks.append(
        Check("git: гілка", "ok", name)
        if name == GIT_BRANCH
        else Check("git: гілка", "warn", f"{name}, очікується {GIT_BRANCH}")
    )
    status = _run(["git", "status", "--porcelain"], cwd=REPO_ROOT)
    changed = 0 if status is None or status.code != 0 else len([line for line in status.out.splitlines() if line])
    checks.append(
        Check("git: робоче дерево", "warn", f"незакомічених змін: {changed} (git status)")
        if changed
        else Check("git: робоче дерево", "ok", "чисте")
    )
    if fetch:
        fetched = _run(["git", "fetch", "--quiet", "origin", GIT_BRANCH], cwd=REPO_ROOT)
        if fetched is None or fetched.code != 0:
            checks.append(Check("git: fetch", "warn", "не вдалося (немає мережі чи ключа GitHub)"))
    counts = _run(["git", "rev-list", "--left-right", "--count", f"origin/{GIT_BRANCH}...HEAD"], cwd=REPO_ROOT)
    parsed = None if counts is None or counts.code != 0 else parse_git_counts(counts.out)
    if parsed is None:
        checks.append(Check("git: синхронізація", "warn", f"немає origin/{GIT_BRANCH} — git fetch origin {GIT_BRANCH}"))
    else:
        behind, ahead = parsed
        if behind and ahead:
            checks.append(
                Check(
                    "git: синхронізація", "warn", f"гілки розійшлися: origin/{GIT_BRANCH} +{behind}, локальна +{ahead}"
                )
            )
        elif behind:
            checks.append(Check("git: синхронізація", "warn", f"origin/{GIT_BRANCH} попереду на {behind} — git pull"))
        elif ahead:
            checks.append(
                Check(
                    "git: синхронізація",
                    "warn",
                    f"локальна {GIT_BRANCH} попереду на {ahead}: на іншому комп'ютері цих змін не буде, "
                    "поки не запушено (push — за рішенням власника)",
                )
            )
        else:
            checks.append(Check("git: синхронізація", "ok", f"як origin/{GIT_BRANCH} (за останнім fetch)"))
    return checks


def _env_file_checks() -> list[Check]:
    if not ENV_FILE.is_file():
        return [Check(".env", "fail", "немає: cp .env.example .env && chmod 600 .env")]
    checks = [Check(".env", "ok", "на місці")]
    mode = stat.S_IMODE(ENV_FILE.stat().st_mode)
    if mode & 0o077:
        checks.append(Check(".env: права", "warn", f"доступний іншим (права {mode:o}); chmod 600 .env"))
    try:
        actual = env_names(ENV_FILE.read_text(encoding="utf-8"))
        example = env_names(ENV_EXAMPLE.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError) as exc:
        return [*checks, Check(".env: читання", "fail", type(exc).__name__)]
    unknown = sorted(actual - example)
    if unknown:
        checks.append(Check(".env: невідомі змінні", "warn", f"{', '.join(unknown)} (опечатка?)"))
    missing = len(example - actual)
    checks.append(Check(".env: змінні за замовчуванням", "info", f"не задано {missing} із .env.example (нормально)"))
    return checks


def _load_settings() -> tuple[Settings | None, list[Check]]:
    try:
        return Settings(), []
    except ValidationError as exc:
        return None, settings_errors(exc)
    except ValueError as exc:
        return None, [Check("конфіг", "fail", type(exc).__name__)]


def _settings_checks(settings: Settings, mode: Mode) -> list[Check]:
    strict = mode == "live"
    checks: list[Check] = []
    required = {
        "API_TOKEN": settings.api_token,
        "HOST_ID": settings.host_id,
        "POSTGRES_PASSWORD": settings.postgres_password,
        "POSTGRES_READONLY_PASSWORD": settings.postgres_readonly_password,
        "POSTGRES_APP_PASSWORD": settings.postgres_app_password,
    }
    missing = [name for name, value in required.items() if value is None]
    checks.append(
        Check("обов'язкові змінні", "fail", f"не задано: {', '.join(missing)}")
        if missing
        else Check("обов'язкові змінні", "ok", f"задано {len(required)}, HOST_ID = {settings.host_id}")
    )
    if mode != "dev":
        telegram = settings.telegram_bot_token is not None and settings.telegram_chat_id is not None
        checks.append(
            Check("Telegram", "ok", "налаштовано")
            if telegram
            else Check(
                "Telegram",
                "fail" if strict else "warn",
                "не задано: критичні сповіщення й /stop_all не працюватимуть",
            )
        )
        checks.append(
            Check("heartbeat (HEARTBEAT_URL)", "ok", "задано")
            if settings.heartbeat_url is not None
            else Check(
                "heartbeat (HEARTBEAT_URL)",
                "fail" if strict else "warn",
                "не задано: зупинка комп'ютера або процесу лишиться непоміченою",
            )
        )
    if strict:
        checks += _live_secret_checks(settings)
    return checks


def _live_secret_checks(settings: Settings) -> list[Check]:
    checks: list[Check] = []
    if settings.confirm_token is None:
        checks.append(Check("CONFIRM_TOKEN", "fail", "не задано: без нього Live-дії відхиляються (503)"))
    elif settings.api_token is not None and (
        settings.confirm_token.get_secret_value() == settings.api_token.get_secret_value()
    ):
        checks.append(Check("CONFIRM_TOKEN", "fail", "збігається з API_TOKEN — має бути окремим секретом"))
    else:
        checks.append(Check("CONFIRM_TOKEN", "ok", "задано й відрізняється від API_TOKEN"))
    live_keys = settings.bybit_live_api_key is not None and settings.bybit_live_api_secret is not None
    checks.append(
        Check("Live-ключі", "ok", "BYBIT_LIVE_API_KEY і SECRET задано")
        if live_keys
        else Check("Live-ключі", "fail", "не задано BYBIT_LIVE_API_KEY або BYBIT_LIVE_API_SECRET")
    )
    return checks


def _python_checks() -> list[Check]:
    try:
        importlib.import_module("lightgbm")
    except OSError:
        hint = "macOS: brew install libomp; Ubuntu/WSL2: sudo apt-get install -y libgomp1"
        return [Check("lightgbm", "fail", f"не імпортується (бракує системної бібліотеки): {hint}")]
    except ImportError:
        return [Check("lightgbm", "fail", "не встановлено: cd apps/backend && uv sync")]
    return [Check("lightgbm", "ok", "імпортується")]


def _web_checks() -> list[Check]:
    if not (WEB_DIR / "node_modules").is_dir():
        return [Check("apps/web: залежності", "warn", "немає node_modules: cd apps/web && npm ci")]
    result = _run(["npm", "ls", "--depth=0"], cwd=WEB_DIR)
    if result is None or result.code != 0:
        return [Check("apps/web: залежності", "warn", "npm ls не пройшов: cd apps/web && npm ci")]
    return [Check("apps/web: залежності", "ok", "на місці")]


def _docker_checks() -> tuple[list[Check], bool]:
    health = _run(["docker", "compose", "ps", "--format", "{{.Health}}", "timescaledb"], cwd=REPO_ROOT)
    if health is None or health.code != 0:
        detail = (
            "Docker не відповідає (Docker Desktop/OrbStack запущено?)" if health is None else _first_line(health.err)
        )
        return [Check("TimescaleDB", "fail", detail)], False
    state = health.out.strip()
    if state != "healthy":
        label = state or "контейнера немає"
        return [Check("TimescaleDB", "fail", f"стан: {label}; docker compose up -d --wait timescaledb")], False
    checks = [Check("TimescaleDB", "ok", "healthy")]
    port = _run(["docker", "compose", "port", "timescaledb", "5432"], cwd=REPO_ROOT)
    if port is not None and port.code == 0 and port.out.strip().startswith("127.0.0.1:"):
        checks.append(Check("TimescaleDB: порт", "ok", "лише 127.0.0.1"))
    else:
        checks.append(Check("TimescaleDB: порт", "fail", "не прив'язано до 127.0.0.1 (інваріант 13)"))
    return checks, True


def _migration_checks() -> list[Check]:
    heads = _run([sys.executable, "-m", "alembic", "heads"], cwd=BACKEND_DIR)
    current = _run([sys.executable, "-m", "alembic", "current"], cwd=BACKEND_DIR)
    if heads is None or heads.code != 0 or current is None or current.code != 0:
        failed = heads if heads is None or heads.code != 0 else current
        detail = "alembic не запустився" if failed is None else _first_line(failed.err, failed.out)
        return [Check("міграції", "fail", detail)]
    head_ids = parse_revisions(heads.out)
    current_ids = parse_revisions(current.out)
    if not head_ids:
        return [Check("міграції", "fail", "alembic не бачить жодної ревізії")]
    if head_ids <= current_ids:
        return [Check("міграції", "ok", f"на головній версії ({', '.join(sorted(head_ids))})")]
    have = ", ".join(sorted(current_ids)) or "БД порожня"
    return [
        Check("міграції", "fail", f"БД не на головній версії ({have}): cd apps/backend && uv run alembic upgrade head")
    ]


async def _db_checks(settings: Settings, mode: Mode, *, migrated: bool) -> list[Check]:
    """Вхід роллю застосунку, права ролі та (для `run`/`live`) дані й акаунти. Лише читання."""
    engine = create_engine(settings.database_url())
    checks: list[Check] = []
    try:
        async with asyncio.timeout(DB_TIMEOUT_S):
            async with engine.connect() as conn:
                user = str((await conn.exec_driver_sql("SELECT session_user::text")).scalar_one())
                if user != APP_DB_ROLE:
                    checks.append(Check("БД: роль", "fail", f"вхід як {user}, очікується {APP_DB_ROLE}"))
                else:
                    checks.append(Check("БД: вхід ctb_app", "ok"))
                problems = await role_problems(conn, user)
            if problems:
                listed = ", ".join(f"{problem}:{name}" for problem, name in problems[:5])
                checks.append(Check("БД: права ctb_app", "fail", f"зайві ({len(problems)}): {listed} — runbook 8.1"))
            else:
                checks.append(Check("БД: права ctb_app", "ok", "як задумано"))
            if mode != "dev" and migrated:
                async with session_factory(engine)() as session:
                    checks.append(
                        _candle_check(
                            await load_data_delay(session, now_ms=now_ms(), trading_symbol=settings.trading_symbol)
                        )
                    )
                    checks += await _account_checks(session, settings, mode)
    except (OSError, TimeoutError, SQLAlchemyError, asyncpg.PostgresError, asyncpg.InterfaceError) as exc:
        checks.append(Check("БД: підключення", "fail", type(exc).__name__))
    finally:
        await engine.dispose()
    return checks


def _candle_check(delay: DataDelayResponse) -> Check:
    missing = [f"{item.symbol} {item.timeframe}" for item in delay.items if item.delay_ms is None]
    stale = [
        f"{item.symbol} {item.timeframe} (+{item.delay_ms // 3_600_000} год)"
        for item in delay.items
        if item.delay_ms is not None and item.delay_ms > STALE_CANDLE_MS
    ]
    if missing:
        return Check("свічки", "warn", f"немає даних: {', '.join(missing)} (runbook, розділ 5А)")
    if stale:
        return Check("свічки", "warn", f"відстають: {', '.join(stale)} — чи працюють воркер і колектор?")
    return Check("свічки", "ok", f"рядів {len(delay.items)}, актуальні")


async def _account_checks(session: AsyncSession, settings: Settings, mode: Mode) -> list[Check]:
    rows = (
        await session.execute(
            text("SELECT mode, key_check_result FROM exchange_accounts WHERE allowed_host_id = :host ORDER BY mode"),
            {"host": settings.host_id},
        )
    ).all()
    modes = ", ".join(str(row.mode) for row in rows) or "немає"
    checks = [Check("акаунти цього HOST_ID", "info" if mode == "run" else "ok", f"{len(rows)} ({modes})")]
    if mode != "live":
        return checks
    live = [row for row in rows if row.mode == "live"]
    if not live:
        return [
            *checks,
            Check("Live-акаунт", "fail", f"для HOST_ID = {settings.host_id} не створено або не призначено"),
        ]
    for row in live:
        if row.key_check_result is None:
            checks.append(Check("Live-ключі: перевірка", "warn", "ще не перевірялися — перевірка буде при старті"))
        elif row.key_check_result != "OK":
            checks.append(Check("Live-ключі: перевірка", "fail", f"результат {row.key_check_result}; див. ТЗ §14"))
        else:
            checks.append(Check("Live-ключі: перевірка", "ok", "OK"))
    return checks


def _host_checks(settings: Settings, mode: Mode) -> list[Check]:
    checks: list[Check] = []
    free = shutil.disk_usage(REPO_ROOT).free
    checks.append(
        Check("диск", "warn", f"вільно {free / GIB:.1f} ГіБ (рекомендовано ≥ 10)")
        if free < MIN_FREE_BYTES
        else Check("диск", "ok", f"вільно {free / GIB:.0f} ГіБ")
    )
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
            probe.bind(("127.0.0.1", settings.api_port))
        checks.append(Check(f"порт API {settings.api_port}", "ok", "вільний"))
    except OSError:
        checks.append(
            Check(f"порт API {settings.api_port}", "warn", "зайнятий: бот уже працює або порт займає інша програма")
        )
    if sys.platform == "darwin":
        power = _run(["pmset", "-g"])
        sleep_min = None if power is None or power.code != 0 else parse_pmset_sleep(power.out)
        if sleep_min is None:
            checks.append(Check("сон системи", "info", "не визначено"))
        elif sleep_min == 0:
            checks.append(Check("сон системи", "ok", "вимкнено"))
        else:
            checks.append(
                Check(
                    "сон системи",
                    "warn",
                    f"Mac засне через {sleep_min} хв; довгий прогін зупиниться (docs/runbooks/autostart.md)",
                )
            )
    return checks


def _backup_checks(settings: Settings, mode: Mode) -> list[Check]:
    severity: Status = "fail" if mode == "live" else "warn"
    if settings.backup_dir is None:
        return [Check("резервні копії", severity, "BACKUP_DIR не задано: без копії БД після збою не відновити")]
    try:
        status: StatusResult = run_status(settings)
    except BackupError as exc:
        return [Check("резервні копії", severity, f"{exc.reason}; задайте BACKUP_DIR (runbook, розділ 2)")]
    checks: list[Check] = []
    if status.count == 0 or status.newest_age_ms is None:
        checks.append(
            Check(
                "резервні копії",
                severity,
                "повної копії ще немає: cd apps/backend && uv run python -m app.jobs.backup dump",
            )
        )
    elif status.stale:
        checks.append(
            Check("резервні копії", severity, f"застаріла або неповна (моделей без файлів: {status.approved_missing})")
        )
    else:
        checks.append(
            Check(
                "резервні копії",
                "ok",
                f"копій {status.count}, найновіша {status.newest_age_ms / 3_600_000:.1f} год тому",
            )
        )
    return checks


def run_checks(mode: Mode, *, fetch: bool = False) -> list[Check]:
    checks: list[Check] = []
    checks += _tool_checks()
    checks += _repo_checks(fetch=fetch)
    checks += _env_file_checks()
    settings, config_checks = _load_settings()
    checks += config_checks
    if settings is None:
        return [*checks, Check("решта перевірок", "skip", "пропущено: .env не проходить перевірку конфігу")]
    checks += _settings_checks(settings, mode)
    checks += _python_checks()
    checks += _web_checks()
    docker_checks, db_up = _docker_checks()
    checks += docker_checks
    migrated = False
    if db_up:
        migration_checks = _migration_checks()
        checks += migration_checks
        migrated = all(check.status == "ok" for check in migration_checks)
    if db_up and settings.postgres_app_password is not None:
        checks += asyncio.run(_db_checks(settings, mode, migrated=migrated))
    else:
        checks.append(Check("БД: вхід ctb_app", "skip", "пропущено: БД не готова"))
    if mode != "dev":
        checks += _host_checks(settings, mode)
        checks += _backup_checks(settings, mode)
    return checks


def _parse_args(argv: Sequence[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Передстартова перевірка комп'ютера (див. docs/runbooks/getting-started.md)."
    )
    parser.add_argument("--mode", choices=MODES, default="dev", help="dev — розробка; run — довгий прогін; live — Live")
    parser.add_argument("--fetch", action="store_true", help="спершу git fetch origin v1 (потрібна мережа)")
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    args = _parse_args(argv)
    checks = run_checks(args.mode, fetch=args.fetch)
    sys.stdout.write(format_report(args.mode, checks) + "\n")
    return exit_code(checks)


if __name__ == "__main__":
    raise SystemExit(main())

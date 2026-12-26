#!/usr/bin/env python3
"""План безшовного оновлення віддаленого комп'ютера: що зміниться, чи можна без зупинки прогону (лише читання).

Запуск з Mac (з кореня репозиторію):

    python3 scripts/remote/update_plan.py [--host user@host] [--target v1] [--long-run-active auto|yes|no]

Адреса — `--host` або `git config --local ctb.remote user@host`: у репозиторій вона не пишеться.

Скрипт нічого не змінює ні локально, ні віддалено: читає git локально та `HEAD` і таблиці `process_status`, `bots`,
`jobs`, `alembic_version` на віддаленому комп'ютері (через `ssh` і `psql` у контейнері БД). Вердикт:

- `none` — цільовий коміт такий самий, як запущений;
- `safe` — змінено лише веб, документи, тести, скрипти: процеси не потрібно перезапускати;
- `restart` — змінено код процесів: потрібен перезапуск (стан зберігається в БД, старт звіряє позиції, ТЗ §11.1);
- `window` — є нові міграції: потрібна коротка зупинка, резервна копія БД перед міграцією;
- `blocked` — активний прогін, а зміна торкається логіки, даних чи схеми. Оновлювати можна лише за рішенням власника.

Правила для `blocked` і `window` — `docs/runbooks/remote-update.md`. Логіку класифікації тестує
`apps/backend/tests/test_update_plan.py`.
"""

from __future__ import annotations

import argparse
import subprocess  # лише фіксовані команди git і ssh
import sys
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

Level = Literal["none", "safe", "restart", "window", "blocked"]

REPO_LOCAL = Path(__file__).resolve().parents[2]
GIT = "git"
SSH: tuple[str, ...] = ("ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=15")
BACKEND = "apps/backend/"
MIGRATIONS = "apps/backend/migrations/versions/"
# Логіка, від якої залежить результат прогону: торгівля, ризик, захист, звірка, біржа, ML, дані, конфіг, воркер.
# Зміна тут посеред прогону робить його результати непорівнянними з тим, що було до зміни.
SEMANTIC_PREFIXES: tuple[str, ...] = (
    "apps/backend/app/trading/",
    "apps/backend/app/risk/",
    "apps/backend/app/protection/",
    "apps/backend/app/reconcile/",
    "apps/backend/app/exchange/",
    "apps/backend/app/ml/",
    "apps/backend/app/data/",
    "apps/backend/app/core/config.py",
    "apps/backend/app/jobs/worker.py",
    "apps/backend/app/jobs/drift.py",
    "apps/backend/app/jobs/enqueue.py",
)
# Міграція, що вимагає ручних кроків (runbook, розділ 8.1: роль ctb_app).
MANUAL_MIGRATIONS: tuple[str, ...] = ("0023_app_role",)
CODE_EXACT: tuple[str, ...] = (".env.example", "apps/backend/pyproject.toml", "apps/backend/uv.lock")


@dataclass(frozen=True)
class Verdict:
    level: Level
    reasons: tuple[str, ...]


def is_semantic(path: str) -> bool:
    if path.endswith(".md"):  # документація в теках логіки не змінює поведінку
        return False
    return any(path == prefix or path.startswith(prefix) for prefix in SEMANTIC_PREFIXES)


def is_code(path: str) -> bool:
    if path.endswith(".md"):
        return False
    if path in CODE_EXACT:
        return True
    return path.startswith(BACKEND) and (path.startswith(f"{BACKEND}app/") or path.startswith(MIGRATIONS))


def is_migration(path: str) -> bool:
    return path.startswith(MIGRATIONS) and path.endswith(".py")


def classify(
    changed: Sequence[str],
    *,
    new_migrations: Sequence[str],
    long_run_active: bool,
) -> Verdict:
    """Вердикт за змінами між запущеним і цільовим комітом. `changed` — шляхи, `new_migrations` — файли міграцій,
    додані в цільовому коміті (їх шлях ведемо від `changed`)."""
    if not changed:
        return Verdict("none", ("цільовий коміт такий самий, як запущений",))
    semantic = sorted(path for path in changed if is_semantic(path))
    code = [path for path in changed if is_code(path)]
    reasons: list[str] = []
    if semantic:
        sample = ", ".join(semantic[:4]) + (" …" if len(semantic) > 4 else "")
        reasons.append(f"змінено логіку прогону ({len(semantic)} файлів): {sample}")
    if new_migrations:
        reasons.append(f"нові міграції: {', '.join(new_migrations)}")
        manual = [name for name in new_migrations if any(name.startswith(m) for m in MANUAL_MIGRATIONS)]
        if manual:
            reasons.append(f"{', '.join(manual)}: потрібні ручні кроки з runbook, розділ 8.1")
    if (semantic or new_migrations) and long_run_active:
        return Verdict(
            "blocked",
            (
                *reasons,
                "є активний прогін: логіка чи схема змінюються посеред нього. Оновлювати лише за рішенням власника "
                "(новий прогін на новій версії або прийнята зміна, записана в журнал)",
            ),
        )
    if new_migrations:
        return Verdict("window", (*reasons, "потрібна коротка зупинка: копія БД, міграція, запуск і перевірка"))
    if code or semantic:
        return Verdict("restart", tuple(reasons) or ("код процесів змінився: потрібен перезапуск",))
    return Verdict("safe", ("змін процесів немає (лише веб, документи, тести чи скрипти)",))


def new_migration_names(added: Iterable[str]) -> list[str]:
    return sorted(Path(path).stem for path in added if is_migration(path))


# ------------------------------------------------------------------------------------------- читання стану


def _run(cmd: Sequence[str], *, stdin: str | None = None) -> str:
    done = subprocess.run(  # noqa: S603 — фіксовані команди; вхід — лише текст SQL, складений тут
        list(cmd),
        input=stdin,
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )
    if done.returncode != 0:
        raise RuntimeError(f"{cmd[0]} повернув {done.returncode}: {(done.stderr or done.stdout).strip()[:300]}")
    return done.stdout


REMOTE_SQL = """
SELECT 'rev|' || coalesce(string_agg(version_num, ','), '') FROM alembic_version;
SELECT 'proc|' || role || '|' || coalesce(code_commit, '-') || '|'
  || coalesce(code_dirty::text, '-') FROM process_status;
SELECT 'bots|' || status || '|' || count(*) FROM bots GROUP BY status;
SELECT 'jobs|' || status || '|' || count(*) FROM jobs WHERE status IN ('QUEUED', 'RUNNING') GROUP BY status;
"""


@dataclass(frozen=True)
class RemoteState:
    head: str
    revision: str
    processes: dict[str, str]
    bots: dict[str, int]
    jobs: dict[str, int]

    @property
    def active_run(self) -> bool:
        """Є ознаки прогону: є бот не в `STOPPED` (працює, на паузі чи в помилці) або задача в черзі чи в роботі.
        Консервативно: якщо сумнів, вважаємо прогін активним."""
        running_bots = sum(count for status, count in self.bots.items() if status not in ("STOPPED",))
        return running_bots > 0 or sum(self.jobs.values()) > 0


def parse_remote(head: str, sql_output: str) -> RemoteState:
    revision = ""
    processes: dict[str, str] = {}
    bots: dict[str, int] = {}
    jobs: dict[str, int] = {}
    for line in sql_output.splitlines():
        parts = line.split("|")
        if parts[0] == "rev" and len(parts) == 2:
            revision = parts[1]
        elif parts[0] == "proc" and len(parts) == 4:
            processes[parts[1]] = parts[2]
        elif parts[0] == "bots" and len(parts) == 3:
            bots[parts[1]] = int(parts[2])
        elif parts[0] == "jobs" and len(parts) == 3:
            jobs[parts[1]] = int(parts[2])
    return RemoteState(head=head, revision=revision, processes=processes, bots=bots, jobs=jobs)


def read_remote(host: str, repo: str, container: str) -> RemoteState:
    head = _run([*SSH, host, f"git -C {repo} rev-parse HEAD"]).strip()
    db_cmd = f'docker exec -i {container} sh -c \'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -tA -v ON_ERROR_STOP=1\''
    sql_out = _run([*SSH, host, db_cmd], stdin=REMOTE_SQL)
    return parse_remote(head, sql_out)


def local_git(*args: str) -> str:
    return _run([GIT, "-C", str(REPO_LOCAL), *args]).strip()


def on_origin(sha: str) -> bool:
    """Чи є коміт на `origin/v1` (тобто віддалений може отримати його через `git pull`)."""
    done = subprocess.run(  # noqa: S603 — фіксована команда git
        [GIT, "-C", str(REPO_LOCAL), "merge-base", "--is-ancestor", sha, "origin/v1"],
        capture_output=True,
        check=False,
    )
    return done.returncode == 0


def build_plan(state: RemoteState, target: str, *, long_run: str) -> tuple[str, Verdict]:
    target_sha = local_git("rev-parse", target)
    commits = int(local_git("rev-list", "--count", f"{state.head}..{target_sha}"))
    changed = local_git("diff", "--name-only", state.head, target_sha).splitlines()
    added = local_git("diff", "--name-only", "--diff-filter=A", state.head, target_sha).splitlines()
    migrations = new_migration_names(added)
    active = state.active_run if long_run == "auto" else long_run == "yes"
    verdict = classify(changed, new_migrations=migrations, long_run_active=active)
    lines = [
        f"Запущено на віддаленому: {state.head[:9]}",
        f"Ціль: {target} ({target_sha[:9]}), комітів попереду: {commits}",
        "Ціль є на origin/v1: "
        + (
            "так — віддалений отримає її через git pull"
            if on_origin(target_sha)
            else "ні — спершу push (рішення власника)"
        ),
        f"Ревізія БД: {state.revision or 'немає'}",
        "Процеси (код): "
        + (", ".join(f"{role}={sha[:9]}" for role, sha in sorted(state.processes.items())) or "немає"),
        f"Боти: {state.bots or 'немає'}; задачі в черзі/роботі: {state.jobs or 'немає'}",
        f"Прогін активний: {'так' if active else 'ні'} ({'авто' if long_run == 'auto' else 'вказано вручну'})",
    ]
    return "\n".join(lines), verdict


def configured_host() -> str:
    """Адреса з локального `git config` (`ctb.remote`); порожньо, якщо не задано."""
    done = subprocess.run(  # noqa: S603 — фіксована команда git
        [GIT, "-C", str(REPO_LOCAL), "config", "--get", "ctb.remote"],
        capture_output=True,
        text=True,
        check=False,
    )
    return done.stdout.strip()


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="План оновлення віддаленого комп'ютера (лише читання).")
    parser.add_argument("--host", default="", help="ssh-адреса user@host; типово — git config ctb.remote")
    parser.add_argument("--repo", default="~/projects/CryptoTraidingBot", help="тека репозиторію на віддаленому")
    parser.add_argument("--container", default="cryptotraidingbot-timescaledb-1", help="контейнер БД на віддаленому")
    parser.add_argument("--target", default="v1", help="ціль: гілка або коміт, що є локально")
    parser.add_argument("--long-run-active", choices=("auto", "yes", "no"), default="auto")
    args = parser.parse_args(argv)
    host = args.host or configured_host()
    if not host:
        sys.stdout.write("Немає адреси: --host user@host або git config --local ctb.remote user@host\n")
        return 2
    try:
        state = read_remote(host, args.repo, args.container)
        report, verdict = build_plan(state, args.target, long_run=args.long_run_active)
    except (RuntimeError, ValueError, OSError) as exc:
        sys.stdout.write(f"Не вдалося зібрати план: {exc}\n")
        return 2
    sys.stdout.write(report + "\n")
    sys.stdout.write(f"Вердикт: {verdict.level}\n")
    for reason in verdict.reasons:
        sys.stdout.write(f"  - {reason}\n")
    return 3 if verdict.level == "blocked" else 0


if __name__ == "__main__":
    raise SystemExit(main())

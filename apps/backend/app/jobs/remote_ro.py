"""Перевірка читання віддаленої БД з цього комп'ютера через тунель: `python -m app.jobs.remote_ro`.

Передумови: тунель піднято (`scripts/remote/tunnel.sh up`), на віддаленому є роль `ctb_readonly` без прав на запис,
її пароль задано в змінній оточення `REMOTE_RO_PASSWORD` (не в `.env` цього комп'ютера й не в командному рядку).

Що перевіряє:
- вхід під `ctb_readonly` на `127.0.0.1:<RO_PORT>` (тунель), а не в локальну БД;
- запис відхиляється (спроба `CREATE TABLE` у транзакції з відкатом);
- читання: кількість свічок і найновіша свічка за рядами.

Пароль і рядок з'єднання не виводяться. Код виходу: 0 — усе як задумано, 1 — є відхилення, 2 — немає пароля.
"""

from __future__ import annotations

import argparse
import asyncio
import os
import sys
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Final

import asyncpg

REMOTE_RO_USER: Final = "ctb_readonly"
REMOTE_RO_DB: Final = "ctb"
DEFAULT_RO_PORT: Final = 15432
RO_ENV_VAR: Final = "REMOTE_RO_PASSWORD"
CONNECT_TIMEOUT_S: Final = 15


@dataclass(frozen=True)
class Probe:
    name: str
    ok: bool
    detail: str = ""


def connect_kwargs(password: str, *, port: int = DEFAULT_RO_PORT) -> dict[str, object]:
    """Параметри з'єднання. Лише loopback: тунель пересилає на віддалений 127.0.0.1."""
    return {
        "host": "127.0.0.1",
        "port": port,
        "user": REMOTE_RO_USER,
        "password": password,
        "database": REMOTE_RO_DB,
        "timeout": CONNECT_TIMEOUT_S,
        # Додатковий запобіжник: сесія лише для читання. Головний захист — права ролі на віддаленому.
        "server_settings": {"default_transaction_read_only": "on"},
    }


async def run_probes(conn: asyncpg.Connection) -> list[Probe]:
    probes: list[Probe] = []
    user = await conn.fetchval("SELECT current_user")
    probes.append(Probe("вхід", user == REMOTE_RO_USER, f"роль {user}"))

    # Спроба запису в транзакції, яку відкочуємо завжди: якщо права зайві, таблиця не лишиться.
    write_error: str | None = None
    tx = conn.transaction()
    await tx.start()
    try:
        await conn.execute("CREATE TABLE _ro_probe_must_fail (x int)")
    except asyncpg.PostgresError as exc:
        write_error = exc.sqlstate
    finally:
        await tx.rollback()
    if write_error is None:
        probes.append(Probe("запис відхилено", False, "CREATE TABLE пройшов: роль має зайві права"))
    else:
        probes.append(Probe("запис відхилено", True, f"код {write_error}"))

    rows = await conn.fetch(
        "SELECT symbol, timeframe, count(*) AS n, max(open_time_ms) AS last_open "
        "FROM candles GROUP BY symbol, timeframe ORDER BY symbol, timeframe"
    )
    if rows:
        listed = "; ".join(f"{row['symbol']} {row['timeframe']}: {row['n']} свічок" for row in rows[:8])
        probes.append(Probe("читання свічок", True, listed))
    else:
        probes.append(Probe("читання свічок", True, "таблиця читається, свічок ще немає"))
    return probes


async def check(password: str, *, port: int) -> list[Probe]:
    conn = await asyncpg.connect(**connect_kwargs(password, port=port))  # type: ignore[arg-type]
    try:
        return await run_probes(conn)
    finally:
        await conn.close()


def _parse_args(argv: Sequence[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Перевірка читання віддаленої БД через тунель.")
    parser.add_argument("--port", type=int, default=DEFAULT_RO_PORT, help="локальний порт тунелю")
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    args = _parse_args(argv)
    password = os.environ.get(RO_ENV_VAR, "")
    if not password:
        sys.stdout.write(f"Немає пароля: задайте {RO_ENV_VAR} у цій сесії (не в .env і не в команді).\n")
        return 2
    try:
        probes = asyncio.run(check(password, port=args.port))
    except (OSError, TimeoutError, asyncpg.PostgresError, asyncpg.InterfaceError) as exc:
        # Текст помилки asyncpg не виводимо: тип достатньо, щоб зрозуміти, що не так (тунель, пароль, роль).
        sys.stdout.write(f"Не вдалося підключитися: {type(exc).__name__}. Перевірте тунель і пароль.\n")
        return 1
    failed = [probe for probe in probes if not probe.ok]
    for probe in probes:
        mark = "✓" if probe.ok else "✗"
        sys.stdout.write(f"  {mark} {probe.name}" + (f" — {probe.detail}" if probe.detail else "") + "\n")
    sys.stdout.write("Усе як задумано.\n" if not failed else f"Відхилень: {len(failed)}.\n")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())

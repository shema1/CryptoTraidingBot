"""Інтерактивний термінал для ручних підтверджень людиною (T0.6, T3.6).

Спільне для ручного перехоплення lock (`python -m app`, T0.6) і `python -m app.keys confirm` (T3.6): дія дозволена
лише з терміналу, де людина бачить запит (stderr) і може відповісти (stdin); відповідь читається у фоновому
потоці-демоні, щоб Ctrl-C чи тайм-аут не блокували завершення процесу.
"""

from __future__ import annotations

import asyncio
import contextlib
import sys
import threading


def interactive_terminal() -> bool:
    """І stdin, і stderr — термінал: людина бачить запит (stderr) і може відповісти (stdin)."""
    try:
        return all(stream is not None and stream.isatty() for stream in (sys.stdin, sys.stderr))
    except (AttributeError, OSError, ValueError):
        return False


async def read_stdin_line() -> str:
    """Рядок зі stdin у фоновому потоці-демоні. EOF — `EOFError`; помилка читання — її виняток."""
    loop = asyncio.get_running_loop()
    future: asyncio.Future[str] = loop.create_future()

    def deliver(line: str | None, error: BaseException | None) -> None:
        if future.done():
            return
        if error is not None:
            future.set_exception(error)
        else:
            future.set_result(line or "")

    def reader() -> None:
        line: str | None = None
        error: BaseException | None = None
        try:
            line = sys.stdin.readline()
            if line == "":
                error = EOFError()
        except (OSError, ValueError) as exc:
            error = exc
        with contextlib.suppress(RuntimeError):  # цикл подій уже закрито (процес завершується)
            loop.call_soon_threadsafe(deliver, line, error)

    threading.Thread(target=reader, name="tty-confirm", daemon=True).start()
    return await future

#!/usr/bin/env python3
"""Перевірка перед завершенням для Claude Code і Codex. Файл бази: змінюйте його в ai-kit, а не в проєкті.

  start   SessionStart: запам'ятати стан файлів на початку сесії
  stop    Stop: якщо файли відтоді змінилися, запустити перевірку проєкту

Команда — params.check_command в ai-kit.json. Не пройшла: exit 2, і агент продовжує роботу з текстом помилки.
Щоб не зациклитися, hook пропускає агента, якщо той після помилки нічого не змінив, після MAX_FAILS невдач поспіль
або якщо перевірка не вклалася в TIMEOUT. Тоді власник бачить попередження.

Стан файлів — хеш дерева git (з незакоміченими й новими файлами, без ігнорованих), тож коміт уже перевіреного коду
повторної перевірки не викликає. Стан хука лежить у теці .git і в коміти не потрапляє.
"""
from __future__ import annotations

import json
import os
import re
import shutil
import signal
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(os.environ.get("CLAUDE_PROJECT_DIR") or Path(__file__).resolve().parents[2])
TIMEOUT = 300
MAX_FAILS = 3
MAX_OUTPUT = 5000
MAX_SESSIONS = 20
BUSY = {"subagent", "workflow", "teammate"}  # фонові помічники ще змінюють файли: перевіряти зарано


def git(cwd: Path, *args: str, env: dict | None = None) -> str:
    try:
        done = subprocess.run(["git", *args], cwd=cwd, env=env, capture_output=True, encoding="utf-8",
                              errors="replace", timeout=25, stdin=subprocess.DEVNULL)
    except (OSError, subprocess.SubprocessError):
        return ""
    return done.stdout.strip() if done.returncode == 0 else ""


def git_path(top: Path, name: str) -> Path:
    return top / git(top, "rev-parse", "--git-path", name)


def find_top(cwd: str) -> Path | None:
    """Worktree, де працює агент. Чужий репозиторій не підходить: команду з його ai-kit.json не запускаємо."""
    def common(folder: Path) -> Path | None:
        found = git(folder, "rev-parse", "--git-common-dir")
        return (folder / found).resolve() if found else None

    home = common(ROOT)
    if not home:
        return None
    folder = Path(cwd) if cwd and Path(cwd).is_dir() else ROOT
    top = git(folder if common(folder) == home else ROOT, "rev-parse", "--show-toplevel")
    return Path(top) if top else None


def snapshot(top: Path) -> str:
    """Хеш усіх файлів робочої теки. Індекс і об'єкти — тимчасові, репозиторій не змінюється."""
    with tempfile.TemporaryDirectory(prefix="ai-kit-gate-") as tmp:
        index, objects = Path(tmp) / "index", Path(tmp) / "objects"
        objects.mkdir()
        if git_path(top, "index").is_file():
            shutil.copy2(git_path(top, "index"), index)
        env = {**os.environ, "GIT_INDEX_FILE": str(index), "GIT_OBJECT_DIRECTORY": str(objects),
               "GIT_ALTERNATE_OBJECT_DIRECTORIES": str(git_path(top, "objects").resolve())}
        git(top, "add", "-A", "--ignore-errors", "--", ".", ":(exclude).claude/worktrees", env=env)
        return git(top, "write-tree", "--missing-ok", env=env)


def load(path: Path) -> dict:
    try:
        state = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        state = {}
    if not isinstance(state, dict) or not isinstance(state.get("sessions"), dict):
        state = {"passed": "", "sessions": {}}
    return state


def save(path: Path, state: dict) -> None:
    state["sessions"] = dict(list(state["sessions"].items())[-MAX_SESSIONS:])
    temporary = path.with_name(f"{path.name}.{os.getpid()}")
    temporary.write_text(json.dumps(state), encoding="utf-8")
    os.replace(temporary, path)


def check_command(top: Path) -> str:
    try:
        config = json.loads((top / "ai-kit.json").read_text(encoding="utf-8-sig"))
        return str(config.get("params", {}).get("check_command") or "").strip()
    except (OSError, ValueError, AttributeError):
        return ""


def run_check(command: str, top: Path) -> tuple[int | None, str]:
    """Код завершення (None — не вклалася в час) і кінець виводу."""
    with tempfile.TemporaryFile() as out:
        own_group = {"start_new_session": True} if os.name == "posix" else {}
        process = subprocess.Popen(command, shell=True, cwd=top, stdin=subprocess.DEVNULL, stdout=out,
                                   stderr=subprocess.STDOUT, **own_group)
        try:
            code = process.wait(timeout=TIMEOUT)
        except subprocess.TimeoutExpired:
            code = None
            if os.name == "posix":
                os.killpg(process.pid, signal.SIGKILL)
            else:
                subprocess.run(["taskkill", "/F", "/T", "/PID", str(process.pid)], capture_output=True)
            process.wait()
        out.seek(max(0, out.seek(0, os.SEEK_END) - MAX_OUTPUT))
        text = out.read().decode("utf-8", errors="replace")
    return code, re.sub(r"\x1b\[[0-9;?]*[A-Za-z]", "", text).strip()


def let_go(message: str) -> int:
    print(json.dumps({"systemMessage": f"ai-kit: {message}"}, ensure_ascii=False))
    return 0


def on_stop(data: dict, top: Path, state_file: Path, session: str) -> int:
    command = check_command(top)
    tasks = data.get("background_tasks") or []
    if not command or any(isinstance(t, dict) and t.get("type") in BUSY for t in tasks):
        return 0
    now = snapshot(top)
    if not now:
        return let_go(f"не вдалося визначити змінені файли, перевірку `{command}` не запущено.")
    state = load(state_file)
    mine = state["sessions"].setdefault(session, {})
    if now == mine.get("released"):
        return let_go(f"перевірка `{command}` для цих файлів так і не пройшла.")
    if now in (state.get("passed"), mine.get("base")):
        return 0
    if not data.get("stop_hook_active"):
        mine.update(fails=0, failed="")

    code, output = run_check(command, top)
    after = snapshot(top) or now  # перевірка могла сама змінити файли, наприклад відформатувати
    if code == 0:
        state["passed"] = after
        mine.update(fails=0, failed="", released="")
        save(state_file, state)
        return 0
    if code is None:
        mine["released"] = after
        save(state_file, state)
        return let_go(f"перевірка `{command}` не вклалася в {TIMEOUT} с, результат невідомий. Вкажіть швидшу команду.")
    unchanged = mine.get("failed") == now
    mine["fails"] = mine.get("fails", 0) + 1
    if unchanged or mine["fails"] >= MAX_FAILS:
        mine["released"] = after
        save(state_file, state)
        return let_go(f"роботу завершено, але перевірка `{command}` НЕ проходить (код {code}).")
    mine["failed"] = after
    save(state_file, state)
    print(f"Перевірка `{command}` не пройшла (код {code}). Виправ причину. Тестів, налаштувань і самої перевірки не "
          "послаблюй. Якщо помилка не від твоїх змін або потрібне рішення власника, нічого не підганяй: прямо напиши "
          f"про це й заверши ще раз.\n\nКінець виводу:\n{output}", file=sys.stderr)
    return 2


def main() -> int:
    for stream in (sys.stdin, sys.stdout, sys.stderr):
        stream.reconfigure(encoding="utf-8", errors="replace")
    mode = sys.argv[1] if len(sys.argv) > 1 else ""
    try:
        data = json.load(sys.stdin)
    except ValueError:
        data = {}
    if not isinstance(data, dict):
        data = {}
    top = find_top(str(data.get("cwd") or ""))
    if not top:
        return 0
    state_file, session = git_path(top, "ai-kit-gate.json"), str(data.get("session_id") or "")
    if mode == "stop":
        return on_stop(data, top, state_file, session)
    if mode == "start" and check_command(top):
        state = load(state_file)
        if session not in state["sessions"]:  # після стиснення чи відновлення початковий стан уже записано
            state["sessions"][session] = {"base": snapshot(top)}
            save(state_file, state)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

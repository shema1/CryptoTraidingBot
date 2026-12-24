#!/usr/bin/env python3
"""Чи не послабила зміна наявних тестів. Файл бази: змінюйте його в ai-kit, а не в проєкті.

  python3 test_changes.py               незакомічені зміни
  python3 test_changes.py main          робоча тека проти точки, де гілка відійшла від main
  python3 test_changes.py main..feature дві гілки, без робочої теки

Рахує тестові випадки, перевірки (assert, expect) і пропуски (skip, only) до й після зміни. Код 1 — є ознаки
послаблення, 0 — немає, 2 — помилка. Ознаки грубі: змінене очікуване значення вони не ловлять, тому змінені
тести все одно треба прочитати. Нічого не змінює.
"""
from __future__ import annotations

import re
import subprocess
import sys
from pathlib import Path

TEST_FILE = re.compile(r"(?:^|/)(?:tests?|__tests__|specs?)/.*\.\w+$|(?:^|/)(?:test_[^/]+|conftest)\.py$"
                       r"|[._-](?:test|spec)\.\w+$|_test\.\w+$", re.IGNORECASE)
CHECK_FILE = re.compile(r"(?:^|/)(?:(?:vitest|jest|playwright|eslint|cypress)\.config\.\w+|\.eslintrc[^/]*|pytest\.ini|tox\.ini"
                        r"|setup\.cfg|pyproject\.toml|package\.json|tsconfig[^/]*\.json|ruff\.toml|mypy\.ini|Makefile|ai-kit\.json"
                        r"|\.pre-commit-config\.yaml)$|^\.github/workflows/", re.IGNORECASE)
CASES = re.compile(r"(?<![\w.])(?:it|test)(?:\.(?:each|concurrent|only|skip))*\s*[(`]|\bdef\s+test_?\w*\s*\(|\bfunc\s+Test\w*\s*\(|@Test\b|#\[(?:\w+::)?test\]")
CHECKS = re.compile(r"\bexpect\s*\(|\bassert\w*\b|\bpytest\.raises\b|\bt\.(?:Error|Fatal)\w*\s*\(")
SKIPS = re.compile(r"\.(?:skip|only|todo|fixme)\b|(?<![\w.])(?:xit|xtest|xdescribe|fit|fdescribe)\s*\(|\bpytest\.mark\.(?:skip|xfail)|\bskipTest\b"
                   r"|\bunittest\.(?:skip|expectedFailure)|\bt\.Skip|@Disabled\b|@Ignore\b|#\[ignore")


def git(*args: str, check: bool = True) -> str:
    done = subprocess.run(["git", "-c", "core.quotepath=false", *args], capture_output=True, encoding="utf-8", errors="replace")
    if done.returncode and check:
        raise RuntimeError(done.stderr.strip() or "git завершився з помилкою")
    return done.stdout if done.returncode == 0 else ""


def count(text: str) -> tuple[int, int, int]:
    return tuple(len(pattern.findall(text)) for pattern in (CASES, CHECKS, SKIPS))


def main(argv: list[str]) -> int:
    target = argv[0] if argv else "HEAD"
    if target.startswith("-") or len(argv) > 1:
        print(__doc__)
        return 2
    top = Path(git("rev-parse", "--show-toplevel").strip())
    if ".." in target:
        left, right = re.split(r"\.{2,3}", target, maxsplit=1)
        head = right or "HEAD"
        base = git("merge-base", left or "HEAD", head).strip()
        span = [base, head]
    else:
        head, base = "", git("merge-base", target, "HEAD").strip()
        span = [base]

    def after(path: str) -> str:
        if head:
            return git("show", f"{head}:{path}")
        return (top / path).read_text(encoding="utf-8", errors="replace")

    weak, changed, settings = [], [], []
    fields = git("-C", str(top), "diff", "--name-status", "-M", "-z", *span).split("\0")[:-1]
    entries, i = [], 0
    while i < len(fields):
        renamed = fields[i][0] in "RC"
        entries.append((fields[i][0], fields[i + 1], fields[i + 2] if renamed else fields[i + 1]))
        i += 3 if renamed else 2
    if not head:
        entries += [("A", p, p) for p in git("-C", str(top), "ls-files", "-o", "--exclude-standard", "-z").split("\0") if p]
    for status, old, new in entries:
        if status != "A" and CHECK_FILE.search(old):
            settings.append(new)
        if not TEST_FILE.search(old) and not TEST_FILE.search(new):
            continue
        if status == "D":
            weak.append(f"{old}: файл видалено")
            continue
        if not TEST_FILE.search(new):
            weak.append(f"{old}: перейменовано на {new}, тепер це не тест")
            continue
        was = (0, 0, 0) if status == "A" else count(git("show", f"{base}:{old}"))
        now = count(after(new))
        if status != "A":
            changed.append(new)
        for title, before, current, worse in (("тестів", was[0], now[0], now[0] < was[0]),
                                              ("перевірок", was[1], now[1], now[1] < was[1]),
                                              ("пропусків", was[2], now[2], now[2] > was[2])):
            if worse:
                weak.append(f"{new}: {title} було {before}, стало {current}")
    for title, lines in (("ОЗНАКИ ПОСЛАБЛЕННЯ", weak), ("Змінені наявні тести, прочитай їх diff", changed),
                         ("Змінені налаштування перевірок, прочитай їх diff", settings)):
        if lines:
            print(f"{title}:\n" + "\n".join(f"  {line}" for line in lines))
    if not weak:
        print("Ознак послаблення тестів не знайдено.")
    return 1 if weak else 0


if __name__ == "__main__":
    for stream in (sys.stdout, sys.stderr):
        stream.reconfigure(encoding="utf-8")
    try:
        raise SystemExit(main(sys.argv[1:]))
    except (RuntimeError, OSError) as error:
        print(f"Помилка: {error}", file=sys.stderr)
        raise SystemExit(2)

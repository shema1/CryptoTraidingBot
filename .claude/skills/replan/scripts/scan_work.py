#!/usr/bin/env python3
"""Огляд розпочатої роботи в git: незакомічене, stash, worktree, незлиті й незапушені гілки. Нічого не змінює.

  python3 scan_work.py [репозиторій ...] [--base <робоча гілка>]

Мережі не чіпає: гілки сервера показано такими, якими їх бачив останній git fetch.
"""
from __future__ import annotations

import argparse
import re
import subprocess
import sys
import time
from pathlib import Path

MAX_ROWS = 40
MAX_BASE_COMMITS = 500  # серед стількох комітів робочої гілки шукаємо злиті одним комітом зміни
SUBJECT_ISSUE_RE = re.compile(r"^\W*((?!UTF|SHA|ISO|RFC|CVE)[A-Z][A-Z0-9]{1,6}-\d+)\b")
BRANCH_ISSUE_RE = re.compile(r"(?:^|[/_-])([a-z][a-z0-9]{1,6}-\d+)(?=$|[/_-])", re.IGNORECASE)


def git(root: Path, *args: str, stdin: str | None = None) -> str:
    """Вивід команди або порожній рядок, якщо вона не вдалася."""
    source = {"input": stdin} if stdin is not None else {"stdin": subprocess.DEVNULL}
    try:
        done = subprocess.run(["git", "--no-optional-locks", "-c", "core.quotepath=false", *args], cwd=root, capture_output=True,
                              encoding="utf-8", errors="replace", timeout=60, **source)
    except (OSError, subprocess.SubprocessError):
        return ""
    return done.stdout.rstrip("\n") if done.returncode == 0 else ""


def find_base(root: Path, given: str) -> str:
    names = [given, f"origin/{given}"] if given else [git(root, "rev-parse", "--abbrev-ref", "origin/HEAD"), "main", "master"]
    return next((n for n in names if n and git(root, "rev-parse", "--verify", "--quiet", f"{n}^0")), "")


def patch_ids(root: Path, *command: str) -> set[str]:
    text = git(root, *command)
    return {line.split()[0] for line in git(root, "patch-id", "--stable", stdin=text + "\n").splitlines()} if text else set()


def merged_state(root: Path, base: str, ref: str) -> str:
    """"" — не злита; інакше пояснення, як зміни потрапили в робочу гілку."""
    start = git(root, "merge-base", base, ref)
    if not start:
        return ""
    if start == git(root, "rev-parse", ref):
        return "злита"
    marks = git(root, "cherry", base, ref).splitlines()
    if marks and all(m.startswith("-") for m in marks):
        return "злита іншими комітами"
    whole = patch_ids(root, "diff", start, ref)
    if whole and whole <= patch_ids(root, "log", "-p", "--no-merges", f"-{MAX_BASE_COMMITS}", f"{start}..{base}"):
        return "злита одним комітом"
    return ""


def issues(name: str, subjects: list[str]) -> list[str]:
    found = [m.upper() for m in BRANCH_ISSUE_RE.findall(name)] + [m[1] for m in map(SUBJECT_ISSUE_RE.match, subjects) if m]
    return list(dict.fromkeys(found))


def changed(root: Path) -> list[str]:
    return git(root, "status", "--short").splitlines()


def branches(root: Path, base: str) -> tuple[list[str], list[str]]:
    """Рядки про незлиті гілки й назви злитих."""
    layout = "%1f".join(["%(refname)", "%(objectname)", "%(committerdate:short)", "%(upstream:short)", "%(upstream:track,nobracket)", "%(symref)"])
    rows = [line.split("\x1f") for line in git(root, "for-each-ref", "--sort=-committerdate", f"--format={layout}",
                                               "refs/heads", "refs/remotes").splitlines()]
    local = {r[0].removeprefix("refs/heads/"): r[1] for r in rows if r[0].startswith("refs/heads/")}
    own, current = base.removeprefix("origin/"), git(root, "branch", "--show-current")
    keep = {"main", "master", current, git(root, "rev-parse", "--abbrev-ref", "origin/HEAD").removeprefix("origin/")}
    active, merged, server = [], [], git(root, "remote")
    for ref, sha, date, upstream, track, symref in rows:
        remote = ref.startswith("refs/remotes/")
        name = ref.removeprefix("refs/remotes/").removeprefix("refs/heads/")
        short = name.partition("/")[2] if remote else name
        if symref or remote and (short in local or short == own):
            continue  # пару «локальна й серверна» показує рядок локальної
        notes = []
        if not remote:
            copy = f"origin/{name}"
            if track:
                notes.append({"gone": "на сервері вже видалена"}.get(track, track.replace("ahead", "не запушено комітів:").replace("behind", "відстає від сервера на")))
            elif server and not upstream and not git(root, "rev-parse", "--verify", "--quiet", f"refs/remotes/{copy}"):
                notes.append("лише на цьому комп'ютері")
            elif server and not upstream and git(root, "rev-parse", f"refs/remotes/{copy}") != sha:
                notes.append("відрізняється від сервера")
        if name == base or name == own:
            if notes:
                active.append(f"{date}  {name} (робоча): {'; '.join(notes)}")
            continue
        state = merged_state(root, base, ref)
        if state and short in keep:
            continue
        if state:
            merged.append(f"{name} ({state})" if state != "злита" else name)
            continue
        behind, ahead = (git(root, "rev-list", "--left-right", "--count", f"{base}...{ref}") or "? ?").split()
        subjects = git(root, "log", "-30", "--format=%s", f"{base}..{ref}").splitlines()
        numbers = issues(name, subjects)
        landed = set(numbers) & set(issues("", git(root, "log", f"-{MAX_BASE_COMMITS}", "--format=%s", f"{ref}..{base}").splitlines()))
        notes = [f"своїх комітів {ahead}, відстає на {behind}", *notes] + ([", ".join(numbers[:5])] if numbers else [])
        notes += [f"коміт із номером {', '.join(sorted(landed))} уже є в робочій гілці, звірте"] if landed else []
        active.append(f"{date}  {name}: {'; '.join(notes)}. Останній: {(subjects or ['?'])[0][:90]}")
    return active, merged


def worktrees(root: Path) -> list[str]:
    out = []
    for block in git(root, "worktree", "list", "--porcelain").split("\n\n")[1:]:
        fields = dict(line.partition(" ")[::2] for line in block.splitlines())
        path = Path(fields.get("worktree", ""))
        where = fields.get("branch", "").removeprefix("refs/heads/") or "без гілки"
        state = f"незакомічених файлів {len(changed(path))}" if path.is_dir() else "теки вже немає"
        out.append(f"{path} [{where}]: {state}")
    return out


def section(title: str, lines: list[str], limit: int = MAX_ROWS) -> list[str]:
    if not lines:
        return []
    more = [f"  … ще {len(lines) - limit}"] if len(lines) > limit else []
    return [f"\n{title} ({len(lines)}):", *(f"  {line}" for line in lines[:limit]), *more]


def report(root: Path, given: str) -> list[str]:
    base = find_base(root, given)
    if not base:
        raise ValueError(f"не знайдено робочої гілки {given or 'main чи master'}; назвіть її через --base")
    fetched = Path(git(root, "rev-parse", "--path-format=absolute", "--git-common-dir")) / "FETCH_HEAD"
    seen = time.strftime("%Y-%m-%d %H:%M", time.localtime(fetched.stat().st_mtime)) if fetched.is_file() else "невідомо коли"
    active, merged = branches(root, base)
    done = issues("", git(root, "log", "-200", "--format=%s", base).splitlines())
    out = [f"# {root}", f"Робоча гілка: {base}. Зараз відкрито: {git(root, 'branch', '--show-current') or 'без гілки'}. Останній git fetch: {seen}."]
    if not git(root, "remote"):
        out.append("Сервера (remote) немає: усе лише на цьому комп'ютері.")
    out += section("Незакомічені файли", changed(root), 15)
    out += section("Stash", git(root, "stash", "list", "--date=short", "--format=%gd  %cs  %s").splitlines())
    out += section("Інші worktree", worktrees(root))
    out += section("Незлиті гілки, від найновішої", active)
    out += section("Гілки без незлитих змін (серед них можуть бути версійні)", merged)
    out += section("Номери задач у комітах робочої гілки: перевірте, чи закриті", [", ".join(done[:40])] if done else [], 1)
    if not any(line.startswith("\n") for line in out):
        out.append("\nРозпочатої роботи в git не видно.")
    return out


def main() -> int:
    for stream in (sys.stdout, sys.stderr):
        stream.reconfigure(encoding="utf-8", errors="replace")
    parser = argparse.ArgumentParser(description="Огляд розпочатої роботи в git; нічого не змінює")
    parser.add_argument("paths", nargs="*", default=["."])
    parser.add_argument("--base", default="", help="робоча гілка; типово гілка сервера за замовчуванням, main або master")
    args = parser.parse_args()
    failed = False
    for raw in args.paths:
        top = git(Path(raw), "rev-parse", "--show-toplevel") if Path(raw).is_dir() else ""
        try:
            if not top:
                raise ValueError("це не репозиторій git")
            print("\n".join(report(Path(top), args.base)), end="\n\n")
        except ValueError as error:
            print(f"{raw}: {error}", file=sys.stderr)
            failed = True
    return 2 if failed else 0


if __name__ == "__main__":
    sys.exit(main())

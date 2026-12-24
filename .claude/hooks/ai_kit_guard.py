#!/usr/bin/env python3
"""Запобіжник ai-kit для Claude Code і Codex. Файл бази: змінюйте його в ai-kit, а не в проєкті.

Використання (stdin — JSON від інструмента):
  bash | edit | read        Claude Code, PreToolUse
  codex-bash | codex-edit   Codex, PreToolUse (шляхи беруться з тексту патча)
  prompt                    обидва, UserPromptSubmit: чи просив власник пушити

Команду оболонки розбираємо на слова, тому текст у лапках («git commit -m "про .env"») дією не вважається,
а команди всередині $(…), bash -c, eval, xargs і find -exec перевіряються як звичайні.

Claude Code: deny -> exit 2 і пояснення в stderr; ask -> JSON permissionDecision=ask.
Codex не вміє питати підтвердження, тому ask там теж блокує: дію виконує людина.

Правила проєкту — в ai-kit.json у корені, до базових вони лише додаються:
  "guard": {
    "push": "ask",         git push лише на прохання власника; "allow" — не перевіряти
    "shell": [{"pattern": "regex за всім текстом команди", "decision": "deny|ask", "reason": "..."}],
    "edit":  [{"pattern": "regex за шляхом від кореня", "decision": "deny|ask", "reason": "..."}]
  }
"""
from __future__ import annotations

import json
import os
import re
import subprocess
import sys
import time
from dataclasses import dataclass, field
from pathlib import Path

ROOT = Path(os.environ.get("CLAUDE_PROJECT_DIR") or Path(__file__).resolve().parents[2])
SEVERITY = {"allow": 0, "ask": 1, "deny": 2}
Verdict = tuple[str, str]
ALLOW: Verdict = ("allow", "")

SHELLS = {"sh", "bash", "zsh", "dash", "ksh"}
JS = {"node", "deno", "bun"}
SCRIPTS = JS | {"python", "python3", "perl", "ruby", "php"}
SQL_CLIENTS = {"psql", "mysql", "mariadb", "sqlite3", "duckdb", "clickhouse-client", "sqlcmd", "cockroach"}
PREFIXES = {"sudo", "doas", "command", "builtin", "env", "exec", "time", "nohup", "nice", "xargs", "then", "do", "else",
            "if", "elif", "while", "until", "!", "{"}
PREFIX_VALUES = {"-u", "-g", "-n", "-I", "-P", "-L", "-C", "-s", "-d", "-E"}
WRAPPERS = {"docker", "docker-compose", "podman", "kubectl", "uv", "uvx", "npx", "pnpm", "yarn", "poetry", "pipenv", "ssh",
            "timeout", "watch", "caffeinate", "make", "su", "runuser"}
# Ці програми лише називають файл, а не показують вміст.
NAME_ONLY = {"echo", "printf", "ls", "test", "[", "[[", "stat", "basename", "dirname"}
GIT_NAME_ONLY = {"log", "status", "check-ignore", "ls-files", "commit", "branch", "tag", "push", "fetch"}

SECRET_NAME = (r"(?:\.env(?!\.(?:example|sample|template)$)(?:[.*?\[{][^/]*)?|[^/]*\.(?:pem|key|p12|pfx|p8|jks|keystore)"
               r"|GoogleService-Info\.plist|google-services\.json|id_(?:rsa|dsa|ecdsa|ed25519))$")
SECRET_WORD_RE = re.compile(r"(?:^|[/=:@])" + SECRET_NAME)
SECRET_FILE_RE = re.compile(r"(?:^|/)" + SECRET_NAME, re.IGNORECASE)
# У коді після -c чи в heredoc шукаємо лише рядок, що цілком є шляхом: open(".env"). `…` — рядок лише в JavaScript.
SECRET_LITERAL_RE = re.compile(r"""(['"`])(?:[^'"`\s]*/)?(?:\.env(?!\.(?:example|sample|template)\b)(?:\.[\w-]+)*|[\w.*-]+\.(?:pem|key|p12|pfx|p8|jks|keystore))\1""")
SQL_GAP = r"(?:\s|/\*(?:[^*]|\*(?!/))*\*/)+"  # між словами SQL може стояти й коментар
# GRANT … TRUNCATE ON лише дає право і даних не видаляє.
SQL_RE = re.compile(rf"\bDROP{SQL_GAP}(?:TABLE|DATABASE|SCHEMA)\b|\bTRUNCATE{SQL_GAP}(?!ON\b)(?:TABLE{SQL_GAP})?[\w\"`\[$]", re.IGNORECASE)
ROOT_TARGET_RE = re.compile(r"(?:/|~/?|\$HOME/?|\$\{HOME\}/?|\.\.?/?|(?:\.\.?/)*)\*?")
# Тека всередині тимчасової. У /tmp/claude-<n> лежать дані всіх сесій, тому там — лише всередині scratchpad.
TEMP_RE = re.compile(r"(?:(?:/private)?/tmp|/private/var/folders/[^/]+/[^/]+/T)/(?!claude-\d+(?:/|$)(?!.*/scratchpad/.))[^/*?\[]+(?:/.*)?")
READ_SECRET = "Доступ до файлів із секретами (.env, ключі, сховища ключів) заборонено. Використовуйте .env.example або попросіть власника."
FETCHED = "Виконання скрипта з інтернету або закодованого коду."
# Лише формати, які майже не дають хибних збігів. Значення в повідомлення не потрапляє.
SECRET_RE = re.compile(
    r"(?<![\w-])sk-(?=[\w-]*[A-Z0-9])[\w-]{24,}|\bgh[pousr]_[A-Za-z0-9]{36}|\bgithub_pat_\w{40,}|\bglpat-[\w-]{20,}|\bAKIA[0-9A-Z]{16}\b"
    r"|\bxox[abprs]-[\w-]{20,}|\bAIza[\w-]{35}|\blin_api_\w{30,}|-----BEGIN (?:[A-Z]+ )*PRIVATE KEY-----")
NETWORK_RE = re.compile(r"\b(?:curl|wget|nc|ncat|scp|ssh|http|https|gh)\s", re.IGNORECASE)
PERSIST_FILE_RE = re.compile(
    r"(?:^|/)(?:\.claude/settings(?:\.local)?\.json|\.claude/hooks/ai_kit_\w+\.py|\.codex/(?:hooks\.json|config\.toml)|\.git/(?:hooks/.+|ai-kit-push\.json)|\.ssh/.+"
    r"|\.(?:zshrc|zprofile|zshenv|bashrc|bash_profile|profile))$")
PATCH_FILE_RE = re.compile(r"^\*\*\* (?:(?:Add|Update|Delete) File|Move to): (.+?)\s*$", re.MULTILINE)


def strictest(verdicts: list[Verdict]) -> Verdict:
    return max(verdicts, key=lambda v: SEVERITY[v[0]], default=ALLOW)


def project_guard(strict: bool = False) -> dict:
    try:
        return json.loads((ROOT / "ai-kit.json").read_text(encoding="utf-8-sig")).get("guard", {})
    except FileNotFoundError:
        return {}
    except (OSError, ValueError, AttributeError):
        if strict:
            raise
        return {}


def project_rules(kind: str) -> list[tuple[str, str, str]]:
    """Правила з ai-kit.json. Зламаний файл не вимикає базових правил, але про нього попереджаємо."""
    try:
        rules = []
        for rule in project_guard(strict=True).get(kind, []):
            re.compile(rule["pattern"])
            decision = rule.get("decision", "deny")
            rules.append((rule["pattern"], decision if decision in ("ask", "deny") else "deny",
                          rule.get("reason", "Правило проєкту.")))
        return rules
    except Exception as error:
        print(f"ai_kit_guard: правила проєкту з ai-kit.json не застосовано ({error})", file=sys.stderr)
        return []


def match(rules: list[tuple[str, str, str]], text: str) -> Verdict:
    return strictest([(d, reason) for pattern, d, reason in rules if re.search(pattern, text, re.IGNORECASE)])


def rel(path: str) -> str:
    try:
        return Path(path).resolve().relative_to(ROOT.resolve()).as_posix()
    except Exception:
        return path.replace("\\", "/")


# ---------- розбір команди ----------

@dataclass
class Command:
    words: list[str] = field(default_factory=list)
    reads: list[str] = field(default_factory=list)   # < файл
    writes: list[str] = field(default_factory=list)  # > файл
    stdin: str = ""                                  # heredoc або <<<
    inner: list[str] = field(default_factory=list)   # $(…), `…`, <(…)
    piped: bool = False                              # отримує вивід попередньої
    before: str = ""                                 # розділювачі перед командою
    after: str = ""                                  # розділювач після неї
    temp: bool = False                               # rm лише в тимчасових теках


def closing(text: str, start: int) -> int:
    """Позиція дужки, що закриває «(» перед start. Дужки в лапках не рахуються."""
    depth, quote, i = 1, "", start
    while i < len(text):
        char = text[i]
        if char == "\\" and quote != "'":
            i += 1
        elif quote:
            quote = "" if char == quote else quote
        elif char in "'\"":
            quote = char
        elif char in "()":
            depth += 1 if char == "(" else -1
            if not depth:
                return i
        i += 1
    return len(text)


def parse(text: str) -> list[Command]:
    commands, current, word = [], Command(), None
    target, heredocs, i = "", [], 0

    def end_word() -> None:
        nonlocal word, target
        if word is None:
            return
        if target == "<<":
            heredocs.append((current, word))
        elif target == "<<<":
            current.stdin += word + "\n"
        elif target:
            (current.reads if target == "<" else current.writes).append(word)
        else:
            current.words.append(word)
        word, target = None, ""

    def end_command(piped: bool = False, mark: str = "") -> None:
        nonlocal current
        end_word()
        if current.words or current.reads or current.writes or current.inner:
            current.after = mark
            commands.append(current)
            current = Command(piped=piped, before=mark)
        else:
            current = Command(piped=piped, before=current.before + mark)

    def substitution(at: int) -> int:
        """$(…), <(…) або `…` на позиції at; повертає позицію після неї."""
        nonlocal word
        if text[at] == "`":
            stop = text.find("`", at + 1)
            stop = len(text) if stop < 0 else stop
            body = text[at + 1:stop]
        else:
            stop = closing(text, at + 2)
            body = text[at + 2:stop]
        current.inner.append(body)
        word = (word or "") + text[at:stop + 1]
        return stop + 1

    while i < len(text):
        char, pair = text[i], text[i:i + 2]
        if char == "\\":
            if pair != "\\\n":
                word = (word or "") + text[i + 1:i + 2]
            i += 2
        elif char == "'":
            stop = text.find("'", i + 1)
            stop = len(text) if stop < 0 else stop
            word, i = (word or "") + text[i + 1:stop], stop + 1
        elif char == '"':
            word, i = word or "", i + 1
            while i < len(text) and text[i] != '"':
                if text[i] == "\\" and text[i + 1:i + 2] in ('"', "\\", "$", "`", "\n"):
                    word, i = word + text[i + 1:i + 2], i + 2
                elif text[i] == "`" or text[i:i + 2] == "$(":
                    i = substitution(i)
                else:
                    word, i = word + text[i], i + 1
            i += 1
        elif char == "`" or pair in ("$(", "<(", ">("):
            i = substitution(i)
        elif char == "#" and word is None:
            stop = text.find("\n", i)
            i = len(text) if stop < 0 else stop
        elif char in "<>" or pair == "&>":
            if word is not None and word.isdigit():
                word = None  # номер дескриптора: 2>файл
            end_word()
            operator = re.match(r"&>>?|<<<|<<-?|<>|>>|>\||[<>]&?", text[i:])[0]
            i += len(operator)
            if operator in ("<&", ">&") and re.match(r"\s*(?:\d|-)", text[i:]):
                i += re.match(r"\s*(?:\d+|-)", text[i:]).end()
            else:
                target = "<<" if operator in ("<<", "<<-") else operator if operator in ("<", "<<<") else ">"
        elif char == "\n":
            end_command(mark="\n")
            i += 1
            for owner, mark in heredocs:
                body = re.match(rf"(?s)(.*?)^[ \t]*{re.escape(mark)}[ \t]*(?:\n|\Z)", text[i:], re.MULTILINE)
                owner.stdin += body[1] if body else text[i:]
                i += body.end() if body else len(text)
            heredocs.clear()
        elif char in ";&|()":
            pipe = char == "|" and pair != "||"
            mark = pair if pair in ("&&", "||", ";;", "|&") else char
            i += len(mark)
            end_command(piped=pipe, mark=mark)
        elif char.isspace():
            end_word()
            i += 1
        else:
            word, i = (word or "") + char, i + 1
    end_command()
    return commands


def program(word: str) -> str:
    return re.sub(r"\.exe$", "", word.replace("\\", "/").rpartition("/")[2])


def strip_prefixes(words: list[str]) -> list[str]:
    i = 0
    while i < len(words):
        if re.match(r"[A-Za-z_]\w*=", words[i]):
            i += 1
        elif program(words[i]) in PREFIXES:
            i += 1
            while i < len(words) and words[i].startswith("-") and len(words[i]) > 1:
                i += 2 if words[i] in PREFIX_VALUES else 1
        else:
            break
    return words[i:]


def has_flag(args: list[str], letters: str, *names: str) -> bool:
    """Чи є прапорець: -f, злитий -xf або --force / --force=…"""
    return any(a.partition("=")[0] in names or re.fullmatch(rf"-[A-Za-z]*[{letters}][A-Za-z]*", a) if letters
               else a.partition("=")[0] in names for a in args)


# ---------- rm у тимчасових теках ----------

CONTROL = {"if", "for", "while", "until", "case", "select", "function", "{", "!"}


def mark_temp_rm(text: str, commands: list[Command]) -> None:
    """Позначає rm, усі цілі якого точно в тимчасових теках. Найменший сумнів — не позначаємо, і hook запитає.

    Змінну розкриваємо, лише якщо її один раз і безумовно присвоєно вище в цій самій команді: S=/tmp/x; rm -rf $S/a.
    """
    known: dict[str, str] = {}
    straight = True  # ще не було дужок, умов і циклів, де присвоєння може не відбутися
    for item in commands:
        first = item.words[0] if item.words else ""
        straight = straight and "(" not in item.before and first not in CONTROL
        if first in ("source", ".", "eval"):
            known.clear()
        elif first == "rm":
            targets = [w for w in item.words[1:] if not w.startswith("-")]
            item.temp = bool(targets) and all(in_temp(t, known) for t in targets)
        elif straight and set(item.before) <= {";", "\n"} and item.after in ("", ";", "\n", "&&"):
            pairs = [re.fullmatch(r"([A-Za-z_]\w*)=(/[^\s$`*?\[{]*)", w) for w in item.words]
            for name, value in (p.groups() for p in pairs if p and all(pairs)):
                if len(re.findall(rf"(?<![\w$])(?<!\$\{{){name}(?!\w)", text)) == 1:
                    known[name] = value


def in_temp(target: str, known: dict[str, str]) -> bool:
    path = re.sub(r"\$(?:\{(\w+)\}|(\w+))", lambda m: known.get(m[1] or m[2], "$"), target)
    parent, _, last = path.rstrip("/").rpartition("/")
    # Шаблон — лише в кінці й без «/» після нього: інакше він може пройти крізь посилання назовні.
    if not path.startswith("/") or re.search(r"[$`{]", path) or re.search(r"[*?\[]", parent) or last in (".", "..") \
            or re.search(r"[*?\[]", last) and path.endswith("/"):
        return False
    folder, root = os.path.realpath(parent or "/"), os.path.realpath(ROOT)
    pattern = bool(re.search(r"[*?\[]", last))
    real = f"{folder}/{last}" if pattern else os.path.realpath(f"{folder}/{last}")
    wiped = folder if pattern else real
    if (real + "/").startswith(root + "/") or (root + "/").startswith(wiped + "/"):
        return False  # сам проєкт теж може лежати в /tmp
    return bool(TEMP_RE.fullmatch(real))


# ---------- правила для команд ----------

def check_shell(command: str, data: dict | None = None) -> Verdict:
    verdict = strictest([check_text(command, data or {}), match(project_rules("shell"), command)])
    if has_secret(command):
        found = (("deny", "У мережевій команді є значення, схоже на секрет. Передайте його змінною оточення.")
                 if NETWORK_RE.search(command) else ("ask", "У команді є значення, схоже на секрет."))
        return strictest([verdict, found])
    return verdict


def check_text(text: str, data: dict, depth: int = 0) -> Verdict:
    if depth > 6:
        return "ask", "Команда надто глибоко вкладена, щоб її перевірити."
    found, pipeline, commands = [], [], parse(text)
    if not data.get("remote"):
        mark_temp_rm(text, commands)
    for item in commands:
        pipeline = [*pipeline, item] if item.piped else [item]
        found += [check_text(body, data, depth + 1) for body in item.inner]
        found += [check_redirect(item), check_words(item.words, item, data, depth), check_pipeline(pipeline)]
    return strictest(found)


def check_redirect(item: Command) -> Verdict:
    if any(SECRET_WORD_RE.search(name) for name in item.reads + item.writes):
        return "deny", READ_SECRET
    return check_persist(item.writes)


def check_persist(names: list[str]) -> Verdict:
    if any(PERSIST_FILE_RE.search(rel(name) if not name.startswith(("~", "$")) else name) for name in names):
        return "ask", "Зміна автозапуску, доступу чи власних дозволів агента."
    return ALLOW


def fetches(item: Command) -> bool:
    words = strip_prefixes(item.words)
    name = program(words[0]) if words else ""
    return name in ("curl", "wget") or name == "base64" and has_flag(words[1:], "dD", "--decode")


def check_pipeline(items: list[Command]) -> Verdict:
    """Правила, яким потрібен увесь конвеєр, а не одна його команда."""
    words = strip_prefixes(items[-1].words)
    name = program(words[0]) if words else ""
    if name in SHELLS | SCRIPTS and all(w == "-" or w in ("-s", "-x", "-e") for w in words[1:]) and any(map(fetches, items[:-1])):
        return "ask", FETCHED
    if any(program(w) in SQL_CLIENTS for w in items[-1].words):
        if SQL_RE.search("\n".join(" ".join(i.words) + "\n" + i.stdin for i in items)):
            return "ask", "Руйнівна SQL-команда. Підтвердіть, що це локальна БД."
    return ALLOW


def check_words(words: list[str], item: Command, data: dict, depth: int) -> Verdict:
    words = strip_prefixes(words)
    if not words:
        return ALLOW
    name, args = program(words[0]), words[1:]
    found = [check_secret_args(name, args)]

    def nested(text: str) -> None:
        found.append(check_text(text, data, depth + 1))

    if name in SHELLS | {"source", ".", "eval"} and any(fetches(c) for body in item.inner for c in parse(body)):
        found.append(("ask", "Виконання скрипта з інтернету."))
    if name in SHELLS:
        nested(item.stdin)
        script = next((i for i, a in enumerate(args) if re.fullmatch(r"-[a-z]*c[a-z]*", a)), None)
        if script is not None:
            nested(next((a for a in args[script + 1:] if not a.startswith("-")), ""))
    elif name == "eval":
        nested(" ".join(args))
    elif name in SCRIPTS or re.fullmatch(r"python3?\.\d+", name):
        code = [args[i + 1] for i, a in enumerate(args[:-1]) if re.fullmatch(r"-[a-zA-Z]*[cerp]|--eval|--print", a)]
        if any(m[1] != "`" or name in JS for m in SECRET_LITERAL_RE.finditer("\n".join([*code, item.stdin]))):
            found.append(("deny", READ_SECRET))
    elif name == "find":
        for i, arg in enumerate(args):
            if arg in ("-exec", "-execdir", "-ok", "-okdir"):
                rest = args[i + 1:]
                stop = next((k for k, a in enumerate(rest) if a in (";", "+")), len(rest))
                found.append(check_words(rest[:stop], Command(), data, depth))
    elif name in WRAPPERS:
        # docker exec app rm -rf …, ssh host "…", uv run bash -c … Там /tmp може бути чужим.
        data = {**data, "remote": True}
        for i, arg in enumerate(args):
            if program(arg) in SHELLS | {"rm", "git"}:
                found.append(check_words(args[i:], Command(stdin=item.stdin), data, depth + 1))
                break
            if name in ("ssh", "su", "runuser") and " " in arg:
                nested(arg)
    found.append(check_program(name, args, item, data))
    return strictest(found)


def check_secret_args(name: str, args: list[str]) -> Verdict:
    if name in NAME_ONLY:
        return ALLOW
    if name == "git":
        verb, rest, _ = git_parts(args)
        if verb in GIT_NAME_ONLY:
            return ALLOW
        args = rest
    elif name in ("grep", "egrep", "fgrep", "rg", "ag", "jq", "yq") and not has_flag(args, "ef", "--regexp", "--file", "--files", "--from-file"):
        pattern = next((i for i, a in enumerate(args) if not a.startswith("-")), None)  # шаблон або фільтр, а не файл
        args = [a for i, a in enumerate(args) if i != pattern]
    if any(SECRET_WORD_RE.search(a) for a in args):
        return "deny", READ_SECRET
    return ALLOW


def check_program(name: str, args: list[str], item: Command, data: dict) -> Verdict:
    plain = [a for a in args if not a.startswith("-")]
    first = plain[0] if plain else ""
    if name == "git":
        return check_git(args, data)
    if name == "rm" and has_flag(args, "rR", "--recursive"):
        if any(ROOT_TARGET_RE.fullmatch(a) and a for a in plain):
            return "deny", "Рекурсивне видалення кореня, домашньої чи поточної теки заборонене."
        return ALLOW if item.temp else ("ask", "Рекурсивне видалення файлів.")
    if name in ("docker", "docker-compose", "podman"):
        if "down" in plain and has_flag(args, "v", "--volumes") or first == "volume" and {"rm", "prune", "remove"} & set(plain) \
                or plain[:2] == ["system", "prune"] and "--volumes" in args:
            return "deny", "Видалення Docker volume знищить дані."
    if name == "security" and (first == "dump-keychain" or re.fullmatch(r"find-(?:generic|internet)-password", first)
                               and has_flag(args, "gw")) or name == "secret-tool" and first in ("lookup", "search"):
        return "deny", "Читання паролів і ключів зі сховища системи заборонене."
    if name.startswith("mkfs") or name == "wipefs" or name == "diskutil" and re.match(r"(?i)erase|partition", first) \
            or name == "dd" and any(re.match(r"of=/dev/(?!null$)", a) for a in args):
        return "deny", "Команда стирає диск."
    if name == "crontab" and args != ["-l"]:
        return "ask", "Зміна автозапуску, доступу чи власних дозволів агента."
    if publishes(name, plain) and "--dry-run" not in args:
        return "ask", "Публікація, реліз або злиття: таке підтверджує власник."
    if name in ("tee", "sed", "perl") and (name == "tee" or has_flag(args, "i", "--in-place")):
        return check_persist(plain)
    if name in ("cp", "mv", "ln", "install"):
        return check_persist(plain[-1:])
    return ALLOW


def publishes(name: str, plain: list[str]) -> bool:
    if name in ("npm", "pnpm", "yarn", "bun"):
        return plain[:1] in (["publish"], ["unpublish"]) or plain[:2] == ["npm", "publish"]
    if name in ("uv", "poetry", "cargo"):
        return plain[:1] == ["publish"]
    if name == "twine":
        return plain[:1] == ["upload"]
    if name in ("gh", "glab"):
        return plain[:2] in (["pr", "merge"], ["mr", "merge"], ["repo", "delete"], ["repo", "edit"]) \
            or plain[:1] == ["release"] and plain[1:2] not in (["list"], ["view"], ["download"], [])
    return False


def git_parts(args: list[str]) -> tuple[str, list[str], bool]:
    """Дія git, її аргументи й чи вимкнено хуки через -c core.hooksPath."""
    i, no_hooks = 0, False
    while i < len(args) and args[i].startswith("-"):
        if args[i] in ("-C", "-c", "--git-dir", "--work-tree", "--namespace"):
            no_hooks = no_hooks or args[i] == "-c" and args[i + 1:i + 2] != [] and args[i + 1].lower().startswith("core.hookspath")
            i += 1
        i += 1
    return (args[i] if i < len(args) else ""), args[i + 1:], no_hooks


def check_git(args: list[str], data: dict) -> Verdict:
    verb, rest, no_hooks = git_parts(args)
    plain = [a for a in rest if not a.startswith("-")]
    skip = no_hooks or "--no-verify" in rest or verb == "commit" and any(re.match(r"-[aeqsvpiz]*n", a) for a in rest)
    if verb == "push":
        if has_flag(rest, "f", "--force", "--force-with-lease", "--mirror") or any(a.startswith("+") for a in plain):
            return "deny", "Force-push заборонений."
        if has_flag(rest, "d", "--delete", "--prune") or any(a.startswith(":") for a in plain[1:]):
            return "ask", "Видалення гілки чи тегу на сервері."
        if "--dry-run" in rest or "-n" in rest:
            return ALLOW
        return strictest([("ask", "Команда обходить перевірки перед комітом чи пушем.") if skip else ALLOW, check_push(data)])
    if skip:
        return "ask", "Команда обходить перевірки перед комітом чи пушем."
    loses = (verb == "reset" and "--hard" in rest
             or verb == "clean" and has_flag(rest, "f", "--force") and not has_flag(rest, "n", "--dry-run")
             or verb == "checkout" and (has_flag(rest, "f", "--force") or "--" in rest or bool({".", "./", ":/"} & set(plain)))
             or verb == "switch" and has_flag(rest, "f", "--force", "--discard-changes")
             or verb == "restore" and (not has_flag(rest, "S", "--staged") or has_flag(rest, "W", "--worktree"))
             or verb == "stash" and plain[:1] in (["drop"], ["clear"])
             or verb in ("filter-branch", "filter-repo") or verb == "reflog" and plain[:1] in (["expire"], ["delete"])
             or verb == "update-ref" and has_flag(rest, "d"))
    if loses:
        return "ask", "Команда безповоротно відкидає локальні зміни або історію."
    return ALLOW


# ---------- push лише на прохання власника ----------

WORK_RE = re.compile(r"(?:^|\s)[/$](?:[\w-]+:)?(?:work|ship|steward)\b|\[\$work\]|\bпочинай роботу\b|\bпродовжуй по плану\b", re.IGNORECASE)
PUSH_RE = re.compile(r"\b(?:за|від)?пуш(?!-?(?:повід|спов|нот))\w*|\bpush\b(?![\s-]*(?:notif|повід|спов))", re.IGNORECASE)
NO_PUSH_RE = re.compile(r"\b(?:не|без|don'?t|do not|never|without|no)\s+(?:[\w']+\s+){0,2}(?:(?:за|від)?пуш|push)", re.IGNORECASE)
ABOUT_PUSH_RE = re.compile(r"^(?:а\s+)?(?:що|чому|як|навіщо|коли|чи можна|what|why|how|when)\b.*\?$", re.IGNORECASE | re.DOTALL)
MAX_PROMPT = 600  # у довгому тексті слово push зазвичай випадкове
GRANT_HOURS = 24


def grants_file() -> Path | None:
    try:
        found = subprocess.run(["git", "rev-parse", "--git-common-dir"], cwd=ROOT, capture_output=True, encoding="utf-8",
                               errors="replace", timeout=5, stdin=subprocess.DEVNULL)
    except (OSError, subprocess.SubprocessError):
        return None
    return ROOT / found.stdout.strip() / "ai-kit-push.json" if found.returncode == 0 else None


def load_grants(path: Path) -> dict:
    try:
        grants = json.loads(path.read_text(encoding="utf-8"))
        return {k: v for k, v in grants.items() if time.time() - v["at"] < GRANT_HOURS * 3600}
    except (OSError, ValueError, AttributeError, KeyError, TypeError):
        return {}


def on_prompt(data: dict) -> None:
    """Прохання діє до наступного повідомлення власника, а запуск work — до кінця сесії."""
    prompt = re.sub(r"(?s)<pasted_content\b.*?</pasted_content[^>]*>", "", str(data.get("prompt") or "")).strip()
    session, path = str(data.get("session_id") or ""), grants_file()
    # Так само сюди потрапляють звіти субагентів і повідомлення інших сесій: вони в тегах і дозволом не є.
    if not prompt or prompt.startswith("<") or not session or not path:
        return
    grants = load_grants(path)
    before = dict(grants)
    if NO_PUSH_RE.search(prompt):
        grants.pop(session, None)
    elif WORK_RE.search(prompt[:MAX_PROMPT]):
        grants[session] = {"scope": "session", "at": time.time()}
    elif grants.get(session, {}).get("scope") != "session":
        grants.pop(session, None)
        if len(prompt) <= MAX_PROMPT and PUSH_RE.search(prompt) and not ABOUT_PUSH_RE.search(prompt):
            grants[session] = {"scope": "prompt", "at": time.time()}
    if grants != before:
        temporary = path.with_name(f"{path.name}.{os.getpid()}")
        temporary.write_text(json.dumps(grants), encoding="utf-8")
        os.replace(temporary, path)


def check_push(data: dict) -> Verdict:
    if project_guard().get("push") == "allow":
        return ALLOW
    if data.get("agent_id"):
        return "deny", "Субагент не пушить: поверни результат агентові, який дав завдання."
    path = grants_file()
    if path and str(data.get("session_id") or "") in load_grants(path):
        return ALLOW
    return "ask", "Власник не просив пушити в останньому повідомленні. Щоб дозволити, досить написати «запуш»."


def has_secret(text: str) -> bool:
    return any("EXAMPLE" not in m.group().upper() for m in SECRET_RE.finditer(text))


def check_content(text: str) -> Verdict:
    if has_secret(text):
        return "ask", "У новому тексті є значення, схоже на секрет. Йому місце в .env, а не в коді."
    return "allow", ""


def check_edit(path: str) -> Verdict:
    if not path:
        return "allow", ""
    p = rel(path)
    if SECRET_FILE_RE.search(p):
        return "deny", f"Редагування файлу з секретами ({p}) заборонене."
    if re.fullmatch(r"\.claude/hooks/ai_kit_\w+\.py", p):
        return "ask", "Це hook із бази ai-kit. Зазвичай його змінюють в ai-kit, а не в проєкті."
    if p == "ai-kit.json":
        return "ask", "Тут команда перевірки й заборони проєкту. Змінює їх власник."
    if PERSIST_FILE_RE.search(p):
        return strictest([("ask", f"{p} керує дозволами агента, автозапуском або доступом."), match(project_rules("edit"), p)])
    return match(project_rules("edit"), p)


def check_read(path: str) -> Verdict:
    p = rel(path) if path else ""
    if SECRET_FILE_RE.search(p):
        return "deny", f"Читання файлу з секретами ({p}) заборонене. Використовуйте .env.example."
    return "allow", ""


def check_patch(patch: str, cwd: str) -> Verdict:
    paths = [Path(m) for m in PATCH_FILE_RE.findall(patch)]
    added = "\n".join(line[1:] for line in patch.splitlines() if line.startswith("+"))
    return strictest([check_edit(str(p if p.is_absolute() else Path(cwd or ROOT) / p)) for p in paths]
                     + [check_content(added)])


def respond(decision: str, reason: str, can_ask: bool) -> int:
    if decision == "allow":
        return 0
    if decision == "ask" and can_ask:
        print(json.dumps({"hookSpecificOutput": {
            "hookEventName": "PreToolUse",
            "permissionDecision": "ask",
            "permissionDecisionReason": reason,
        }}, ensure_ascii=False))
        return 0
    if decision == "ask":
        reason += " Codex не дає hook-у запитати підтвердження: попросіть власника виконати команду самостійно."
    print(f"ЗАБЛОКОВАНО запобіжником ai-kit: {reason}", file=sys.stderr)
    return 2


def main() -> int:
    for stream in (sys.stdin, sys.stdout, sys.stderr):
        stream.reconfigure(encoding="utf-8")
    mode = sys.argv[1] if len(sys.argv) > 1 else ""
    try:
        data = json.load(sys.stdin)
    except ValueError:
        data = {}
    if not isinstance(data, dict):
        data = {}
    tool = data.get("tool_input") or {}
    command = tool.get("command", "")
    command = " ".join(map(str, command)) if isinstance(command, list) else str(command)

    if mode == "prompt":
        on_prompt(data)
        return 0
    if mode == "bash":
        return respond(*check_shell(command, data), can_ask=True)
    if mode == "edit":
        path = str(tool.get("file_path") or tool.get("notebook_path") or "")
        edits = tool.get("edits") if isinstance(tool.get("edits"), list) else []
        parts = [tool] + [e for e in edits if isinstance(e, dict)]
        added = "\n".join(str(p.get(k) or "") for p in parts for k in ("content", "new_string", "new_source"))
        return respond(*strictest([check_edit(path), check_content(added)]), can_ask=True)
    if mode == "read":
        targets = [str(tool.get(k) or "") for k in ("file_path", "path", "glob")]
        return respond(*strictest([check_read(t) for t in targets]), can_ask=True)
    if mode == "codex-bash":
        verdicts = [check_shell(command, data)]
        if "*** Begin Patch" in command:
            verdicts.append(check_patch(command, str(data.get("cwd") or "")))
        return respond(*strictest(verdicts), can_ask=False)
    if mode == "codex-edit":
        return respond(*check_patch(command, str(data.get("cwd") or "")), can_ask=False)
    print(f"ai_kit_guard: невідомий режим {mode!r}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

#!/usr/bin/env python3
"""Запобіжник ai-kit для Claude Code і Codex. Файл бази: змінюйте його в ai-kit, а не в проєкті.

Використання (stdin — JSON від інструмента):
  bash | edit | read        Claude Code, PreToolUse
  codex-bash | codex-edit   Codex, PreToolUse (шляхи беруться з тексту патча)
  prompt                    обидва, UserPromptSubmit: чи просив власник пушити і на якому рівні запустив work

Команду оболонки розбираємо на слова, тому текст у лапках («git commit -m "про .env"») дією не вважається,
а команди всередині $(…), bash -c, eval, xargs і find -exec перевіряються як звичайні.

Claude Code: deny -> exit 2 і пояснення в stderr; ask -> JSON permissionDecision=ask.
Codex не вміє питати підтвердження, тому ask там теж блокує: дію виконує людина.

Рівень work (1–5) — «рівень N» у запуску або params.work_level в ai-kit.json. Діє до кінця сесії, не довше доби:
  1 — кожен коміт погоджує власник; 1–3 — без push і PR; 4 — push гілок і PR, але не базова гілка й не теги;
  5 — ще й базова гілка, злиття PR, а без запиту — незворотне в окремій копії (worktree) і локальній тестовій БД.
Секрети, force-push, релізи, автозапуск і власні дозволи агента не залежать від рівня.

Правила проєкту — в ai-kit.json у корені, до базових вони лише додаються, і рівень їх не послаблює:
  "guard": {
    "push": "ask",         git push лише на прохання власника; "allow" — не перевіряти
    "shell": [{"pattern": "regex", "decision": "deny|ask", "reason": "...", "match": "run"}],
             без "match" regex шукають у всьому тексті команди, з "match": "run" — лише в тому, що вона запускає
    "edit":  [{"pattern": "regex за шляхом від кореня", "decision": "deny|ask", "reason": "..."}]
  }
"""
from __future__ import annotations

import io
import json
import os
import re
import subprocess
import sys
import time
import tokenize
from dataclasses import dataclass, field
from functools import lru_cache
from pathlib import Path
from urllib.parse import urlsplit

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
SQL_GAP = r"(?:\s|/\*(?:[^*]|\*(?!/))*\*/|--[^\n]*\n)+"  # між словами SQL може стояти й коментар
# GRANT … TRUNCATE ON лише дає право і даних не видаляє.
SQL_RE = re.compile(rf"\bDROP{SQL_GAP}(?:TABLE|DATABASE|SCHEMA)\b|\bTRUNCATE(?:{SQL_GAP}(?!ON\b)(?:TABLE{SQL_GAP})?[\w\"`\[$]|[\"`\[]\w)", re.IGNORECASE)
# Ці програми шукають, показують або правлять текст: згадана в аргументах команда не запускається.
TEXT_TOOLS = NAME_ONLY | {"grep", "egrep", "fgrep", "rg", "ag", "cat", "head", "tail", "less", "wc", "diff", "sed", "awk"}
GIT_TEXT = {"grep", "log", "show", "diff", "blame"}
# Код, що сам щось запускає: тоді важать і рядки в лапках.
RUNS_RE = re.compile(r"\b(?:subprocess|system|popen|pty|spawn\w*|exec\w*|eval|runpy|import_module|__import__)\b", re.IGNORECASE)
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
    r"(?:^|/)(?:ai-kit\.json|\.claude/settings(?:\.local)?\.json|\.claude/hooks/ai_kit_\w+\.py|\.codex/(?:hooks\.json|config\.toml)|\.git/(?:hooks/.+|ai-kit-push\.json)|\.ssh/.+"
    r"|\.(?:zshrc|zprofile|zshenv|bashrc|bash_profile|profile))$")
PATCH_FILE_RE = re.compile(r"^\*\*\* (?:(?:Add|Update|Delete) File|Move to): (.+?)\s*$", re.MULTILINE)


# Назва бази, у якій немає чого берегти: app_test, tmp-1, test.db.
TEST_DB_RE = re.compile(r"(?:^|[^a-z])(?:test|tmp|temp|scratch)(?:s|ing)?(?:[^a-z]|$)", re.IGNORECASE)
LOCAL_HOSTS = {"localhost", "127.0.0.1", "::1"}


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


def project_rules(kind: str) -> list[tuple[str, str, str, bool]]:
    """Правила з ai-kit.json. Зламаний файл не вимикає базових правил, але про нього попереджаємо."""
    try:
        rules = []
        for rule in project_guard(strict=True).get(kind, []):
            re.compile(rule["pattern"])
            decision = rule.get("decision", "deny")
            rules.append((rule["pattern"], decision if decision in ("ask", "deny") else "deny",
                          rule.get("reason", "Правило проєкту."), kind == "shell" and rule.get("match") == "run"))
        return rules
    except Exception as error:
        print(f"ai_kit_guard: правила проєкту з ai-kit.json не застосовано ({error})", file=sys.stderr)
        return []


def match(rules: list[tuple[str, str, str, bool]], text: str) -> Verdict:
    runs = executed(text) if any(run for *_, run in rules) else []
    return strictest([(d, reason) for pattern, d, reason, run in rules
                      if any(re.search(pattern, t, re.IGNORECASE) for t in (runs if run else [text]))])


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
    targets: list[str] = field(default_factory=list)  # цілі rm із розкритими змінними
    folder: str | None = None                        # де запускається; None — невідомо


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


# ---------- де діє команда ----------

CONTROL = {"if", "for", "while", "until", "case", "select", "function", "{", "!"}


def trace(text: str, commands: list[Command], here: str | None) -> None:
    """Записує теку кожної команди й цілі rm. Найменший сумнів — тека невідома, а rm не тимчасовий, і hook запитає.

    Змінну розкриваємо, лише якщо її один раз і безумовно присвоєно вище в цій самій команді: S=/tmp/x; rm -rf $S/a.
    """
    known: dict[str, str] = {}
    straight = True  # ще не було дужок, умов і циклів, де присвоєння може не відбутися
    doubt = False    # cd після && міг не виконатися: теку знаємо лише до кінця цього ланцюжка
    if re.search(r"\bGIT_(?:DIR|WORK_TREE)\b", text):
        here = None
    for item in commands:
        first, words, mark = item.words[0] if item.words else "", strip_prefixes(item.words), item.before.strip(";\n")
        straight = straight and "(" not in item.before and first not in CONTROL
        if doubt and mark != "&&":
            here, doubt = None, False
        item.folder = here if words == item.words else None
        name = words[0] if words else ""
        if name in ("source", ".", "eval", "pushd", "popd"):
            known.clear()
            here = None
        elif name == "cd":
            here, doubt = after_cd(item, known, here) if straight and words == item.words else None, mark == "&&"
        elif first == "rm":
            item.targets = [expand(w, known) for w in item.words[1:] if not w.startswith("-")]
            item.temp = bool(item.targets) and all(map(in_temp, item.targets))
        elif straight and set(item.before) <= {";", "\n"} and item.after in ("", ";", "\n", "&&"):
            pairs = [re.fullmatch(r"([A-Za-z_]\w*)=(/[^\s$`*?\[{]*)", w) for w in item.words]
            for key, value in (p.groups() for p in pairs if p and all(pairs)):
                if len(re.findall(rf"(?<![\w$])(?<!\$\{{){key}(?!\w)", text)) == 1:
                    known[key] = value


def after_cd(item: Command, known: dict[str, str], here: str | None) -> str | None:
    target = expand(item.words[1], known) if len(item.words) == 2 else ""
    if item.before.strip(";\n") not in ("", "&&") or item.after not in ("", ";", "\n", "&&") or re.search(r"[$`{*?\[~]|^-|^$", target):
        return None
    if not target.startswith("/") and not here:
        return None
    path = os.path.join(here or "/", target)
    return os.path.realpath(path) if os.path.isdir(path) else None


def expand(word: str, known: dict[str, str]) -> str:
    """Невідома змінна лишає «$», і далі такий шлях вважається незрозумілим."""
    return re.sub(r"\$(?:\{(\w+)\}|(\w+))", lambda m: known.get(m[1] or m[2], "$"), word)


def locate(path: str) -> tuple[str, str] | None:
    """Справжній шлях цілі rm і те, що вона зачепить: для шаблону — вся тека. None — без запуску не зрозуміти."""
    parent, _, last = path.rstrip("/").rpartition("/")
    # Шаблон — лише в кінці й без «/» після нього: інакше він може пройти крізь посилання назовні.
    if not path.startswith("/") or re.search(r"[$`{]", path) or re.search(r"[*?\[]", parent) or last in (".", "..") \
            or re.search(r"[*?\[]", last) and path.endswith("/"):
        return None
    folder = os.path.realpath(parent or "/")
    pattern = bool(re.search(r"[*?\[]", last))
    real = f"{folder}/{last}" if pattern else os.path.realpath(f"{folder}/{last}")
    return real, folder if pattern else real


def in_temp(path: str) -> bool:
    found, root = locate(path), os.path.realpath(ROOT)
    if not found or (found[0] + "/").startswith(root + "/") or (root + "/").startswith(found[1] + "/"):
        return False  # сам проєкт теж може лежати в /tmp
    return bool(TEMP_RE.fullmatch(found[0]))


@lru_cache(maxsize=None)
def git_lines(folder: str, *args: str) -> tuple[str, ...]:
    try:
        found = subprocess.run(["git", *args], cwd=folder, capture_output=True, encoding="utf-8", errors="replace",
                               timeout=5, stdin=subprocess.DEVNULL)
    except (OSError, subprocess.SubprocessError):
        return ()
    return tuple(found.stdout.splitlines()) if found.returncode == 0 else ()


def copy_root(folder: str | None) -> str:
    """Корінь окремої копії (git worktree) цього репозиторію, де лежить тека. В основній теці й чужому репозиторії — «»."""
    state = grants_file()
    lines = git_lines(folder, "rev-parse", "--path-format=absolute", "--git-dir", "--git-common-dir", "--show-toplevel") if folder else ()
    if not state or len(lines) != 3 or os.path.realpath(lines[0]) == os.path.realpath(lines[1]) \
            or os.path.realpath(lines[1]) != os.path.realpath(state.parent):
        return ""
    return os.path.realpath(lines[2])


def in_copy(target: str, folder: str | None) -> bool:
    """Чи лежить ціль rm усередині окремої копії, а не є нею самою, її .git чи налаштуваннями агента."""
    if target.startswith("~") or not target.startswith("/") and not folder:
        return False
    found = locate(os.path.join(folder or "/", target))
    if not found:
        return False
    real, wiped = found
    nearest = os.path.dirname(real)
    while not os.path.isdir(nearest):
        nearest = os.path.dirname(nearest)
    root = copy_root(nearest)
    if not root or not real.startswith(root + "/") or wiped == root and os.path.basename(real).startswith("."):
        return False
    return real[len(root) + 1:].split("/")[0] not in (".git", ".claude", ".codex")


# ---------- що команда справді запускає ----------

def is_script(name: str) -> bool:
    return name in SCRIPTS or bool(re.fullmatch(r"python3?\.\d+", name))


def code_text(name: str, code: str) -> str:
    """Код Python без рядків у лапках і коментарів, якщо він нічого не запускає. Не розібрали — увесь код."""
    if not name.startswith("python"):
        return code
    starts = [0]
    for line in code.splitlines(keepends=True):
        starts.append(starts[-1] + len(line))
    skipped = {tokenize.STRING, tokenize.COMMENT, getattr(tokenize, "FSTRING_MIDDLE", tokenize.STRING)}
    bare = code
    try:
        for token in reversed(list(tokenize.generate_tokens(io.StringIO(code).readline))):
            if token.type in skipped:
                start, stop = (starts[row - 1] + column for row, column in (token.start, token.end))
                bare = bare[:start] + " " + bare[stop:]
    except (tokenize.TokenError, SyntaxError, IndexError):
        return code
    return code if RUNS_RE.search(bare) else bare


def executed(text: str, depth: int = 0) -> list[str]:
    """Кожна команда окремим рядком, без шаблонів пошуку, повідомлень комітів і тексту, який лише записують у файл."""
    if depth > 6:
        return [text]
    found, pipeline = [], []
    for item in parse(text):
        pipeline = [*pipeline, item] if item.piped else [item]
        for body in item.inner:
            found += executed(body, depth + 1)
        words = strip_prefixes(item.words)
        name = program(words[0]) if words else ""
        if name in TEXT_TOOLS or name == "git" and git_parts(words[1:])[0] in GIT_TEXT:
            continue
        line, runner, script = [], "", False
        for i, word in enumerate(item.words):
            before = item.words[i - 1] if i else ""
            if name == "git" and re.fullmatch(r"-[a-z]*m|--message", before) or name == "git" and word.startswith("--message="):
                continue
            if runner in SHELLS and re.fullmatch(r"-[a-z]*c[a-z]*", before):
                found += executed(word, depth + 1)
                script = True
            elif is_script(runner) and re.fullmatch(r"-[a-zA-Z]*[cerp]|--eval|--print", before):
                line.append(code_text(runner, word))
                script = True
            else:
                line.append(word)
                script = script or bool(runner) and not word.startswith("-")
            if not runner and (program(word) in SHELLS or is_script(program(word))):
                runner = program(word)
        if runner in SHELLS:
            found += executed(item.stdin, depth + 1)
        elif runner:
            line.append(code_text(runner, item.stdin))
        elif any(program(w) in SQL_CLIENTS for w in item.words):
            line.append(item.stdin)
        if runner and not script or "xargs" in item.words:  # команду передали через конвеєр
            line += [part for i in pipeline[:-1] for part in (*i.words, i.stdin)]
        found.append(" ".join(" ".join(line).split()))
    return found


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
        trace(text, commands, data.get("cwd"))
    for item in commands:
        pipeline = [*pipeline, item] if item.piped else [item]
        inside = {**data, "cwd": item.folder}
        found += [check_text(body, inside, depth + 1) for body in item.inner]
        found += [check_redirect(item), check_words(item.words, item, inside, depth), check_pipeline(pipeline, data)]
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


def check_pipeline(items: list[Command], data: dict) -> Verdict:
    """Правила, яким потрібен увесь конвеєр, а не одна його команда."""
    words = strip_prefixes(items[-1].words)
    name = program(words[0]) if words else ""
    if name in SHELLS | SCRIPTS and all(w == "-" or w in ("-s", "-x", "-e") for w in words[1:]) and any(map(fetches, items[:-1])):
        return "ask", FETCHED
    if any(program(w) in SQL_CLIENTS for w in items[-1].words):
        sql = "\n".join(" ".join(i.words) + "\n" + i.stdin for i in items)
        if SQL_RE.search(sql) and not (not data.get("remote") and work_level(data) == 5 and in_test_db(items[-1], sql)):
            return "ask", "Руйнівна SQL-команда. Підтвердіть, що це локальна БД."
    return ALLOW


def in_test_db(item: Command, sql: str) -> bool:
    """Чи точно SQL іде в локальну тестову БД: адреса localhost, docker exec або файл sqlite, і «test» у назві."""
    words = strip_prefixes(item.words)
    at = next((i for i, w in enumerate(words) if program(w) in ("psql", "mysql", "mariadb", "sqlite3")), len(words))
    before, args = words[:at], words[at + 1:]
    inside = bool(before) and program(before[0]) in ("docker", "docker-compose", "podman") and "exec" in before \
        and not has_flag(before, "", "-H", "-c", "--host", "--context")
    if at == len(words) or before and not inside or re.search(r"\$|\\c|\bUSE\s|(?<!-)\b(?:host\w*|service)=", sql, re.IGNORECASE) \
            or any(not re.match(r"(?:PGPASSWORD|MYSQL_PWD)=", w) for w in item.words[:len(item.words) - len(words)]):
        return False
    urls = [urlsplit(w.partition("=")[2] if w.startswith("--") else w) for w in args if re.match(r"(?:--\w+=)?\w+://", w)]
    hosts = flag_values(args, "-h", "--host") + [u.hostname or "" for u in urls]
    names = [n for n in flag_values(args, "-d", "-D", "--dbname", "--database") if "://" not in n] + [u.path.strip("/") for u in urls]
    if program(words[at]) == "sqlite3":
        names = [a for a in args if not a.startswith("-")][:1]
    elif not (all(h in LOCAL_HOSTS for h in hosts) if hosts else inside):
        return False
    dropped = re.findall(r"\bDROP\s+DATABASE\s+(?:IF\s+EXISTS\s+)?[\"`]?([\w-]+)", sql, re.IGNORECASE)
    names = dropped if len(dropped) == len(SQL_RE.findall(sql)) else names + dropped
    return bool(names) and all(TEST_DB_RE.search(n.rpartition("/")[2]) for n in names)


def flag_values(args: list[str], *names: str) -> list[str]:
    """Значення прапорця: -h x, -hx, --host x, --host=x."""
    found = []
    for i, arg in enumerate(args):
        if arg in names:
            found += args[i + 1:i + 2] or [""]
        else:
            found += [arg[len(n):].removeprefix("=") for n in names if arg.startswith(n + "=" if n.startswith("--") else n)]
    return found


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
    elif is_script(name):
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
        if name == "uv" and "-" in args:
            found.append(check_words(["python3"], Command(stdin=item.stdin), data, depth + 1))  # uv run - <<E
        for i, arg in enumerate(args):
            if is_script(program(arg)):  # без break: python може бути й назвою контейнера
                found.append(check_words(args[i:], Command(stdin=item.stdin), data, depth + 1))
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
        return check_git(args, data, item)
    if name == "rm" and has_flag(args, "rR", "--recursive"):
        if any(ROOT_TARGET_RE.fullmatch(a) and a for a in plain):
            return "deny", "Рекурсивне видалення кореня, домашньої чи поточної теки заборонене."
        if item.temp or item.targets and work_level(data) == 5 and all(in_copy(t, item.folder) for t in item.targets):
            return ALLOW
        return "ask", "Рекурсивне видалення файлів."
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
    if any(program(w) == "ai_kit.py" for w in (name, *args)) and {"init", "update"} & set(plain) and "--dry-run" not in args:
        return "ask", "Зміна набору правил і рівня агента: таке підтверджує власник."
    if name in ("gh", "glab") and plain[:2] in (["pr", "create"], ["mr", "create"]) and work_level(data):
        return check_push(data)
    if name in ("gh", "glab") and plain[:2] in (["pr", "merge"], ["mr", "merge"]) and "--admin" not in args \
            and work_level(data) == 5 and not data.get("agent_id"):
        return ALLOW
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


def git_folder(args: list[str], folder: str | None) -> str | None:
    """Тека, у якій діє git: враховує -C, а з іншими загальними параметрами вважаємо її невідомою."""
    i = 0
    while i < len(args) and args[i].startswith("-"):
        if args[i] == "-C" and i + 1 < len(args) and (folder or args[i + 1].startswith("/")):
            folder = os.path.join(folder or "/", args[i + 1])
            i += 2
        elif args[i] in ("--no-pager", "-P"):
            i += 1
        else:
            return None
    return folder


def check_git(args: list[str], data: dict, item: Command) -> Verdict:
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
        return strictest([("ask", "Команда обходить перевірки перед комітом чи пушем.") if skip else ALLOW,
                          check_push(data, rest, git_folder(args, item.folder))])
    if skip:
        return "ask", "Команда обходить перевірки перед комітом чи пушем."
    # Codex не вміє питати, тож там згоду на коміт власник дає в розмові.
    if verb == "commit" and "--dry-run" not in rest and not data.get("codex") and work_level(data) == 1:
        return ("deny", "На рівні 1 субагент не комітить: лиши зміни в робочій теці й поверни результат.") if data.get("agent_id") \
            else ("ask", "Рівень 1: кожен коміт погоджує власник.")
    resets = (verb == "reset" and "--hard" in rest
             or verb == "clean" and has_flag(rest, "f", "--force") and not has_flag(rest, "n", "--dry-run")
             or verb == "checkout" and (has_flag(rest, "f", "--force") or "--" in rest or bool({".", "./", ":/"} & set(plain)))
             or verb == "switch" and has_flag(rest, "f", "--force", "--discard-changes")
             or verb == "restore" and (not has_flag(rest, "S", "--staged") or has_flag(rest, "W", "--worktree")))
    if resets and work_level(data) == 5 and copy_root(git_folder(args, item.folder)):
        return ALLOW
    # Сховане, історія й гілки спільні для всіх копій, тому ці команди питають на кожному рівні.
    loses = (resets or verb == "stash" and plain[:1] in (["drop"], ["clear"])
             or verb in ("filter-branch", "filter-repo") or verb == "reflog" and plain[:1] in (["expire"], ["delete"])
             or verb == "update-ref" and has_flag(rest, "d"))
    if loses:
        return "ask", "Команда безповоротно відкидає локальні зміни або історію."
    return ALLOW


# ---------- push на прохання власника і рівень work ----------

WORK_RE = re.compile(r"(?:^|\s)[/$](?:[\w-]+:)?(?:(?P<work>work)|ship|steward)\b|(?P<other>\[\$work\]|\bпочинай роботу\b|\bпродовжуй по плану\b)", re.IGNORECASE)
LEVEL_RE = re.compile(r"\b(?:рів(?:ень|ня|ні|нем)|level)\s*[:=]?\s*([1-5])(?![\w-]|\.\d)", re.IGNORECASE)
PUSH_RE = re.compile(r"\b(?:за|від)?пуш(?!-?(?:повід|спов|нот))\w*|\bpush\b(?![\s-]*(?:notif|повід|спов))", re.IGNORECASE)
NO_PUSH_RE = re.compile(r"\b(?:не|без|don'?t|do not|never|without|no)\s+(?:[\w']+\s+){0,2}(?:(?:за|від)?пуш|push)", re.IGNORECASE)
ABOUT_PUSH_RE = re.compile(r"^(?:а\s+)?(?:що|чому|як|навіщо|коли|чи можна|what|why|how|when)\b.*\?$", re.IGNORECASE | re.DOTALL)
MAX_PROMPT = 600  # у довгому тексті слово push зазвичай випадкове
GRANT_HOURS = 24
DEFAULT_LEVEL = 2


def grants_file() -> Path | None:
    found = git_lines(str(ROOT), "rev-parse", "--git-common-dir")
    return ROOT / found[0].strip() / "ai-kit-push.json" if found else None


def load_grants(path: Path) -> dict:
    """Сесія -> at; session — push відкрито до кінця сесії; prompt — до наступного повідомлення; level і base — для work."""
    try:
        grants = json.loads(path.read_text(encoding="utf-8"))
        return {k: v for k, v in grants.items() if time.time() - v["at"] < GRANT_HOURS * 3600}
    except (OSError, ValueError, AttributeError, KeyError, TypeError):
        return {}


def session_state(data: dict) -> dict:
    path = grants_file()
    return load_grants(path).get(str(data.get("session_id") or ""), {}) if path else {}


def work_level(data: dict) -> int | None:
    """Рівень, на якому власник запустив work у цій сесії. None — work не запущено або проєкт рівнів не має."""
    return session_state(data).get("level")


def project_level() -> int | None:
    """Типовий рівень проєкту. Зіпсоване значення свободи не додає."""
    try:
        value = json.loads((ROOT / "ai-kit.json").read_text(encoding="utf-8-sig")).get("params", {}).get("work_level")
    except FileNotFoundError:
        return None
    except (OSError, ValueError, AttributeError):
        return DEFAULT_LEVEL
    return None if value is None else int(value) if str(value) in ("1", "2", "3", "4", "5") else DEFAULT_LEVEL


def started_level(prompt: str) -> int | None:
    """«Що буде, якщо /work рівень 5?» рівня не піднімає: для цього повідомлення має починатися з команди."""
    default, named = project_level(), [int(n) for n in LEVEL_RE.findall(prompt)]
    if not named:
        return default
    return min(named if WORK_RE.match(prompt) else [*named, default or DEFAULT_LEVEL])


def on_prompt(data: dict) -> None:
    """Прохання діє до наступного повідомлення власника, а запуск work — до кінця сесії."""
    prompt = re.sub(r"(?s)<pasted_content\b.*?</pasted_content[^>]*>", "", str(data.get("prompt") or "")).strip()
    session, path = str(data.get("session_id") or ""), grants_file()
    # Так само сюди потрапляють звіти субагентів і повідомлення інших сесій: вони в тегах і дозволом не є.
    if not prompt or prompt.startswith("<") or not session or not path:
        return
    grants = load_grants(path)
    before, state = dict(grants), dict(grants.get(session, {}))
    start = WORK_RE.search(prompt[:MAX_PROMPT])
    if start:
        state = {"session": True}
        level = started_level(prompt[:MAX_PROMPT]) if start["work"] or start["other"] else None
        if level:
            state = {"session": level >= 4, "level": level}
            if level == 4:  # власник запускає work з базової гілки: у неї на цьому рівні зливає він сам
                state["base"] = "".join(git_lines(str(ROOT), "symbolic-ref", "--short", "HEAD"))
            print(f"ai-kit: рівень work у цій сесії — {level}. Його задав власник; hook діє за ним.")
    if start or not (state.get("session") or state.get("level")):
        state["at"] = time.time()
    refused = bool(NO_PUSH_RE.search(prompt))
    state["session"] = bool(state.get("session")) and not refused
    state["prompt"] = not refused and len(prompt) <= MAX_PROMPT and bool(PUSH_RE.search(prompt)) and not ABOUT_PUSH_RE.search(prompt)
    if state["session"] or state["prompt"] or state.get("level"):
        grants[session] = state
    else:
        grants.pop(session, None)
    if grants != before:
        temporary = path.with_name(f"{path.name}.{os.getpid()}")
        temporary.write_text(json.dumps(grants), encoding="utf-8")
        os.replace(temporary, path)


def check_push(data: dict, args: list[str] | None = None, folder: str | None = None) -> Verdict:
    """args — аргументи git push; None — створення PR."""
    if project_guard().get("push") == "allow":
        return ALLOW
    if data.get("agent_id"):
        return "deny", "Субагент не пушить: поверни результат агентові, який дав завдання."
    state = session_state(data)
    level = state.get("level")
    if state.get("prompt"):
        return ALLOW
    if state.get("session"):
        if level and args and pushes_tags(args):
            return "ask", "Теги й багато гілок разом пушить лише власник."
        if level == 4 and args is not None and pushes_base(args, folder, state.get("base", "")):
            return "ask", "На рівні 4 у базову гілку зливає власник: запуште гілку задачі й відкрийте PR."
        return ALLOW
    if level and level < 4:
        return "ask", f"На рівні {level} готова робота лишається в локальній гілці. Щоб дозволити, досить написати «запуш»."
    return "ask", "Власник не просив пушити в останньому повідомленні. Щоб дозволити, досить написати «запуш»."


def pushes_tags(args: list[str]) -> bool:
    refs = [a for a in args if not a.startswith("-")][1:]
    return has_flag(args, "", "--tags", "--follow-tags", "--all", "--branches") or "tag" in refs \
        or any("refs/tags/" in r or "*" in r or git_lines(str(ROOT), "rev-parse", "-q", "--verify", f"refs/tags/{r.partition(':')[0]}") for r in refs)


def pushes_base(args: list[str], folder: str | None, base: str) -> bool:
    """Чи йде push у базову гілку. Не вдалося дізнатися гілку — вважаємо, що так."""
    current = "".join(git_lines(folder, "symbolic-ref", "--short", "HEAD")) if folder else ""
    refs = [a for a in args if not a.startswith("-")][1:] or ["HEAD"]
    targets = {r.rpartition(":")[2].removeprefix("refs/heads/") for r in refs}
    targets = {current if t in ("HEAD", "@") else t for t in targets}
    default = "".join(git_lines(str(ROOT), "symbolic-ref", "--short", "refs/remotes/origin/HEAD")).removeprefix("origin/")
    return bool(targets & {"", "main", "master", base, default}) or any("$" in t or "`" in t for t in targets)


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

    folder = str(data.get("cwd") or "")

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
        data = {**data, "codex": True, "cwd": None}  # чи запустить Codex команду саме в cwd, звідси не видно
        verdicts = [check_shell(command, data)]
        if "*** Begin Patch" in command:
            verdicts.append(check_patch(command, folder))
        return respond(*strictest(verdicts), can_ask=False)
    if mode == "codex-edit":
        return respond(*check_patch(command, folder), can_ask=False)
    print(f"ai_kit_guard: невідомий режим {mode!r}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

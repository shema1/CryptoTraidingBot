# Налаштування AI-інструментів (Claude Code, Codex, Cursor)

## Що де лежить

| Що | Claude Code | Codex | Cursor | Джерело істини |
|---|---|---|---|---|
| Головні інструкції та інваріанти | `CLAUDE.md` (імпортує `AGENTS.md`) | `AGENTS.md` | `AGENTS.md` + `.cursor/rules/00-project.mdc` | `AGENTS.md` |
| Правила за областями коду | `.claude/rules/*.md` (поле `paths`) | автоматично не підвантажує: `AGENTS.md` велить читати потрібні `.claude/rules/*.md` | `.cursor/rules/*.mdc` (поле `globs`) | `.claude/rules/` → генерується скриптом |
| Skills (покрокові процедури) | `.claude/skills/*/SKILL.md` | `.agents/skills/<n>` — симлінки на `.claude/skills/<n>` | ті самі файли (Cursor читає `.claude/skills/`) | `.claude/skills/` |
| Субагенти-рев'юери | `.claude/agents/*.md` | `.codex/agents/*.toml` (генерується скриптом) | — (використовуйте `/safety-check` у Claude Code) | `.claude/agents/` |
| Запобіжники (hooks) | `.claude/settings.json` → `.claude/hooks/guard.py` | `.codex/hooks.json` → той самий `guard.py` | `.cursor/hooks.json` → той самий `guard.py` | `.claude/hooks/` |
| MCP-сервери | `.mcp.json` | `.codex/config.toml` | `.cursor/mcp.json` | усі три файли (синтаксис змінних різний) |
| Що не передавати в AI | `permissions.deny` + hooks | hooks | `.cursorignore` + hooks | — |
| План робіт і вибір моделі | `docs/ai/TASKS.md` | `docs/ai/TASKS.md` | `docs/ai/TASKS.md` | `docs/ai/TASKS.md` (індекс і статуси), `docs/ai/tasks/` (картки), `docs/ai/TASK_RULES.md` |

Згенеровані копії (`.cursor/rules/`, `.codex/agents/`, симлінки `.agents/skills/`) вручну не редагуються:
змініть джерело в `.claude/` і запустіть `python3 scripts/sync_ai_rules.py`. Hook після редагування й сам
перегенеровує їх, а pre-commit перевіряє актуальність (`--check`).

## Skills
| Skill | Коли |
|---|---|
| `order-state-machine` | машина станів ордера, `SUBMISSION_UNKNOWN`, fills |
| `risk-engine-change` | Risk Engine, sizing, захист позицій |
| `exchange-adapter` | `ExchangeAdapter`, Bybit (live / demo / testnet), rate limiter, WS |
| `ml-pipeline` | фічі, таргет, бектест, валідація |
| `db-migration` | схема БД, Alembic, TimescaleDB |
| `field-help` | підказки в UI |
| `chaos-scenario` | chaos-тести |
| `/safety-check` | вручну перед комітом: тести + незалежне рев'ю |
| `/next-task` | вручну: взяти задачу з `TASKS.md` з перевіркою моделі |
| `/linear-inbox` | вручну: розібрати вхідну скриньку Linear і перенести пункти в `TASKS.md` (розділ «Linear: вхідна скринька») |

## Субагенти
| Агент | Модель | Роль |
|---|---|---|
| `trading-safety-reviewer` | Opus 5.5, xhigh | рев'ю торгового ядра, ризику, захисту, безпеки (лише читання) |
| `ml-leakage-auditor` | Opus 5.5, xhigh | пошук look-ahead і витоку даних (лише читання) |
| `test-engineer` | Opus 5.5, high | тести до реалізації (не змінює продакшн-код) |

Fable недоступна на тарифі власника (2026-11-17), тому `trading-safety-reviewer` працює на `opus`. Якщо доступ з'явиться, поверніть `model: fable` у `.claude/agents/trading-safety-reviewer.md` і R3-рекомендації в `docs/ai/TASK_RULES.md` (таблиця), картках і `TASKS.md` та `next-task`.

## Задачі: індекс і картки

План росте, тож обсяг, який читає агент, має залежати від кількості **активних** задач, а не від усієї історії. `docs/ai/TASKS.md` — лише індекс: зведена таблиця й по задачі заголовок зі статусом, рядок «Ризик» і посилання на картку. Опис задачі — картка `docs/ai/tasks/<ID>.md`. Правила вибору моделі й блоків — `docs/ai/TASK_RULES.md`, питання власнику без цільової задачі — `docs/ai/OWNER_QUESTIONS.md`.

- **Знання — у постійному місці, примітки задачі — тимчасові.** Потрібне після закриття переноситься в тій самій задачі: рішення → `docs/decisions/`, поведінка коду → `README.md` модуля, процедура → runbook, висновок дослідження → звіт або рішення.
- **Картка має дві частини.** *Жива* (до `## Журнал`): «Зробити», «Готово, коли», «Поточний стан», «Наступний крок», за потреби «Передано з попередніх задач» і «Відкриті питання»; її переписують. *Журнал*: рев'ю, виправлення, результати перевірок, історія частин; лише дописується, для продовження роботи не читається.
- **Статус — лише в `TASKS.md`,** однаковий у таблиці й заголовку задачі.
- **Задачі скінченні:** «Готово, коли» досяжне; нова ітерація дослідницької програми — окрема задача.
- **Бюджети** (жива частина — 40 рядків і 8 КБ, `TASKS.md` — 60 КБ) — сигнал прибрати, а не обрізати. Перевіряє `python3 scripts/check_tasks.py` (pre-commit і тест).

### Як створити задачу
1. Рядок у зведеній таблиці (розділ 2 `TASKS.md`): №, `ID`, назва, статус `[ ]`, ризик, модель / effort, залежності.
2. Під заголовком етапу:
   ```markdown
   #### T<ID> · <Назва> `[ ]`
   - **Ризик:** R1 · **Модель:** Sonnet 5.5 (`sonnet`, `high`) · **ТЗ:** §… (або «—»)
   - **Картка:** [`docs/ai/tasks/T<ID>.md`](tasks/T<ID>.md)
   ```
3. Картка за шаблоном `docs/ai/tasks/_template.md`.

### Що оновлювати після сесії
1. Переписати в картці «Поточний стан», «Наступний крок», «Відкриті питання».
2. Дописати в журнал `- **Примітки (YYYY-MM-DD[, частина k/n]):** …`.
3. Оновити статус у `TASKS.md`. Задача `[x]` не має відкритих питань.
4. Вимоги до інших задач — у «Передано з попередніх задач» їхніх карток, питання без цільової задачі — в `OWNER_QUESTIONS.md`.
5. `python3 scripts/check_tasks.py`. Коли всі задачі етапу `[x]`, `python3 scripts/migrate_tasks.py` згортає етап в індексі.

## Реалізація в Cursor, рев'ю в Claude Code
Етап 5 (з 2026-11-27): код пише Cursor, кожну частину до push перевіряє Claude Code — порядок, розбиття, промпт і
правила рев'ю в `docs/ai/cursor-handoff-T5.md`; вердикти — `docs/ai/reviews/T<ID>-<k>.md`.
Задачі T6.3–T6.8 (веб-інтерфейс, R0/R1) так само пише Cursor (модель — Grok 4.7), рев'ю — Claude Code: відмінності,
розбиття й промпт — `docs/ai/cursor-handoff-T6.md`.

## Економія контексту
- **Самостійні задачі й блоки.** Більшість задач виконується по одній. Зв'язані R3-задачі об'єднано в блоки: Б1 — T3.5, T4.1–T4.6; Б2 — T5.1–T5.4. Для блоку спершу робиться накидка (T4.0, T5.0): архітектурний документ `docs/architecture/b*.md` без коду. Задачі блоку залежать від неї, тому `/next-task` запропонує її першою. Критерії й зміст накидки — `docs/ai/TASK_RULES.md`.
- **Опис задач** лежить у картках, а не в `TASKS.md` (розділ «Задачі: індекс і картки»).
- **Правила `.claude/rules/` — лише інваріанти,** бо підвантажуються автоматично на кожен зачеплений файл. Як інваріант реалізовано (функції, коди відмов, поля журналу) — у README модуля, на розділ якого правило посилається. Правило охоплює лише ті шляхи, де воно потрібне: `ml-pipeline.md` — `app/ml/` і `models/`, `data-jobs.md` — `app/data/` і `app/jobs/` (до 2026-12-12 одне правило на 34 КБ вантажилось на всі три теки).
- **TASKS.md і AppInfo.md агенти читають точково,** але потрібні частини — повністю: жива частина картки, розділи ТЗ. Правила — `AGENTS.md`, розділ «Економія контексту», і skill `next-task`.
- **`/clear` і `/compact`** агент виконати не може, але підказує, коли вони безпечні: після коміту задачі — `/clear` або нова сесія. Кожна частина великої задачі (k/n) йде в новій сесії, а стан передається живою частиною картки й приміткою `частина k/n` у її журналі. `/compact` із фокусом — лише якщо користувач хоче лишитися в сесії. Причина в тому, що кожен виклик моделі перечитує весь контекст: на T4.2/T4.3 це дає 36–51% економії без втрати якості. Автоматичне стиснення Claude Code вбудоване й працює саме.
- **Hook `SessionStart`** (`.claude/hooks/session_context.py`, на старті, після `/clear` і після стиснення) додає в контекст задачі `[~]`/`[!]` з «Наступним кроком» і позначкою питань із карток, `git status` і 5 останніх комітів.

## Hooks: що блокується
- **Заборонено:** читати/редагувати `.env*` (крім `.env.example`), використовувати `BYBIT_LIVE_API_KEY/SECRET` у командах, ключі `*.pem/*.key`; запуск з `TRADING_MODE=live` / `BYBIT_TESTNET=false`; `--force-takeover`; `docker compose down -v`, видалення volume; `rm -rf` кореня, `models/`, `migrations/`; force-push; редагування закомічених міграцій, артефактів у `models/`, згенерованих `.cursor/rules/*.mdc` і `.codex/agents/*.toml`.
- **Не блокується:** звернення до mainnet-адрес Bybit (`api.bybit.com`, `stream.bybit.com`, `api.bytick.com`) — правило знято 2026-10-30 на вимогу власника. Live-ключі та режим `live` лишаються заблокованими (пункт вище).
- **З підтвердженням:** `DROP/TRUNCATE`, `alembic downgrade`, `git reset --hard`, інший `rm -r`, `pip install` поза lock-файлом, зміна `AppInfo.md`.
- **Після редагування `.py`:** `ruff format` + `ruff check`; проблеми повертаються агенту для виправлення.
- **Після редагування `.claude/rules/`, `.claude/agents/`, `.claude/skills/`:** автоматично перегенеровуються правила Cursor, субагенти й симлінки скілів Codex.
- **Codex — відмінності.** Codex редагує файли через `apply_patch`, тому `guard.py codex-edit` бере шляхи з заголовків патча (`*** Add/Update/Delete File:`, `*** Move to:`). Патч усередині shell-команди перевіряє `codex-bash`. Окремого інструмента читання в Codex немає, файли читаються через shell, тож секрети (`.env*`, `*.pem/*.key/*.p12/*.pfx`) захищають правила для shell-команд. Запитати підтвердження hook у Codex не може, тому все зі списку «з підтвердженням» у Codex **блокується**: таку дію (зміна `AppInfo.md`, `git reset --hard`, `rm -r`…) виконує людина сама. Субагенти Codex на відміну від Claude Code не мають заборони Edit на рівні інструментів: рев'юер не редагує файли лише за інструкцією.
- **На старті сесії, після `/clear` і після стиснення контексту (`session_context.py`):** агент отримує список задач у роботі, `git status` і останні коміти (без секретів).
- **Перед завершенням відповіді (Claude Code і Codex, `docs_sync_check.py`):** якщо в git змінено код, але не змінено жодного документа, агент отримує нагадування і мусить оновити документацію або пояснити, чому вона не зачеплена (правило `documentation.md`). Працює після `git init` (задача T0.1). У Cursor це правило діє через `.cursor/rules/documentation.mdc` (завжди активне).

## Встановлення (один раз)

0. Якщо в корені є тека `ai-setup/` — з кореня проєкту виконайте `bash ai-setup/install.sh`. Скрипт розгорне `.claude/` і `.mcp.json`, перевірить запобіжники й видалить `ai-setup/`.
1. Потрібні: `python3`, [uv](https://docs.astral.sh/uv/) (для `uvx postgres-mcp`), Node.js (для `npx`), Docker.
2. Змінна `MCP_DATABASE_URI` для MCP `postgres-readonly`. Її читає не `.env`, а оточення, з яким стартує Claude Code / Cursor, тож вона задається в профілі shell. Read-only роль `ctb_readonly` створює `docker compose up` при першій ініціалізації БД; пароль — `POSTGRES_READONLY_PASSWORD` з `.env` (пароль власника `ctb` сюди не кладіть). Один раз, з кореня проєкту — команда переносить пароль з `.env` у `~/.zshenv`, не показуючи його на екрані:
   ```bash
   echo "export MCP_DATABASE_URI='postgresql://ctb_readonly:$(grep '^POSTGRES_READONLY_PASSWORD=' .env | cut -d= -f2-)@127.0.0.1:5432/ctb'" >> ~/.zshenv
   ```
   - `~/.zshenv` читає будь-який zsh, а не лише інтерактивний термінал (`~/.zshrc`). Bash у WSL2 — `~/.bashrc`. Нативна Ubuntu з десктопним застосунком Claude — `~/.profile` (його читає графічний сеанс при вході; після запису вийдіть із системи й увійдіть знову).
   - Змінювали `POSTGRES_PORT` або `POSTGRES_DB` — виправте `5432` / `ctb` у рядку. Пароль із команди `secrets.token_urlsafe` (getting-started, крок 2) кодувати не треба; символи `@ : / # ?` у паролі пишуться як `%XX`.
   - Змінна підхоплюється лише при старті: повністю перезапустіть застосунок Claude / Cursor або термінал, з якого запускаєте `claude`.

   Поки БД не запущена (`docker compose up -d`), сервер `postgres-readonly` не підключиться — це нормально. Після запуску БД перепідключіть MCP (`/mcp` у терміналі) або почніть нову сесію. Сервер не підключається й при запущеній БД — у новому терміналі `[ -n "$MCP_DATABASE_URI" ] && echo set` має вивести `set`; інакше змінна не потрапила в профіль.
3. **Claude Code:** відкрийте теку проєкту, запустіть `claude`, підтвердіть довіру проєкту та MCP-сервери з `.mcp.json`. Перевірка: `/mcp` (сервери), `/agents` (3 субагенти), `/hooks` (hooks), `/memory` (CLAUDE.md і rules).
4. **Cursor:** Settings → MCP — увімкніть сервери з `.cursor/mcp.json`; Settings → Rules — мають бути видні правила з `.cursor/rules` і `AGENTS.md`; Settings → Hooks — перевірте, що `.cursor/hooks.json` підхоплено (за потреби перезапустіть Cursor). Skills Cursor знайде в `.claude/skills/`.
5. **Codex:** відкрийте теку проєкту й позначте проєкт довіреним: hooks і MCP із `.codex/` Codex бере лише з довірених проєктів. Hooks запускаються через `$SHELL -lc` у робочій теці сесії й знаходять скрипти через `git rev-parse --show-toplevel`, тому працюють з будь-якої підтеки й копії репозиторію. Скіли — симлінки в `.agents/skills/`; на Windows репозиторій має бути клонований у WSL2 (або з `git config core.symlinks true`), інакше симлінки стануть звичайними файлами. Перевірка: у Codex видно скіли проєкту й субагентів `trading-safety-reviewer`, `ml-leakage-auditor`, `test-engineer`; команда `cat .env` блокується.
6. **Windows / WSL2:** якщо працюєте в Windows без WSL і команда `python3` недоступна — замініть `python3` на `python` у `.claude/settings.json` та `.cursor/hooks.json`. Hooks Codex розраховані на shell Unix (WSL2 або macOS).

## Перевірка hooks
```bash
echo '{"tool_input":{"command":"cat .env"}}' | python3 .claude/hooks/guard.py bash   # має бути ЗАБЛОКОВАНО, код 2
echo '{"command":"ls"}' | python3 .claude/hooks/guard.py cursor-shell              # {"permission": "allow"}
printf '%s' '{"cwd":".","tool_input":{"command":"*** Begin Patch\n*** Update File: .env\n*** End Patch"}}' | python3 .claude/hooks/guard.py codex-edit   # ЗАБЛОКОВАНО, код 2
```

## Як змінювати налаштування
- Правила, субагенти, скіли — лише в `.claude/` (`rules/`, `agents/`, `skills/`), потім `python3 scripts/sync_ai_rules.py` (pre-commit перевіряє актуальність).
- Hooks — скрипти лише в `.claude/hooks/`. Нова подія чи режим — пропишіть її в `.claude/settings.json`, `.codex/hooks.json` і `.cursor/hooks.json`.
- Нове правило з обмеженням за шляхами — додайте `description` і `paths` у frontmatter.
- Персональні налаштування, які не мають потрапити в git — `.claude/settings.local.json` і `CLAUDE.local.md`.

## MCP-сервери
| Сервер | Для чого | Чому безпечно |
|---|---|---|
| `context7` | актуальна документація CCXT, FastAPI, SQLAlchemy, LightGBM тощо — щоб агент не вигадував API | лише читання публічних доків |
| `postgres-readonly` | агент бачить схему й дані dev-БД, перевіряє запити та індекси | `--access-mode=restricted` + окрема read-only роль |

**Свідомо не підключено:** MCP із торговими ключами біржі. Агент не повинен мати можливості відправити ордер поза кодом проєкту.

## Linear: вхідна скринька

Linear (workspace `general1819`, команда `GEN`, проєкт **TradingBot** `P-GEN-4`) — лише вхідна скринька для сирих ідей, багів і питань, які зручно записати з телефона чи браузера. **План робіт і статуси задач ведуться тільки в `docs/ai/TASKS.md`**. У Linear їх не дублюємо: два списки неминуче розійдуться, а hooks, skills і рев'юери читають TASKS.md.

- **Підключення:** конектор claude.ai у застосунку Claude. У `.mcp.json`, `.codex/config.toml` і `.cursor/mcp.json` його немає, тож розбір доступний лише в Claude Code з цим конектором.
- **Запис:** одна issue — один пункт. Мітка `Bug`, `Feature`, `Improvement` або `Question`. Для бага: режим, час UTC, бот і символ, що очікувалось і що сталося. Ключі, токени, вміст `.env` і баланси в Linear не пишуться (AGENTS.md п. 12).
- **Статуси issue:** `Backlog` — нове; `Done` — перенесено в TASKS.md (коментар з `T<ID>` або «OWNER_QUESTIONS.md»); `Canceled` — відхилено з причиною; `Duplicate` — дубль. `Todo` і `In Progress` не використовуються.
- **Розбір:** `/linear-inbox`. Агент показує нові пункти й пропонує, куди кожен перенести: нова задача, пункт «Передано з попередніх задач» у картці, `OWNER_QUESTIONS.md` або відхилити. Після рішення власника він змінює план, закриває issue з коментарем і комітить зміни. Нова задача далі береться звичайним `/next-task`.
- Ті самі правила записано в описі проєкту TradingBot у Linear. Якщо процес змінюється, оновлюються обидва місця.

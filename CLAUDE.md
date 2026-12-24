@AGENTS.md

# Специфічне для Claude Code

- Детальні правила по областях коду лежать у `.claude/rules/` і підвантажуються автоматично за шляхами файлів.
- Skills (`.claude/skills/`): `order-state-machine`, `risk-engine-change`, `exchange-adapter`, `ml-pipeline`, `db-migration`, `field-help`, `chaos-scenario`, `safety-check`, `next-task`, `linear-inbox`. Скіли бази ai-kit (`replan`, `clarify-task`, `verify`, `work` тощо) — `docs/ai/AI_SETUP.md`, розділ «ai-kit».
- Linear (проєкт TradingBot) — основний план: епіки, порядок, паралельність і статуси задач (рішення 0063). Наступну задачу бере `/next-task`, розбір скриньки нових ідей — `/linear-inbox` (`docs/ai/AI_SETUP.md`, розділ «Linear: план і вхідна скринька»).
- Субагенти (`.claude/agents/`): `trading-safety-reviewer`, `ml-leakage-auditor`, `test-engineer`. Рев'юери працюють лише на читання й не бачать ходу реалізації — це навмисно.
- Модель і effort для задачі беруться з `docs/ai/TASKS.md` або з опису issue в Linear (`/model <alias>`, `/effort <level>`). Для R3-задач починай у Plan Mode.
- Hooks у `.claude/settings.json` блокують читання/редагування `.env`, зміну застосованих міграцій, артефактів моделей та небезпечні shell-команди. Якщо hook заблокував дію — не обходь його іншою командою; поясни користувачу, що потрібно.

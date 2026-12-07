# Етап 5 у Cursor, рев'ю в Claude Code

Процес з 2026-11-27: код задач етапу 5 пише Cursor, Claude Code перевіряє кожну частину до push.
Правила проєкту не змінюються: `AGENTS.md`, `.cursor/rules/` (генеруються з `.claude/rules/`), `docs/ai/TASKS.md`,
документ блоку `docs/architecture/b2-bot.md`.

## 1. Чого в Cursor немає і що це означає

| У Claude Code | У Cursor | Хто компенсує |
|---|---|---|
| `guard.py edit` блокує зміну `.env`, застосованих міграцій, `models/**` до запису | лише хук після редагування | Cursor не торкається цих файлів; рев'ю перевіряє `git diff --stat` |
| Stop-hook `docs_sync_check.py` (код без документації) | немає | рев'ю перевіряє документацію за `.claude/rules/documentation.md` |
| Субагенти `test-engineer`, `trading-safety-reviewer`, `ml-leakage-auditor` | немає | тести першими пише сам Cursor; незалежне рев'ю — Claude Code |
| SessionStart з поточним станом задач | немає | промпт нижче називає задачу й частину явно |

Skills (`.claude/skills/`) Cursor читає сам (`docs/ai/AI_SETUP.md`).

## 2. Порядок і розбиття

Одна частина — одна сесія Cursor — один коміт — одне рев'ю. Нова сесія Cursor на кожну частину.

| # | Задача | Ризик | Модель у Cursor | Частини | Рев'ю |
|---|---|---|---|---|---|
| 1 | T5.6 Telegram | R1 | Sonnet, high | 1 | легке: тести, лінтери, документація, секрети |
| 2 | T5.2 Цикл на закритті свічки | R3 | Opus, найвищий thinking, Plan mode | 4 (нижче) | повне + `trading-safety-reviewer`; 2/4 і 3/4 ще `ml-leakage-auditor` |
| 3 | T5.3 Входи, виходи, time-stop | R3 | Opus, Plan mode | 1–2 | повне + `trading-safety-reviewer` |
| 4 | T5.4 `MODEL_SWAP` | R3 | Opus, Plan mode | 1 | повне + `trading-safety-reviewer` |
| 5 | T5.7 Dead-man's switch | R1 | Sonnet, medium | 1 | легке |
| 6 | T5.9 Резервні копії | R1 | Sonnet, medium | 1 | легке |
| 7 | T5.8 Drift і коридор | R2 | Opus, high | 1 | повне + `ml-leakage-auditor` |
| 8 | T5.10 Середовище й автозапуск | R1 | Sonnet, medium | 1 | легке; встановлення — команда власника |
| 9 | T5.11 Demo-прогін | R2 | — | — | власник запускає, Cursor допомагає зі звітом, рев'ю звіту |

T5.6 іде першою: це низький ризик, на ньому перевіряємо сам процес передачі. T5.3 і T5.4 — лише після закриття T5.2
(документ блоку, розділ 12 «Порядок»).

### T5.2 по частинах (кроки — `docs/architecture/b2-bot.md` розділ 5)

| Частина | Що входить |
|---|---|
| 1/4 | «Звідки свічка»: публічний WS закритих свічок в адаптері (розбір, ping, `ws_stale`, реконект; skill `exchange-adapter`), REST-резерв із `KLINE_FINALITY_MARGIN_MS`, перевірка `confirm` = REST; «Чиї ціни» (Testnet не пише в `candles`, рішення 0044); крок 1 (ідемпотентний запис свічки); крок 5 (`InstrumentCache.refresh_if_due` до `MarketDataSync.run_if_due`, лише mainnet); тест-інваріант `backfill_interval_s` проти `DERIVATIVE_LAG_MS` і `SEAL_MARGIN_MS` |
| 2/4 | Кроки 3, 4, 6: цілісність вікна (`has_open_gap` і свічка `t-1` у буфері, вікно до `t-2` у БД), `DATA_GAP`, докачування саме інтервалу дірки, детектор не раніше `settled_end_ms`; години деривативів (`derivative_window`, `TODO(verify-bybit)` для Testnet); `FeatureBuffer` з `enabled_sources`, перевірка `entry_open_time_ms == T`; прогрів моделі; `load_registered_model` в executor |
| 3/4 | Кроки 7–13: `primary_side` зі свічкою входу (parity-тест проти дослідження), `compute_features` → `infer_entry` / `accept_primary`, перехоплення будь-якого винятку інференсу (fail-closed), `signals` `NEW` з UNIQUE, відкрита позиція, `SKIP` → `EXPIRED_UNEXECUTED` з причиною, stale signal (`max_signal_age_ms`), вимір затримки, годинник у `decision_log`; повторна обробка свічки без дублів (розділ 9) |
| 4/4 | Кроки 14–16: `ensure_held`, `check_entry_allowed`, `gate.admit` → `create_order` → `submit_order`, повторна перевірка `stream.entries_confirmed` під локом входів перед write-ahead, `set_leverage`, вхід із пріоритетом `RECONCILE` і `ValueError` на вхід із `PROTECTION` (T4.8, рішення 0042); `entry_timeout_s` (30, 5…60: `Settings`, `.env.example`, довідка, тест діапазону); відновлення `NEW` / `EXECUTING` — тест падіння для всіх трьох гілок; документація й закриття T5.2 |

Якщо в Plan mode Cursor бачить інше розбиття — спершу записує його приміткою `частина k/n` у блоці T5.2 в
`docs/ai/TASKS.md`, а рев'ю частини 1 перевіряє й розбиття.

## 3. Промпт для Cursor (одна частина)

```text
Задача T<ID>, частина <k>/<n> (розбиття — docs/ai/cursor-handoff-T5.md, розділ 2).
1. Прочитай: AGENTS.md; блок задачі в docs/ai/TASKS.md (grep -n '^#### T<ID> ', до наступного ####) з пунктами
   «Передано»; потрібні розділи AppInfo.md повністю; для T5.2–T5.4 — docs/architecture/b2-bot.md (розділи 4–11 і
   ті, на які посилається частина); примітку попередньої частини; якщо є — docs/ai/reviews/T<ID>-*.md.
2. Plan mode: план частини, я його затверджую.
3. Тести першими; вони падають з очікуваної причини. Потім код. Покрий збої: таймаут, 5xx, обрив WS, дубль події,
   частковий fill, рестарт посеред кроку.
4. Не чіпай .env*, застосовані міграції (лише нова), models/**, .cursor/rules/*.mdc. Не послаблюй і не пропускай тести.
   Не змінюй AppInfo.md без мого підтвердження. Розбіжність коду з ТЗ або документом блоку — питання мені.
5. Перевірка: cd apps/backend && uv run ruff check . && uv run ruff format --check . && uv run mypy app &&
   uv run pytest -q -n auto -m "not slow"; для останньої частини R2/R3 — повний uv run pytest -q -n auto.
6. Документація в тому самому коміті: README модулів, b2-bot.md (зняти «Заплановано: T<ID>» лише при закритті),
   .env.example, довідка UI, getting-started. Примітка «частина k/n» у блоці задачі в TASKS.md.
7. Один коміт «T<ID> (<k>/<n>) <коротко>», без push. Закриття задачі — у коміті останньої частини
   (статус [x], python3 scripts/split_task_notes.py).
```

## 4. Рев'ю в Claude Code

Запит: «рев'ю T<ID> (k/n)». Claude Code:

1. Бере коміт частини (`git show --stat`, потім diff), перевіряє заборонені зони: `.env*`, застосовані міграції,
   `models/**`, ручні правки `.cursor/rules/`.
2. Запускає ruff, mypy, швидкий набір тестів; для останньої частини R2/R3 — повний `pytest -n auto`.
3. Звіряє код із ТЗ, документом блоку й пунктами «Передано»: інваріанти AGENTS.md, fail-closed, write-ahead, Decimal,
   UTC мс, ідемпотентність на рівні БД, тести збоїв.
4. R3 — субагент `trading-safety-reviewer` у свіжому контексті з фактами (ID, коміт, розділи ТЗ і b2). ML-частини —
   ще `ml-leakage-auditor`.
5. Перевіряє документацію за `.claude/rules/documentation.md`.
6. Вердикт — `docs/ai/reviews/T<ID>-<k>.md`: `OK` або знахідки (файл:рядок, серйозність, що зробити).

Хто виправляє:
- дрібне й однозначне (до ~30 рядків, без зміни контракту) — Claude Code сам, комітом
  «T<ID> (<k>/<n>) виправлення рев'ю»;
- решта — Cursor за файлом рев'ю в новій сесії; Claude Code перевіряє лише diff виправлення.

Переписувати R3-частину цілком у Claude Code — крайній випадок (частину зроблено не за документом блоку): це
коштує стільки ж токенів, скільки сама реалізація.

Push — лише після вердикту `OK`.

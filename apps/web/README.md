# `apps/web` — веб-інтерфейс

React + Vite + TypeScript. Лише відображення й команди: бізнес-логіки (розмір позиції, ризики, PnL)
у фронтенді немає — усе приходить з API (ТЗ §16, `.claude/rules/frontend.md`). Сервер розробки слухає лише `127.0.0.1`.

## Команди

| Команда | Що робить |
| --- | --- |
| `npm install` | встановити залежності (перший раз; створює `package-lock.json` — комітиться) |
| `npm ci` | встановити рівно за `package-lock.json` |
| `npm run dev` | dev-сервер на `http://127.0.0.1:5173` |
| `npm run typecheck` | перевірка типів (`tsc --noEmit`) — обов'язкова перевірка фронтенду, включно з `src/api/schema.ts` |
| `npm test` | vitest: покриття довідки (`src/help/help-coverage.test.ts`). Інших тестів фронтенду немає |
| `npm run gen:api` | згенерувати `src/api/schema.ts` і `src/help/openapi-fields.json` з OpenAPI бекенду (`openapi-typescript`; схема — `python -m app.api.schema_export`, без сервера і без `.env`) |
| `npm run gen:api -- --check` | код 1, якщо `src/api/schema.ts` або `src/help/openapi-fields.json` відстали від схеми (ту саму перевірку робить pre-commit) |
| `npm run build` | перевірка типів + production-збірка в `dist/` |

`src/api/schema.ts` і `src/help/openapi-fields.json` згенеровані. Їх не редагують вручну: після зміни API —
`npm run gen:api` і коміт файлів. Ручних копій типів API в `src/` немає.

## Підказки (`<FieldHelp>`, ТЗ §16А)

Тексти — лише в `src/help/help.uk.json` (ключ → `short`, `long`, `example`, `default`, `range`, `warning`, `level`).
`default` і `range` для полів конфігурації — маркер `from-openapi`: число бере `<FieldHelp>` з
`openapi-fields.json`, а не з тексту. Зараз у каталозі меж — поля `RiskLimitsIn` (ключі `risk.<поле>`).
Інші ключі (статуси, метрики) живуть у довідці без рядка схеми; повні тексти §16А.2–§16А.3 — задача T6.6.

`<FieldHelp id="…" />`: tooltip (наведення, фокус з клавіатури, дотик) або popover (`level: "popover"`: клік, Enter,
дотик). Escape і клік поза панеллю закривають. Кнопка має `aria-describedby` на текст підказки.

> Заплановано: T6.7–T6.10 — екрани; T6.8 — Lightweight Charts. На каркасі лишається зразок двох підказок, доки екрани його не замінять.

## Тести

Лише `npm run typecheck` і тест покриття підказок. Тест падає, якщо поля з `openapi-fields.json` немає в довідці
або якщо `default`/`range` записані числом, а не `from-openapi`. E2E, snapshot- і компонентних тестів не пишемо
(`.claude/rules/testing.md`).

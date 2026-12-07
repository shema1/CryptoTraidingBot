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
| `npm test` | vitest; поки тестів немає. Єдиний плановий тест — покриття підказок (T6.5) |
| `npm run gen:api` | згенерувати `src/api/schema.ts` з OpenAPI бекенду (`openapi-typescript`; схема — `python -m app.api.schema_export`, без сервера і без `.env`) |
| `npm run gen:api -- --check` | код 1, якщо `src/api/schema.ts` відстав від схеми (ту саму перевірку робить pre-commit) |
| `npm run build` | перевірка типів + production-збірка в `dist/` |

`src/api/schema.ts` згенерований. Його не редагують вручну: після зміни API — `npm run gen:api` і коміт файлу.
Ручних копій типів API в `src/` немає.

> Заплановано: T6.5 — `<FieldHelp>` і тест покриття довідки; T6.7–T6.10 — екрани; T6.8 — Lightweight Charts.

## Тести

Лише `npm run typecheck` і (з T6.5) тест покриття підказок. E2E, snapshot- і компонентних тестів не пишемо
(`.claude/rules/testing.md`).

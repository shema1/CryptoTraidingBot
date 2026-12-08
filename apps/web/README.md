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
`openapi-fields.json`, а не з тексту. Каталог меж — поля `RiskLimitsIn` (ключі `risk.<поле>`).
Решта ключів §16А.3 (бот, ML, метрики, статуси, ключі, небезпечні дії, графік) живе в довідці без рядка схеми.
Повний перелік — `src/help/catalog.ts`. Екрани T6.7–T6.11 ставлять ці самі `id`.

Popover (налаштування і небезпечні дії) має п'ять частин: `short` — що це; `long` — що буде, якщо збільшити або
зменшити; `example`; default і діапазон зі схеми, де вона є; `warning` — для лімітів ризику і небезпечних дій.
Статуси, метрики і легенда графіка — tooltip на одне-два речення (ТЗ §16А.1).

`<FieldHelp id="…" value? basis? />`: tooltip (наведення, фокус з клавіатури, дотик) або popover
(`level: "popover"`: клік, Enter, дотик). Escape і клік поза панеллю закривають. Кнопка має `aria-describedby`
на текст підказки. `value` і `basis` (`sizingEquityUsd`, `dayStartEquityUsd`, `peakEquityUsd`) — рядки, які екран
уже отримав. Тоді popover числового ліміту показує рядок «Зараз»: ілюстрація формули з `risk/limits.py`
(стеля збитку, поріг дня, поріг просадки), не розмір ордера. Без `value` рядок не з'являється.

## Екрани (T6.7–T6.11)

Дашборд, позиції і журнал рішень. Усі числа й статуси приходять з API або WebSocket: екран їх не рахує.

Вхід: людина вводить `API_TOKEN` і порт (`API_PORT`, за замовчуванням 8000). Токен лишається в пам'яті
вкладки. Він не пишеться в адресу, у `localStorage` / `sessionStorage` і не потрапляє в `console`.
WebSocket іде на `ws://127.0.0.1:<порт>/ws` з підпротоколами `tb.v1` і `tb.token.<base64url>` (рішення 0055).
Вихід або відмова авторизації забуває токен.

| Екран | Звідки дані |
| --- | --- |
| Дашборд | `GET /bots` і канал `bots`; `GET /risk/status`; `GET /system/heartbeat`; `GET /system/data-delay`. «Зняти» — `DELETE /bots/{id}/pause-reasons/{reason}` |
| Графік | `GET /system/data-delay` (список рядів); `GET /data/chart` (закриті свічки, позначки, рівні відкритих позицій) |
| Позиції | `GET /positions` і канал `positions`. Стан захисту — поле `protection_status` |
| Журнал | `GET /decisions` |
| ML Studio | `GET /jobs/optuna/spec`, `POST /jobs/optuna`, `POST /jobs/{id}/resume`, `GET /jobs?kind=optuna_meta` і канал `jobs`; `GET /models/journal`, `GET /models/experiments`, `GET /models/experiments/{id}/trials`; `GET /models`, картка і `GET /models/{version}/slippage`. Затвердження — `POST /models/{version}/approve` з токеном підтвердження |
| Ризики | `GET /risk/status`, `GET/PUT /risk/accounts/{id}/config`; `POST …/halt/release`, `POST …/anchors/reset`; `POST /system/accounts/{id}/emergency-stop`, `POST /system/emergency-stop` і відповідні `…/release`; `GET …/emergency-stop/steps`; `GET /system/alerts`, `POST /system/alerts/{id}/ack` і канал `alerts` |

Час на екрані — UTC. Вкладка «Довідка» лишає список текстів (`HelpReview`) для перевірки.

Кнопка «Зняти» (T6.11) стоїть у списку ботів лише біля `DRIFT`, `MODEL_UNDERPERFORMS`, `UNKNOWN_POSITION` і
`FOREIGN_HOST_ORDERS`. Demo і Testnet відправляють `DELETE` без токена. Live спершу йде без заголовків
підтвердження. Діалог відкривається на `CONFIRMATION_REQUIRED`: фраза з `details.phrase` не підставлена в поле,
кнопка неактивна, доки введена фраза не збігається і токен непорожній. Заголовки `X-Confirm-Token` і
`X-Confirm-Phrase` відправляє лише цей другий запит. Токен після команди стирається. `MANUAL` і причини з
автоматичним виходом кнопки не мають.

Графік (T6.8) — Lightweight Charts (`lightweight-charts` 5.x). Свічки й позначки приходять з `GET /data/chart`;
екран їх не рахує. Ціна на полотні — число, якого вимагає бібліотека; у таблиці під графіком лишається рядок з API.
Легенда позначок, входу, SL і TP — tooltip (`chart.trade`, `chart.entry`, `chart.sl`, `chart.tp`). Час шкали — UTC.

ML Studio (T6.9) ставить пошук Optuna для символів налаштувань і показує прогрес задачі. Таргет, діапазони LightGBM
і список символів приходять зі `spec` і в тілі задачі не змінюються. Журнал показує кількість спроб, DSR, PBO,
відкриття hold-out і метрики фолдів (усі символи, торговий символ, правило без фільтра) — числа з API, екран їх не
рахує. Продовження зірваної або скасованої задачі Optuna створює новий рядок. Картка моделі показує коридор і звіт
прослизання. `CANDIDATE` затверджується діалогом: фраза `APPROVE MODEL <версія>` і токен підтвердження; токен після
команди стирається і в `localStorage` не пишеться. Пошук сам статус `CANDIDATE` не ставить: він з'являється після
допуску й перенавчання.

Ризики (T6.10) — вкладка «Ризики». Ліміти приходять з `GET /risk/accounts/{id}/config` (немає конфігу — нових входів
немає). Рядок «Зараз» під полем — та сама ілюстрація `formatLiveRisk`, що в підказці: капітал для розміру — менше з
балансу й капіталу знімка, день і просадка — з полів знімка. Екран не рахує розмір ордера. «Зберегти» відправляє повний
набір без заголовків підтвердження. Посилення проходить одразу. Послаблення бекенд відхиляє `CONFIRMATION_REQUIRED`, і
лише тоді відкривається діалог: фраза з `details.phrase` не підставлена в поле, кнопка неактивна, доки введена фраза
не збігається і токен непорожній. Токен після команди стирається.

Emergency Stop акаунта і «Зупинити все» спершу показують наслідки. Запит іде після кнопки в діалозі і без токена:
зупинка лише зменшує ризик. Вихід (акаунт і всі), зняття `HALTED` і перезакріплення якорів ідуть тим самим діалогом
фрази. Вихід акаунта й «Вийти з усіх» активні, коли запуск уже `COMPLETED`. «Вийти з HALTED» — коли статус `HALTED` і
активного запуску вже немає. «Перезакріпити якорі» видно, якщо серед критичних сповіщень є ключ
`equity_snapshots_stalled` цього акаунта. Кроки — `GET …/emergency-stop/steps`: шість назв і журнал спроб, поточний
номер з відповіді. «Підтвердити» біля сповіщення лише зупиняє повтори в Telegram.

## Тести

Лише `npm run typecheck` і тест покриття підказок. Тест падає, якщо поля з `openapi-fields.json` немає в довідці,
якщо `default`/`range` записані числом, а не `from-openapi`, якщо бракує id з `catalog.ts`, або якщо в popover
ризику немає однієї з п'яти частин. Окремо перевіряються формули рядка «Зараз». E2E, snapshot- і компонентних
тестів не пишемо
(`.claude/rules/testing.md`).

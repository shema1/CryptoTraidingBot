# Chaos на FakeExchangeAdapter — 2026-11-26 (T4.7)

Сценарії 1–8 ТЗ §18.2. Біржа — `FakeExchangeAdapter`, час — `FakeClock`. Мережі й mainnet немає.
Сценарій 9 (другий комп'ютер) лишається для Testnet (T7.1).

Запуск: `cd apps/backend && uv run pytest -q -m chaos` (18 тестів у `tests/chaos`, решта набору знімається маркером).
Інваріанти після відновлення — `tests/chaos/invariants.py`: унікальний `clientOrderId`, унікальний `exec_id`,
одна `OPEN`-позиція на символ і вона `PROTECTED` зі SL, `SUBMITTING`/`SUBMISSION_UNKNOWN` не старші за
`escalation_ms`, статус бота і блокування входів, позиція біржі збігається з БД (кількість і SL),
кожен fill БД є на біржі з тією самою ціною, кількістю і комісією, кожен fill біржі з нашим `clientOrderId`
є в БД. `realized_pnl` закритої позиції дорівнює PnL, порахованому з цих виконань біржі (і funding з `ledger`).
Ручний fill без `clientOrderId` звірка імпортує — він є в БД і на біржі, але не входить у множину
«наших» client id. Відкрита позиція без підтвердженого SL допускається лише не довше `protection_timeout_ms`.

Доставки в Telegram ще немає (T5.6). Сценарій 8 перевіряє рівень логу, не відправку.

Знахідка T4.7 (429 свого акаунта тримав `PROTECTION` довше за `protection_timeout_s`) закрита в T4.8, рішення 0042:
захист цю паузу не чекає, звірка того самого акаунта — чекає (розділ 8). Інших дефектів продакшн-коду ці прогони
не виявили.

## 1. kill -9 між комітом `SUBMITTING` і відповіддю

- Біржа встигла виконати ордер, процес помер до запису відповіді (`Fault.timeout`, `applied=True`).
  Рестарт `resolve_unknown(..., process_restarted=True)` знаходить той самий `clientOrderId`, другий
  `place_order` не йде, позиція захищена, бот `RUNNING`, входи дозволені.
- Коміт `SUBMITTING` уже є, `place_order` не викликався (`Fault.timeout`, `applied=False`).
  Рестарт відхиляє вхід (`REJECTED`), позиції немає, повторної відправки немає.

## 2. Обрив мережі під час ордера і під час зміни SL

Обидва зриви — `Fault.unavailable(applied=True)`: біржа дію виконала, відповідь втрачено.

- Вхід іде через `submit_order`. Події ордера: `SUBMITTING` → `SUBMISSION_UNKNOWN` (`ExchangeUnavailable`) →
  `FILLED` (`found_after_unknown`). Другого `place_order` немає. Позиція захищена нативним SL 59000.
- Далі `tighten_stop_loss` до 59500. Виклик `set_position_protection` падає після застосування: на біржі SL уже
  59500, PPM цього виклику не підтверджує (`protection_sl_not_confirmed`). Наступна перевірка символу читає біржу
  і записує 59500. Це рух уже наявного SL, не перша постановка.

## 3. Дублі, пропуски WS і реконект

Потік: дубль fill, пропуск події, `ws_disconnect`, реконект. Після `idle` PPM один fill, позиція з
нативним SL, бот `RECONCILING`, нові входи заблоковані (`bot_not_running`) до звірки.

## 4. Частковий вхід і скасування залишку

Два шматки 0.004 і 0.003. Залишок скасовує сам fake: вхід `MARKET`, для нього виконання — IOC.
`cancel_order` бота в цьому сценарії не викликається. Ордер у БД `CANCELED`, позиція 0.007 `PROTECTED`.
Умовні TP/SL біржі (`client_order_id` порожній) лишаються відкритими — це захист, не залишок входу.
Вхідний `clientOrderId` серед відкритих ордерів відсутній. Бот `RECONCILING`.

## 5. Відмова SL → примусове закриття

Повторна відмова `set_position_protection` (`REJECTED`). PPM закриває позицію, біржа порожня, бот `ERROR`,
входи заблоковані. У логах critical `protection_force_close` і `protection_bot_error`.

## 6. Ручне відкриття і закриття

- Ручна позиція на старті: бот `PAUSED` з `UNKNOWN_POSITION`, позицію не усиновлено, входи заблоковані,
  critical `unknown_position`.
- Ручне закриття нашої позиції: `CLOSED` / `EXCHANGE`, реалізований PnL з fills
  (`-10 - 0.33 - 0.3245`), бот `RUNNING`.

## 7. Emergency Stop і рестарт посеред протоколу

- Закриття застосоване, відповідь загублена (`_CrashingAdapter`, після виклику). Новий прохід доходить до
  `COMPLETED`, одне `reduceOnly`-закриття, біржа порожня, бот `EMERGENCY_STOP`.
- Живий прохід: у момент коміту `COMPLETED` (ще до повернення з проходу) на біржі з'являється нова позиція,
  `reopen_completed_run` ставить крок 2 і `wake`. Задача не губить пробудження: другий прохід знову `COMPLETED`,
  два `reduceOnly`-закриття, біржа порожня.
- «kill -9» до першого читання біржі у `release_emergency_stop` (`target_activity`): запису ще немає, запуск
  лишається `COMPLETED`. Повтор доводить вихід.
- «kill -9» після коміту `RELEASED` і до `stop_released_bots`: бот лишається `EMERGENCY_STOP`, активного запуску
  немає. Повторний `release_emergency_stop` — `no_active_run`. Відновлення — лише `stop_released_bots` → `STOPPED`.
- Новий запуск між комітом `RELEASED` і `stop_released_bots`: `ReleaseResult.stopped` порожній,
  бот у `left` лишається `EMERGENCY_STOP`, critical `emergency_release_new_run_started`, новий запуск `RUNNING`.
- Вихід при `risk_status = HALTED`: `release_emergency_stop` знімає `emergency_run_id` і лишає `HALTED`;
  `release_halted` після аудиту `risk.halted.release` повертає `NORMAL`.
- Гонка `abandon_created` і `begin_submission`: один підсумок (`REJECTED` або `SUBMITTING`), ордера на біржі немає.

## 8. Зсув годинника, Telegram, 429

- Стрибок wall-годинника блокує входи (`UNVERIFIED` / стрибок / дрейф). Після виправлення годинника блок
  тримається до `begin_reconcile` і `confirm_reconciled` нової епохи. Лог warning `clock_jump_detected`.
  Відправки в Telegram немає — це T5.6, не дефект цього прогону.
- 429 на вході (`applied=False`): позиції немає, повторної відправки немає, бот `RUNNING`.
- 429 того самого акаунта під час SL (`AccountRateLimiter.call`, `TRADING_STOP`, `retry=True`) і після
  примусового закриття (`ORDER_CREATE`, `retry=False`, як `place_order`): `PROTECTION` не чекає паузу черги
  (T4.8, рішення 0042). У тесті `retry_after` 30 с, вікно захисту 5 с: повтор SL і наступне закриття
  завершуються, не ставши в цю паузу. Звірка того самого акаунта паузу довшу за вікно й далі чекає.
  Чужий акаунт, як і раніше, не чекає. Паузу IP-бану і `10018` захист не обходить.
- Недоступний Telegram на цьому прогоні не відтворюється: доставки ще немає (T5.6). На Testnet той самий
  сценарій має пройти вже з доставкою — пункт «Передано» задачі T7.1.

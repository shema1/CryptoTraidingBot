# Emergency Stop: що відбувається, що означають сповіщення і як вийти

Emergency Stop акаунта закриває все на символах його ботів і тримає акаунт зупиненим, доки людина не вийде вручну
(ТЗ §10; код — `apps/backend/app/protection/emergency.py`, опис — `apps/backend/app/protection/README.md`;
архітектура — Б1 §6.4). **Нові входи акаунта заблоковані з моменту запису запуску; закриття й біржовий SL не
блокуються ніколи.**

Задачу протоколу кожного акаунта цього `HOST_ID` запускає торговий процес (`app/trading/runtime.py`, T5.1) і передає її
монітору лімітів, PPM і періодичній звірці. Задача, що впала, — CRITICAL `runtime_task_died` (`task=emergency`), входи
акаунта заблоковано до перезапуску й нової звірки (`docs/runbooks/periodic-reconcile.md`, «Задача акаунта впала»).

Події протоколу (лог `logs/backend/`, рівень `critical`) надходять і в Telegram, якщо задано `TELEGRAM_*`: запуск,
нагадування, повернення на крок 2, ескалація, звіт про завершення (`apps/backend/app/notify/README.md`).

> Заплановано: T5.6 (3/3) — команда «Зупинити все» в Telegram; T6.2 — кнопки «Emergency Stop», «Зупинити все» і «Вийти з Emergency Stop» в API/UI.

## Що запускає

| Тригер | Звідки | Що в лозі |
| --- | --- | --- |
| `RISK_HALTED` | просадка досягла `max_drawdown_pct` (монітор лімітів, узгоджений знімок) | `risk_status_changed … HALTED`, `emergency_stop_started` |
| `CRITICAL_ERROR` | PPM не зміг закрити позицію без SL після повторів | `protection_force_close_failed`, `emergency_stop_started` |
| `UI` / «Зупинити все» | людина (T6.2) — по запуску на кожен акаунт цього комп'ютера зі спільним `group_id` | `emergency_stop_started`; збій одного акаунта — `emergency_stop_all_account_failed` |
| `TELEGRAM` | команда з підтвердженням (T5.6 3/3, ще немає) | `emergency_stop_started` |

Новий тригер при вже активному запуску не створює другого — той самий запуск продовжується (якщо він уже
`COMPLETED` — повертається на крок 2, `emergency_stop_reopened`).

## Що робить протокол (кроки 1–6)

1. Боти акаунта (крім `STOPPED`) → `EMERGENCY_STOP`.
2. Скасування всього, що може збільшити позицію: входи бота, ручні ордери (не `reduceOnly`), ручні умовні входи.
   TP/SL позицій і виходи `reduceOnly` поки лишаються.
3. Закриття кожної позиції ордером `reduceOnly` market розміром з біржі. **SL лишається**, доки біржа не покаже 0.
4. Перевірка REST: розмір 0. Ні — знову крок 3. Після `EMERGENCY_MAX_ATTEMPTS` (5) відправлених закриттів — limit IOC
   на `EMERGENCY_IOC_SLIPPAGE_PCT` (1 %) гірше за bid/ask і CRITICAL `emergency_close_escalated_ioc`.
5. Скасування решти ордерів (виходи, ручні `reduceOnly`, TP/SL позицій) і перевірка: 0 ордерів.
6. Немає входів у дорозі, усі боти `EMERGENCY_STOP`, біржа 0/0 → звіт у `emergency_runs.report` і `COMPLETED`
   (CRITICAL `emergency_stop_completed`). Інакше — новий прохід.

Ордери з префіксом `tb` чужого `HOST_ID` (інший комп'ютер) і зі зіпсованим префіксом **не чіпаються** — лише CRITICAL
`emergency_foreign_host_order` раз на ордер за запуск. Їх треба прибрати вручну на тому комп'ютері / в кабінеті Bybit.

Після рестарту процесу протокол продовжує з `current_step`, не чекаючи звірки; подвійних закриттів не буде (кожен крок
спершу читає біржу).

## Як читати лог

| Що в лозі | Що це означає | Що робити |
| --- | --- | --- |
| `emergency_stop_started` (CRITICAL) | запуск записано, входи акаунта заблоковано | стежити за `emergency_stop_completed` |
| `emergency_stop_requested` (CRITICAL) | задача протоколу не підключена (тест, скрипт поза торговим процесом; у процесі її підключає T5.1) | закрити позиції вручну в кабінеті Bybit; запуск лишається активним |
| `emergency_stop_reminder` (CRITICAL, раз на `EMERGENCY_ALERT_INTERVAL_S`) | біржа чи БД недоступні, крок повторюється з паузою до 30 с | перевірити мережу, Bybit, Postgres; позиції під біржовим SL |
| `emergency_step_failed` (`warning` — біржа/БД; CRITICAL — інше) | спроба кроку не вдалася | `warning` — нічого; CRITICAL — зберегти лог, розробнику |
| `emergency_close_escalated_ioc` (CRITICAL) | market-закриття не проходять | перевірити, чи не зупинено торгівлю символом, маржу; закрити вручну в кабінеті, якщо IOC теж не виконується |
| `emergency_foreign_host_order` (CRITICAL) | ордер іншого комп'ютера на символі | з'ясувати, хто торгує акаунтом (ТЗ §6.4), прибрати ордер там |
| `emergency_order_state_contradicts_exchange`, `emergency_unrecorded_bot_order` (CRITICAL) | БД і біржа розходяться щодо нашого ордера | протокол скасував його сам; після `COMPLETED` — дочекатися чистої звірки |
| `emergency_stop_completed` (CRITICAL) | ціль досягнута: на символах ботів 0 позицій і 0 ордерів | переглянути звіт (нижче), вирішити про вихід |
| `emergency_stop_reopened` (CRITICAL) | після `COMPLETED` на символах знову позиція чи ордер (пізній вхід, ручна угода, застарілий REST) — звірка повернула запуск на крок 2; або новий тригер (`trigger=…`) | нічого: протокол закриє; вихід — після нового `COMPLETED` і нового підтвердження |
| `emergency_release_new_run_started` (CRITICAL) | вихід записано, але одразу почався новий запуск: боти лишились `EMERGENCY_STOP` | стежити за новим запуском |
| `emergency_stop_task_died` / `emergency_stop_loop_failed` (CRITICAL) | задача протоколу впала | перезапустити процес (продовження з `current_step`); зберегти лог |

## Звіт

`emergency_runs.report` (запуск — `system_state.emergency_run_id` акаунта): символи цілі, прийняті закриття, кількість
fills і комісії від початку запуску, закриті позиції й чистий PnL, позиції БД, які ще `OPEN` (їх фіналізують PPM і
звірка), спроби кроків, помилки, ордери іншого комп'ютера. Журнал кроків — `emergency_steps` (`step_no`, `attempt`,
`status`, `error`, `details`).

## Вихід (лише вручну)

Вихід переводить запуск у `RELEASED`, знімає `emergency_run_id` і ботів акаунта — у `STOPPED`. Бот після цього
стартує лише вручну, через `STARTING` і стартову звірку (рішення 0031 п. 9). Функція —
`emergency.release_emergency_stop` (API з підтвердженням — T6.2; запис `audit_log` `emergency.release` з
`confirmed = true` для цього акаунта, один запис — один вихід).

Підтвердження має бути зроблене **після** `COMPLETED`: запис для попереднього циклу (до повернення на крок 2) не
підходить. Вихід дозволений лише коли **все** нижче правда; інакше відмова з кодом, і запуск не змінюється (застарілі
`CREATED`-ордери вихід може закрити `NOT_SENT` ще до відмови — вони однаково не відправляться):

| Код відмови | Що не так | Що робити |
| --- | --- | --- |
| `not_completed` | запуск ще працює (або звірка повернула його на крок 2) | дочекатися `emergency_stop_completed` |
| `bots_active` | бот акаунта в `STARTING`/`RUNNING`/`PAUSED`/`RECONCILING` (після виходу отримав би входи) | зупинити бота (`STOPPED`) і повторити |
| `exchange_unavailable` | біржа не відповіла на перевірку | повторити пізніше |
| `reconcile_not_clean` | після `COMPLETED` не завершився жоден підтверджений прохід звірки | дочекатися проходу (`RECONCILE_INTERVAL_S`, 20 с); довго — `docs/runbooks/periodic-reconcile.md` |
| `entries_in_flight` / `orders_in_flight` | у БД є ордери акаунта в дорозі | дочекатися їх розв'язання (звірка); невідправлені `CREATED` старші за 15 с вихід закриває сам (`created_order_abandoned`) |
| `positions_open` | у БД є `OPEN`-позиції акаунта | дочекатися фіналізації звіркою (`CLOSED` / `CLOSED_EXTERNALLY`) |
| `exchange_not_flat` | на біржі на символах ботів є позиція чи ордер (крім іншого комп'ютера) | дочекатися `emergency_stop_reopened` → нового `COMPLETED`, або закрити вручну |
| `run_changed` | звірка повернула запуск на крок 2 саме під час виходу | як `not_completed` |
| `confirmation_rejected` | немає підтвердженого запису `audit_log` `emergency.release` цього акаунта, зробленого після `COMPLETED`, або його вже використано | підтвердити вихід ще раз (новий запис) |
| `no_active_run` | активного запуску немає | якщо боти ще `EMERGENCY_STOP` — повторити зупинку ботів (`stop_released_bots`) |

Після виходу:
- `emergency_release_bot_not_stopped` (CRITICAL) — бот не став `STOPPED` (відкрита позиція чи ордер у БД, гонка): він
  лишається `EMERGENCY_STOP` без входів; після фіналізації позиції — повторити `stop_released_bots`.
- `risk_status = HALTED` (тригер `RISK_HALTED`) вихід з Emergency Stop **не знімає**: окремо — `release_halted`
  (запис `audit_log` `risk.halted.release`), якорі капіталу скидаються на поточний equity.

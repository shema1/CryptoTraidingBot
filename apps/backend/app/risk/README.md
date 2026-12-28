# `app/risk` — Risk Engine: модель витрат, розмір позиції, ліміти, RiskGate

## Призначення

`costs.py`, `sizing.py` (`calc_position_size()`), `limits.py` (чисті функції лімітів) — спільні з бектестом; `RiskGate` з veto-правом на будь-який ордер, що збільшує експозицію; статуси Risk Engine окремо для кожного акаунта.

Чисті функції `costs.py`, `sizing.py` і `limits.py` уже є (T2.2). Облік капіталу акаунта — журнал біржі в `ledger` (`ledger.py`) і знімки `equity_snapshots` з корекцією піку й початку дня на депозити/виведення (`equity.py`) — T3.4. `RiskGate` (`gate.py`), одноразовий допуск на вхід (`permit.py`), версії `risk_config` (`config.py`) і запис відмов у `risk_events` / `decision_log` — T4.1. Статуси рахунку (`NORMAL` / `RESTRICTED` / `HALTED`), паузи ботів `DAILY_LOSS` / `COOLDOWN` і ручні вихід із `HALTED` та перезакріплення якорів — монітор лімітів (`monitor.py`, T4.2).

Монітор і `RiskGate` кожного акаунта збирає торговий процес (`app/trading/runtime.py`, T5.1): монітор з `emergency=` задачі Emergency Stop акаунта (T4.6), gate — з PPM і потоком того самого акаунта.

> `RiskGate` викликає цикл бота (`app/trading/bot_loop.py`, T5.2). API ліміти — `PUT /risk/accounts/{id}/config` (`app/api/risk.py`): посилення без підтвердження (T6.1 3/4), послаблення — `confirm_action` і `risk.config.loosen` (T6.2 2/4). Вихід з `HALTED` і Emergency Stop — T6.2 3/4.

## Розділи ТЗ

- ТЗ §5.2.2 — модель витрат
- ТЗ §8 — Risk Engine
- ТЗ §15 — облік капіталу (`equity_snapshots`, `ledger`)

## Публічний інтерфейс

Бектест і `RiskGate` викликають `assess_entry`, а не копію формул. Імена з таблиці нижче (крім `models.py`) реекспортує `app.risk`; окремі перевірки — з `app.risk.limits`.

| Що | Де | Опис |
| --- | --- | --- |
| `CostModel`, `PriceExecution`, `FundingEvent`, `funding_payment`, `funding_over_hold`, `entry_is_stale` | `costs.py` | комісії, slippage, funding, вік сигналу |
| `calc_position_size`, `assess_entry`, `PositionSize`, `EntryDecision`, `sizing_equity`, `isolated_liq_price`, `minimum_legal_qty` | `sizing.py` | розмір входу і оцінка ліквідації; `minimum_legal_qty` — найменший лот, який прийме біржа (`rule_only` у Live, T4.1) |
| `RiskLimits`, `check_entry_limits`, `check_time_stop`, `bot_max_hold_bars`, `MaxHoldBars`, `next_peak_equity`, `drawdown_fraction`, `day_pnl_fraction`, `adjust_equity_anchors`, `apply_cashflows` | `limits.py` | ліміти, пік і корекція якорів капіталу; частки для показу — шість знаків до нуля (рішення про блок лишається в `check_drawdown` / `check_daily_loss`); `bot_max_hold_bars(configured, horizon_bars=)` — `max_hold_bars` входу: горизонт моделі, бот може лише скоротити (довше — обрізано, `clamped`), не `int ≥ 1` — `ValueError` (T5.3, ТЗ §6.6) |
| `AccountRiskStatus`, `next_risk_status`, `risk_status_at_new_day`, `LossStreak`, `loss_streak` | `limits.py` | статус Risk Engine рахунку і серія збитків — спільні для бектесту, `RiskGate` і монітора лімітів (T4.2); рядок `loss_streak` — `(realized_pnl, closed_at_ms, closed_externally)`, `CLOSED_EXTERNALLY` — завжди збиток (рішення 0040) |
| `ledger_rows`, `record_transactions`, `sync_ledger`, `ledger_start_ms`, `account_lock`, `LedgerRow`, `LedgerSyncResult`, `LedgerMismatch`, `LEDGER_OVERLAP_MS`, `CASHFLOW_KINDS` | `ledger.py` | журнал транзакцій біржі (`fetch_transactions`, пріоритет `RECONCILE`) → `ledger` (T3.4). Мапінг: `TRADE` і `FUNDING` → кожен ненульовий компонент — `FEE` (−комісія), `REALIZED_PNL`, `FUNDING` (сума ≠ `change` запису — `LedgerMismatch`, CRITICAL `ledger_change_mismatch`); `TRANSFER` → `DEPOSIT`/`WITHDRAWAL` за знаком `change`; `FEE_REFUND` → `FEE`; нульова сума — без рядка; `event_id` — `transaction_id` адаптера, `cash_balance` — гаманець після запису. Запис — під `account_lock` (той самий advisory-ключ, що в знімка). Дедуплікація — `ON CONFLICT DO NOTHING` за `(account_id, event_id, kind)`; той самий ключ з іншим змістом — `LedgerMismatch` (CRITICAL `ledger_mismatch`). Дозавантаження — від найбільшого `ts_ms` акаунта (порожній — від останнього знімка або «зараз») мінус `LEDGER_OVERLAP_MS` = 1 год (журнал біржі може запізнюватися); мережа — поза транзакцією, запис — однією транзакцією |
| `next_anchors`, `PreviousSnapshot`, `record_equity_snapshot`, `SnapshotResult`, `SnapshotOutcome`, `EquityRecorder`, `utc_day_start_ms`, `EQUITY_SNAPSHOT_INTERVAL_MS`, `EQUITY_STALL_ESCALATION_MS`, `JOURNAL_RETRY_MS`, `JOURNAL_FAST_RETRIES` | `equity.py` | знімки капіталу (ТЗ §15, T3.4) — див. «Облік капіталу» нижче |
| `RiskReason` | `reasons.py` | коди відмови; запис у журнал — `gate.py` |
| `RiskGate`, `EntryRequest`, `EntryRejection`, `ProcessLock`, `EntriesSupervisor`, `ClockSource`, `ProtectionState`, `IN_FLIGHT_ENTRY_STATES` | `gate.py` | pre-trade перевірки ТЗ §8.4 одного акаунта (Б1 §5, T4.1) — розділ «RiskGate» нижче. Окремо `app.risk` їх не реекспортує (gate імпортує `ml` і `trading`) |
| `entry_gap_windows`, `blocking_entry_gap`, `GapWindow` | `entry_gaps.py` | які відкриті прогалини `data_gaps` блокують вхід бота (ТЗ §4.2, T4.9, рішення 0061) — перевірка 2 `RiskGate`; ту саму функцію бере «Потребує уваги» (T6.17). Розділ «Прогалини, що блокують вхід» нижче. Окремо `app.risk` їх не реекспортує: `entry_gaps` імпортує `app.trading.bot_data`, а той через `ml.trade_sim` — `app.risk.costs` (цикл імпорту) |
| `EntryPermit`, `issue_entry_permit`, `PermitError`, `RISK_PERMIT_TTL_MS` | `permit.py` | одноразовий допуск на один вхід (рішення 0036); поле `loss_per_unit` (бюджет стопа на одиницю з `PositionSize`) `create_order` пише в журнал `RISK`/`APPROVE` — знаменник R коридору результатів (T5.8, рішення 0049): видає лише `RiskGate`, `create_order` / `begin_submission` без нього вхід не пишуть. `EntryPermit.remaining_ms` — залишок життя допуску за монотонним годинником (межа очікування `set_leverage` циклу бота, T5.2 4/5) |
| `load_risk_limits`, `read_limits`, `assess_limits_change`, `save_risk_limits`, `loosened_fields`, `RiskConfigVersion`, `LimitsChange`, `RiskConfigMissing`, `RiskConfigUnreadable`, `RiskConfigLooseningUnconfirmed`, `LOOSER_WHEN`, `Looser` | `config.py` | версії `risk_config` акаунта (T4.1): чинна — найбільша; немає версії — `RiskConfigMissing` (входів немає, дефолти не підставляються). Нова версія — `save_risk_limits` у сесії викликача: послаблення (хоча б одне поле ризиковіше за попередню версію, для першої — за дефолт `RiskLimits`; напрям поля — `LOOSER_WHEN`, тест вимагає всі поля) без `confirmed_audit_id` — `RiskConfigLooseningUnconfirmed` (поле `fields` — проти чинної версії) ще до БД. Вимкнення `max_funding_rate_abs` (`None`) — теж послаблення. Номер нової версії — оцінена + 1 (`LimitsChange.next_version`): версія, закомічена після оцінки, дає `IntegrityError`, а не запис із застарілою оцінкою. Чинну версію не прочитати (T6.23, рішення 0079) — послаблення всіх полів, хоч би які значення нові (`assess_limits_change`); `read_limits` кидає `RiskConfigUnreadable` (лише номер версії), а `load_risk_limits` для `RiskGate` і монітора — `ValidationError`, як і раніше |
| `RiskConfig`, `RiskEvent`, `SystemState`, `EmergencyRun`, `EmergencyStep`, `EquitySnapshot`, `LedgerEntry` | `models.py` | таблиці ризику, Emergency Stop і обліку капіталу |
| `RISK_STATUSES`, `EMERGENCY_TRIGGERS`, `EMERGENCY_RUN_STATUSES`, `LEDGER_KINDS` | `models.py` | набори значень |

Окремі перевірки (`check_min_equity`, `check_drawdown`, `check_daily_loss`, `check_max_positions`, `check_max_trades`, `check_cooldown`, `check_entry_slippage`, `check_funding_rate`, `next_consecutive_losses`) лишаються публічними: бектест і `RiskGate` викликають їх і поза складеним входом (time-stop, серія збитків, котирування проти ціни сигналу).

## Формули

`sizing_equity = min(wallet_balance, total_equity)`. Ризик угоди, плече і кімната експозиції рахуються з нього: плаваючий прибуток розмір не збільшує, плаваючий збиток зменшує. Денний збиток і просадка — з `total_equity`, не з `sizing_equity`.

Опорна ціна входу (до slippage) — `open[t]` у бектесті і котирування на момент відправки в live; SL/TP рахуються від неї ж (ТЗ §6.6). Якщо live передасть ціну сигналу, а відправить за котируванням, різниця між ними (до `max_slippage_bps`) у бюджет ризику не потрапить: при вузькому стопі це десятки відсотків понад `risk_usd`. Опорні ціни округлюються до тіка до розрахунку ризику. Market-вхід — проти угоди (лонг угору, шорт униз). Стоп і ціль — ролями `PriceRole`, які не збільшують ризик. Рівень, що не округлюється (менший за тік), — код своєї ноги: вхід `RISK_PRICE_INVALID`, стоп `RISK_STOP_INVALID`, ціль `RISK_TARGET_INVALID`.

Публічні функції рахують у власному контексті `Decimal` (`fixed_context` у `numbers.py`: prec 28, `ROUND_HALF_EVEN`), а не в контексті потоку. CCXT у торговому процесі міняє контекст потоку (`ROUND_HALF_UP`, пастка `Underflow`), воркер бектесту — ні; без цього той самий вхід міг би дати різний розмір.

```
loss_per_unit = |entry_fill − stop_fill| + комісія входу + taker-комісія виходу
risk_usd      = sizing_equity * risk_per_trade_pct
qty_risk      = risk_usd / loss_per_unit                         (ділення вниз)
notional_price = max(entry_price, entry_fill)
lot_price     = min(entry_price, entry_fill)
qty_lev       = sizing_equity * leverage / notional_price
qty_expo      = (sizing_equity * max_total_exposure_pct − current_notional) / notional_price
qty_symbol    = max_notional_per_symbol_usd / notional_price
qty           = round_entry_qty(min(...), price=lot_price)       (униз до qtyStep)
```

`loss_per_unit` включає slippage входу і slippage стопа. Інакше збиток при спрацюванні SL вийшов би більшим за `risk_usd`. Геп через стоп рахує симулятор (T2.3), не модель витрат.

Дільник `qty_lev`, `qty_expo` і стелі номіналу — більше з округленої опорної ціни і ціни виконання. У шорта fill нижчий за опору: ділення на нього дало б більше контрактів, ніж дозволяє ліміт у ціні сигналу. Мінімальний номінал біржі — навпаки, за меншою з двох цін: у лонга fill вищий, і лот, що проходить за fill, біржа за опорною ціною відхилила б. Ліквідація й далі рахується від fill.

`min_equity_usd` у розмірі перевіряється за `sizing_equity`: якщо гаманець уже нижче порогу, плаваючий прибуток вхід не рятує. `check_entry_limits` окремо перевіряє той самий поріг за `total_equity`.

Не додатна ціна виконання після slippage — відмова з кодом тієї ноги, що зламалась: ціль — `RISK_TARGET_INVALID`, стоп лонга — `RISK_STOP_INVALID`, вхід шорта — `RISK_PRICE_INVALID`.

Плече — менше з конфігу та `instrument.max_leverage`, вниз до `LEVERAGE_STEP` `0.01` (крок біржі, підтверджено на Testnet у T3.7), і ще нижче, якщо інакше ліквідація ближче ніж `min_liq_distance_sl_multiple` відстаней від ціни виконання входу до тригера стопа. Пошук іде по відрізку: на 1× мінімальний лот може не вміститись, а між 1× і стелею безпечне плече ще є. Відмова `RISK_LIQ_DISTANCE` — лише коли жодне таке плече лот не тримає. На біржу виставляється повернене `PositionSize.leverage`: менша кількість при вищому плечі ліквідацію не відсуває, коли MM deduction = 0. Якщо лот не вміщається навіть на стелі плеча — причина округлення (`RISK_QTY_ZERO`, `RISK_BELOW_MIN_QTY`, `RISK_BELOW_MIN_NOTIONAL`), лот угору не піднімається. Якщо лот є, а безпечного плеча немає — `RISK_LIQ_DISTANCE`.

Оцінка ліквідації — формула Bybit UTA для ізольованого USDT-перпетуала після 2025-09-02 (Help Center, Liquidation Process). Extra margin за замовчуванням 0. MMR і `mm_deduction` передає викликач (тир 1 — deduction 0); у коді їх немає. Комісію закриття формула покриває не повністю; запас — множник відстані до стопа. На Testnet (T3.7) оцінка для лонга на 0,17% ближча до входу, ніж ціна ліквідації біржі, тобто консервативна (`docs/bybit-assumptions.md`). При deduction > 0 менша кількість безпечніша або така сама: спершу шукається найвище плече, на якому мінімальний лот ще проходить, потім кількість зменшується. Це безпечно, але не максимум розміру: кількість може вийти в рази меншою, ніж дозволило б нижче плече. Розрахунок розміру розрахований на тир 1 (deduction 0); номінал вище за межу тиру 1 — справа `RiskGate` (T4.1).

Порядок `check_entry_limits`: просадка, денний збиток, мінімальний капітал (блок лише строго нижче), позиція бота (`bot_open_positions`, не більше однієї, ТЗ §5.2.3), позиції акаунта (`open_positions`, стеля `max_open_positions`), угоди за добу, cooldown, funding. Найважча причина — першою: просадка раніше за день (з неї випливає `HALTED`), обидві раніше за поріг капіталу, щоб він їх не маскував. Статус рахунку (`HALTED`, `RESTRICTED`) з причини відмови входу не виводиться: його визначає `next_risk_status` (ті самі `check_drawdown` і `check_daily_loss`) на кожному спостереженні капіталу — у бектесті на кожному барі, у live на кожному узгодженому знімку (монітор лімітів, T4.2). Просадка → `HALTED` (знімає лише людина), денний збиток → `RESTRICTED`; у межах доби статус лише посилюється (`RESTRICTED` тримається до 00:00 UTC і після відновлення капіталу). Північ — `risk_status_at_new_day`: `RESTRICTED` → `NORMAL`, `HALTED` лишається. Серія збитків із закритих позицій — `loss_streak` (`next_consecutive_losses`; бар збитку — бар закриття позиції, як `exit_index` у бектесті; бар раніше за бар збитку — 0 барів, fail-closed); його викликають `RiskGate` і монітор. Позиція `CLOSED_EXTERNALLY` (PnL лише з наявних fills, fill виходу не знайдено) — **завжди збиток** за будь-якого PnL: додатний funding серію не скидає (рішення власника 2026-11-25, `docs/decisions/0040-closed-externally-loss-streak.md`). Обидва ліміти позицій — `RISK_MAX_POSITIONS`; позицій бота більше, ніж акаунта, — `ValueError`. Рівність на ліміті просадки, дня, позицій, угод і серії збитків — уже блок. Cooldown: бар останнього збитку має відлік 0; рівно `cooldown_bars` пауза скінчилась. Пауза серію не скидає (скидає лише прибуткова угода), тож кожен наступний збиток після паузи знову дає `cooldown_bars` барів паузи.

Пік: total equity вище за переданий пік — нова вершина, якої знімок ще не записав, просадка нульова, а не помилка. Збережений пік від цього сам не росте: бектест оновлює його `next_peak_equity(peak, total_equity)` на кожному барі з нереалізованим PnL і зберігає; у live пік пише лише узгоджений знімок `equity_snapshots` (`next_anchors`, T3.4; монітор лімітів — T4.2), а `RiskGate` його не пише — для рішення `check_drawdown` бере `max(peak, total_equity)`. Інакше падіння після зростання рахувалось би від старого піку: пік 1000, зростання до 1500, падіння до 1100 — без оновлення просадки «немає», а справжня — 26,7%.

Time-stop закриває, коли `now >= opened + max_hold_bars * bar_ms` (вихід за `open[t+horizon]`). `opened_at_ms` — час відкриття свічки входу, не fill: інакше межа зсунулась би на затримку входу, і цикл на `open[t+horizon]` пропустив би time-stop до наступного бару. `ValueError` (`now` раніше за відкриття) на шляху виходу не означає «не закривати»: перевірка повторюється на наступному тіку.

Funding за утримання (`funding_over_hold`) — події з `opened_at_ms < time <= closed_at_ms`. Мітки funding Bybit стоять рівно на відкритті години, а ордер виконується вже після відкриття свічки: подія на свічці входу не платиться, на свічці виходу (time-stop за `open[t+horizon]`, SL/TP у свічці, що почалась з мітки) — платиться. Симулятор передає час відкриття свічок входу і виходу; фактичний час fill дає той самий результат.

`check_entry_slippage` не входить у `assess_entry`: у live порівнюють котирування з ціною сигналу, у бектесті виконання задає модель. Блок лише коли відхилення в bps строго більше за ліміт. Funding у складеній перевірці лише якщо `max_funding_rate_abs` заданий; ставка або бік відсутні — `RISK_FUNDING` (fail-closed). Лонг платить при додатній ставці, шорт — при від'ємній; рівно ліміт ще дозволено.

Депозит і виведення (`adjust_equity_anchors`) множать пік і початок дня на `equity_after / (equity_after − cashflow)`, тож відсотки просадки і денного результату не змінюються. Обидва якорі округлюються вгору (вищий пік і вищий початок дня не занижують ні просадку, ні денний збиток); пік не опускається нижче нового equity. Пік нижче капіталу до потоку — нова вершина між знімками: масштабується сам капітал до потоку. Приклад: капітал 90, пік 100, початок дня 100, депозит 10 → equity 100, просадка лишається 10%, а не нуль.

Зіпсовані входи (від'ємний капітал, капітал до потоку ≤ 0, початок дня ≤ 0, `now` раніше за відкриття, позицій бота більше, ніж акаунта) — `ValueError`. T4.1 і T4.2 трактують виняток як fail-closed: нового входу немає.

## Облік капіталу (`ledger.py`, `equity.py`, T3.4)

ТЗ §15: знімок «раз на хвилину та після кожного fill; equity береться з біржі»; «поповнення та виведення з `ledger`
коригують `peak_equity` і `day_start_equity`». `EquityRecorder(sessions, adapter, account_id=...)` на кожен знімок:
`sync_ledger` → `fetch_balance` (`RECONCILE`) → `record_equity_snapshot`; `run()` — цикл з інтервалом
`EQUITY_SNAPSHOT_INTERVAL_MS` = 60 000 мс, `request()` — позачерговий знімок після fill (кілька запитів — один знімок).
Збій будь-якого кроку — CRITICAL `equity_snapshot_failed`, знімок пропущено, цикл триває; застарілий знімок блокує
лише нові входи (T4.1), захист і закриття — ні.

**Знімок — лише коли журнал узгоджений з балансом** (рев'ю T3.4). Курсор знімка `ledger_cursor_id` — останній рядок
`ledger` будь-якого виду, врахований у знімку. Наступний знімок пишеться, лише коли приріст гаманця біржі
(`wallet_balance`) з попереднього знімка дорівнює сумі нових рядків журналу (id > курсора) — незалежно від `ts_ms` і
порядку, в якому біржа віддала записи (запис не по порядку, кілька записів в одну мс, funding з меншим
`transactionTime` після виконання). Перший знімок акаунта — гаманець = `cash_balance` останнього запису журналу
(порожній журнал — без перевірки). Інакше `JOURNAL_BEHIND`: знімок не пишеться, лог `equity_journal_behind`, повтор
через `JOURNAL_RETRY_MS` = 5 000 мс (запис `TRADE` з'являється за секунди після fill), після `JOURNAL_FAST_RETRIES` = 6
поспіль — повний інтервал; без знімка довше `EQUITY_STALL_ESCALATION_MS` = 300 000 мс від старту чи останнього знімка —
CRITICAL `equity_snapshots_stalled`, не частіше ніж раз на цей проміжок. Без
цієї перевірки депозит, який баланс уже показує, а журнал ще ні, спершу був би «прибутком» (пік із депозитом), а
потім масштабував би пік ще раз — хибна просадка 50% і `HALTED`; виведення — хибний збиток. Testnet 2026-11-17: одразу
після циклу позиції гаманець = `cashBalance` останнього запису, а приріст гаманця за цикл точно дорівнює сумі
`change` записів циклу.

`next_anchors` (чиста, контекст `fixed_context`):
- перший знімок акаунта — пік і початок дня = equity; його курсор — останній рядок журналу (усе до нього вже в equity);
- потоки — рядки `DEPOSIT`/`WITHDRAWAL` серед нових (id > курсора попереднього знімка) — одним чистим
  потоком через `adjust_equity_anchors`, у двох порядках: «PnL до потоку» (`equity_after = equity`) і «потік до PnL»
  (`equity_after = попередній equity + потік`); береться **вищий** пік і **вищий** початок дня (жоден порядок не
  занижує просадку чи денний збиток: 1000 → виведення 500 → збиток 50 → 450 дає просадку 10%, а не 5%). Варіант з
  від'ємним капіталом відкидається, з нульовим — якір скидається на equity. Ціна — пік може бути трохи завищеним
  (депозит, після якого стався збиток, рахується так, ніби збиток був до депозиту; 1000 + 1000, потім −100 — просадка
  10% замість 5%): безпечний бік, але довгий інтервал між знімками її збільшує;
- пік — не нижчий за equity; початок дня 0 — equity;
- нова доба UTC — початок дня = більше з equity першого знімка доби і попереднього знімка, зсунутого на потоки
  (капітал на 00:00 між ними невідомий; збиток за час простою рахується денним — fail-closed для входів).

Курсор, а не час потоку: потік застосовується рівно один раз. `record_equity_snapshot` і `record_transactions` — під
одним `pg_advisory_xact_lock` акаунта (`account_lock`); знімок не пізніший за останній — `STALE` без запису; баланс
не в USDT — `ValueError`. Рішення `docs/decisions/0029-ledger-and-equity-snapshots.md`.

## RiskGate (`gate.py`, T4.1)

Один gate на акаунт; залежності — явно в конструкторі (без глобального стану): фабрика сесій, адаптер акаунта,
супервізор потоку (`AccountStream`), `ClockGuard` (область звірки — `str(account_id)`), single-instance lock,
стан PPM (`ProtectionState.degraded` — `app/protection/manager.ProtectionManager`, T4.3), `HOST_ID`, `max_reconcile_age_s`, `equity_snapshot_max_age_s`.

`async with gate.admit(EntryRequest(...)) as outcome:` і `admit_manual(ManualEntryRequest(bot_id, side, sl_pct))` (T6.2, без сигналу, не Live) — `EntryPermit` або
`EntryRejection`. Поки блок відкритий, gate тримає лок входів акаунта (`AccountStream.entry_lock`: один на акаунт, тож
його ділять і кілька екземплярів gate); `permit.consume()` (його кличе
`begin_submission` після коміту write-ahead) звільняє лок до `place_order`; вихід з блоку відкликає невикористаний
допуск. `atr` і `reference_price` (`open[t]` свічки входу) дає цикл бота з даних режиму бота (T5.2): котирування
Testnet і mainnet різні.

Під локом: (1) мережа, пріоритет `RECONCILE`, разом не довше `max_signal_age_ms` (`TimeoutError` → `RISK_ERROR`) —
`fetch_balance`, `fetch_positions` (усі символи), `fetch_ticker` символу бота й символів, де БД бачить позиції чи
входи, `fetch_risk_limit_tier1` символу бота; (2) «зараз» перечитується, свіжа сесія БД без мережі; (3) перевірки в
порядку Б1 §5, перша відмова — код, будь-який виняток — `RISK_ERROR`. `max_signal_age_ms` gate не більший за
`DEFAULT_MAX_SIGNAL_AGE_MS`:

| № | Перевірка | Код |
| --- | --- | --- |
| 0 | `ensure_held()` (і до мережі) | `RISK_LOCK` |
| 1 | бот `RUNNING`; є `system_state`; немає `emergency_run_id`; `risk_status` `NORMAL`; `HOST_ID` = `allowed_host_id`; `entries_confirmed` (і до мережі) | `RISK_BOT_NOT_RUNNING`, `RISK_CONFIG`, `RISK_EMERGENCY_STOP`, `RISK_HALTED`, `RISK_RESTRICTED`, `RISK_HOST_MISMATCH`, `RISK_RECONCILE_PENDING` |
| 2 | сигнал цього бота: `ENTER`, `NEW`/`EXECUTING`, `prediction` = `primary_signal` (бік); `entry_is_stale` (ТЗ §5.5, як у бектесті: `computed_at − open` свічки входу ≤ `max_signal_age_ms`) і від відкриття свічки входу до рішення ≤ `max_signal_age_ms`; `computed_at` — не пізніше «зараз» + 1 с; модель = модель бота, `require_model_for_start` (статус з БД; механічний артефакт — лише Demo/Testnet, рішення 0065; спробу моделі позначено недійсною — `details.problem = trial_invalidated`, рішення 0077; у Live — ще й модель без допуску), символ і ТФ моделі = бота, схема фіч = моделі, `assert_runtime` на колонках рецепта; немає відкритих `data_gaps` символу у вікні фіч сигналу лише рядів, які читає модель (`entry_gaps.py`, T4.9, рішення 0061; деталі `{data_gap_id, source}`) — розділ «Прогалини, що блокують вхід» нижче | `RISK_SIGNAL_INVALID`, `RISK_SIGNAL_STALE`, `RISK_MODEL_STATUS`, `RISK_DATA_GAP` |
| 2а | `ClockGuard.state(str(account_id)).entries_allowed`; `entry_block` рядка `instruments` режиму бота; інтервал funding 480 хв ще й у щойно прочитаному тікері (T2.31, рішення 0073; кеш відстає до 24 год, тож і блок за кешем зникає лише з новим знімком); відмова біржі через правила символу після їх читання — `INSTRUMENT_RULES_REJECTED`, доки їх не перечитано (T3.14, рішення 0081). Деталі — `block`, а для `INSTRUMENT_FUNDING_INTERVAL` ще `source` (`cache` / `ticker`) і `funding_interval_min` (фактичне значення або `null`) | `RISK_CLOCK`, `RISK_INSTRUMENT` |
| 3 | немає `OPEN`-позиції акаунта з `ENTRY_FILLED_UNPROTECTED`, `degraded`, вхідних ордерів (крім `EXCHANGE`) з `filled_qty > 0` без `position_id`, позицій біржі без SL на символах ботів акаунта | `RISK_UNPROTECTED` |
| 4 | чинний `risk_config`; останній знімок поточної доби UTC з додатними якорями; `assess_entry` (вхід — ask/bid, SL/TP — від нього за `target_params` моделі, витрати — `cost_model` моделі, MMR і deduction — тир 1, `max_notional_per_symbol_usd` стиснутий до межі тиру 1, funding — лише якщо задано `max_funding_rate_abs`, `entry_is_maker = False`); `rule_only` у Live — `minimum_legal_qty` з перевіркою ліквідації | `RISK_CONFIG`, `RISK_EQUITY_STALE`, коди `assess_entry`, `RISK_RISK_LIMIT_TIER` |
| 4а | `check_entry_slippage(reference_price, котирування)` | `RISK_MAX_SLIPPAGE` |
| 5 | жодного ордера акаунта в `SUBMITTING` / `SUBMISSION_UNKNOWN` | `RISK_UNRESOLVED_ORDER` |
| 6 | `now − last_reconcile_at_ms ≤ max_reconcile_age_s`; `now − ts_ms` знімка ≤ `equity_snapshot_max_age_s` | `RISK_RECONCILE_STALE`, `RISK_EQUITY_STALE` |

Позиції акаунта для п. 4 — за символами, гірше з двох джерел: біржа (номінал `qty × mark`) і БД (`OPEN`-позиції,
вхідні ордери в дорозі `IN_FLIGHT_ENTRY_STATES` повною `qty`, виконані входи без позиції — `filled_qty`; ордери біржі
`EXCHANGE` — ні: `position_id` їм не пише ніхто, а позицію бачить біржа; номінал за mark котирування, символ без
котирування — відмова). `open_positions` — кількість символів, `bot_open_positions` — 1, якщо символ бота серед них
(ручна позиція на символі бота теж), `current_notional` — сума більшого з двох номіналів символу. `trades_today` —
вхідні ордери акаунта з fill від 00:00 UTC; серія збитків і бари від бару виходу останнього збитку — із закритих
позицій бота (`next_consecutive_losses`, як у бектесті; `CLOSED_EXTERNALLY` — завжди збиток, рішення 0040).

Відмова — коротка окрема транзакція: `risk_events` (`REJECT`, `signal_id` лише якщо сигнал цього бота) і
`decision_log` (`RISK`, `REJECT`). Статус бота й акаунта gate не змінює (це робить монітор лімітів, T4.2). Збій запису — CRITICAL
`risk_gate_rejection_not_recorded`, входу однаково немає. Схвалення — лог `risk_gate_approved`; рядок
`decision_log` (`RISK`, `APPROVE`) пише `create_order` разом з ордером (T4.1, частина 4).

### Прогалини, що блокують вхід (`entry_gaps.py`, T4.9)

ТЗ §4.2: вхід блокує відкрита прогалина у **вікні фіч сигналу** (рішення власника П9 і 2026-12-15, рішення 0061).
`entry_gap_windows(metadata, T)` дає вікна, `blocking_entry_gap(session, exchange=, symbol=, windows=)` — найстаріший
відкритий рядок `data_gaps` символу, що перетинає одне з них (`(id, source)` або `None`):

| Ряд `data_gaps` | Коли блокує вхід на свічці `T` |
| --- | --- |
| `candles` | завжди, у `[T − FEATURE_LOOKBACK_BARS год, T)` |
| `open_interest`, `premium_index`, `long_short`, `liquidations` | лише якщо модель його читає (`model_data_sources`, ті самі джерела, що старт і цикл бота), у `derivative_window` своєї фічі (до `T − 1 год`: OI — 25 год, ліквідації — 24, premium і long/short — 1). Так само рядок відкидають `compute_features` на навчанні й цикл бота |
| `order_flow`, `mark_candles`, `index_candles` | ніколи: фічі моделі їх не читають (потік ордерів — лише дослідження, рішення 0060) |
| будь-який | невідомий набір джерел моделі (немає чи зіпсовано `recipe.feature_columns`, `model_data_sources` → `ValueError`): усі `GAP_SOURCES` на повному вікні — fail-closed, як до T4.9 |

Funding рядків у `data_gaps` не має: свіжість ставки (`[T − 8 год, T)`) перевіряє цикл бота з самих подій. `rule_only`
читає лише свічки. Невирівняний на годину `T` для моделі з деривативами — `ValueError` у `derivative_window`, і gate
відмовляє `RISK_ERROR`. Таймфрейм прогалини не фільтрується (суворіше). Testnet-бот, як і раніше, читає `data_gaps`
mainnet свого символу (b2 §5).

## Монітор лімітів (`monitor.py`, T4.2)

ТЗ §8.5, документ блоку `docs/architecture/b1-trading-loop.md` §6.1, рішення 0029, 0031, 0038.

| Що | Як |
| --- | --- |
| Коли | лише на узгодженому знімку `EquityRecorder` (`RECORDED`) і **в його транзакції** (`EquityRecorder(monitor=)`; у торговому процесі — `AccountStream(risk_monitor=)`, T5.1) |
| Статус | `risk_status_at_new_day` (доба знімка пізніша за `risk_status_changed_at_ms`), потім `next_risk_status` — ті самі функції, що в бектесті; `system_state` під `FOR UPDATE`, `version + 1`, `risk_events` `STATUS_CHANGE` (`RISK_MAX_DRAWDOWN`, `RISK_DAILY_LOSS`, `RISK_DAY_RESET`) |
| `HALTED` | у тій самій транзакції — `emergency_runs` (`RISK_HALTED`; активний запуск продовжується, `COMPLETED` — повертається на крок 2) і `emergency_run_id`; після коміту — `EmergencyWaker.wake` (T4.6). Крок 1 — спільна функція `app/protection/emergency.active_or_new_run` (та сама, що в PPM для `CRITICAL_ERROR`, T4.3) |
| `RESTRICTED` | боти акаунта (крім `STOPPED`) — `DAILY_LOSS` через `bot_status.add_pause_reason`, на кожному знімку; без закриття позицій (0038) |
| Нова доба | `NORMAL`, `DAILY_LOSS` знімається; `HALTED` лишається |
| `COOLDOWN` | `loss_streak` закритих позицій бота + `check_cooldown` на відкритті поточного бару; ставиться (`LIMIT_TRIGGERED` `RISK_COOLDOWN`) або знімається на кожному знімку |
| Збій даних | `ValueError` / `LookupError` (немає `system_state`, `risk_config`, зіпсовані якорі) — статус не змінюється, знімок пишеться, `block_entries` + CRITICAL `risk_monitor_failed`; збій БД — відкат знімка |
| `JOURNAL_BEHIND` | статус не змінюється; живий drawdown ≥ ліміту — CRITICAL `risk_drawdown_unconfirmed` (раз на 5 хв) |
| `release_halted` | вихід із `HALTED` у `NORMAL` лише після `RELEASED` Emergency Stop, з `audit_log` `risk.halted.release`; знімок з піком = початком дня = equity біржі (`confirmed_audit_id`) і статус — однією транзакцією. З API — `POST /risk/accounts/{id}/halt/release` після `RELEASE HALT <назва>` (T6.2 3/4) |
| `reanchor_equity` | перезакріплення при `equity_snapshots_stalled`, `audit_log` `risk.anchors.reset`, статус не змінюється. З API — `POST /risk/accounts/{id}/anchors/reset` після `RESET ANCHORS <назва>` |

Відмови ручних дій — `RiskReleaseRefused` (`not_halted`, `emergency_stop_active`, `confirmation_rejected`,
`system_state_missing`, `equity_not_positive`, `snapshot_clock`, `journal_behind` — гаманець біржі ≠ `cash_balance`
останнього запису журналу, `integrity_error`). Адаптер ручних дій — адаптер саме цього акаунта (реєстр торгового
процесу, T5.1/T6.2). Після коміту знімка збій дій монітора — CRITICAL (`risk_bot_pause_failed`,
`risk_monitor_apply_failed`), а не «знімок не вдався». Без монітора супервізор акаунта пише `risk_monitor_absent`.
Вхід, допущений gate за мить до зміни статусу, не стає `SUBMITTING`: `begin_submission` читає `system_state` під
`FOR SHARE` (`app/trading/README.md`). Писати `system_state.risk_status` може лише цей модуль
(статичний тест). `RiskGate` додатково відмовляє `RISK_EQUITY_STALE` (`wallet_moved_since_snapshot`), коли гаманець біржі
≠ гаманцю останнього знімка: інакше депозит між знімками маскував би денний збиток.

## Значення за замовчуванням

Частки — часткою від 1 (`0.005` = 0,5%), плече — множником. З ТЗ §8.2 і `cost_model` §5.4, у бік більшого ризику не зрушені:

| Поле | Значення |
| --- | --- |
| `taker_fee_rate`, `maker_fee_rate` | `0.000605` — фактична ставка taker на Bybit Demo (рішення 0056, T2.22; без рішення власника не знижувати). Maker = taker: знижку біржі не вигадуємо; post-only у v1 вимкнено |
| `slippage_entry_atr`, `slippage_sl_atr`, `slippage_tp_atr` | `0.05`, `None` → 2× входу, `0.05` |
| фіксовані bps slippage | `0` (у прикладі ТЗ їх немає; поля є) |
| `risk_per_trade_pct` | `0.005`, стеля `0.02` |
| `max_leverage` | `3` (задати можна до 100, дефолт лишається 3) |
| `max_open_positions`, `max_total_exposure_pct` | `3`, `1.5` |
| `daily_loss_limit_pct`, `max_drawdown_pct` | `0.02`, `0.10` |
| `max_consecutive_losses`, `cooldown_bars`, `max_trades_per_day` | `4`, `8`, `10` |
| `min_liq_distance_sl_multiple`, `max_slippage_bps` | `2` (строго більше 1: оцінка ліквідації не покриває комісію закриття), `15` |
| `min_equity_usd`, `max_notional_per_symbol_usd` | без дефолта (ТЗ: «задається») |
| `max_funding_rate_abs` | `None` — перевірка вимкнена |
| `DEFAULT_MAX_SIGNAL_AGE_MS` | `5000`; рівно 5000 мс сигнал ще свіжий |

`CostModel.scaled(factor)` лише збільшує витрати (`factor` ≥ 1). Множаться комісії і slippage, не сира відстань `|entry − stop|`. Стрес бектесту — `scaled(2)`.

## Коди причин

`RISK_MIN_EQUITY`, `RISK_MAX_DRAWDOWN`, `RISK_DAILY_LOSS`, `RISK_MAX_POSITIONS`, `RISK_MAX_TRADES_PER_DAY`, `RISK_COOLDOWN`, `RISK_FUNDING`, `RISK_MAX_SLIPPAGE`, `RISK_EXPOSURE`, `RISK_LIQ_DISTANCE`, `RISK_QTY_ZERO`, `RISK_BELOW_MIN_QTY`, `RISK_BELOW_MIN_NOTIONAL`, `RISK_PRICE_INVALID`, `RISK_STOP_INVALID`, `RISK_TARGET_INVALID`, `TIME_STOP`. Усі проходять CHECK `risk_events.reason_code`. `TIME_STOP` — не відмова входу, а сигнал закрити позицію.

Pre-trade перевірки `RiskGate` (ТЗ §8.4, Б1 §5; T4.1), бектест їх не повертає: `RISK_LOCK` (lock процесу),
`RISK_BOT_NOT_RUNNING`, `RISK_EMERGENCY_STOP`, `RISK_HALTED`, `RISK_RESTRICTED`, `RISK_HOST_MISMATCH`,
`RISK_RECONCILE_PENDING` (покоління звірки не підтверджене цим процесом), `RISK_SIGNAL_STALE`, `RISK_SIGNAL_INVALID`,
`RISK_MODEL_STATUS`, `RISK_DATA_GAP`, `RISK_CLOCK`, `RISK_INSTRUMENT`, `RISK_UNPROTECTED`, `RISK_RISK_LIMIT_TIER`
(номінал вище межі тиру 1), `RISK_UNRESOLVED_ORDER`, `RISK_RECONCILE_STALE`, `RISK_EQUITY_STALE`, `RISK_CONFIG`
(немає чи зіпсований `risk_config`), `RISK_ERROR` (будь-який непередбачений виняток).

## Таблиці БД

Усе — окремо для кожного акаунта (`account_id` обов'язковий, ТЗ §8.1).

- `risk_config` — версії лімітів, **append-only** (тригер): `UNIQUE (account_id, version)`, чинна — найбільша
  версія; `params` (JSONB, схема — `RiskLimits`, T2.2; запис і підтвердження послаблення — T4.1). `RiskLimits` строга
  (strict; `description` кожного поля, default і діапазони — єдине джерело для OpenAPI `/risk` і довідки UI, T6.1): писати `model_dump_json()` (Decimal — рядками, без float), читати `model_validate_json()`; `model_validate`
  на dict з JSONB відхиляє рядки і float. `loosening` → обов'язковий `confirmed_audit_id`
  (підтверджений запис `audit_log` цього акаунта з дією `risk.config.loosen`, тригер
  `ctb_require_confirmed_audit()`; один запис — одна версія).
- `risk_events` — `kind` `REJECT`/`LIMIT_TRIGGERED`/`STATUS_CHANGE`, `reason_code` (`^[A-Z][A-Z0-9_]*$`,
  напр. `RISK_DAILY_LOSS`), `bot_id` (бот того самого акаунта), `signal_id` (сигнал того самого бота), `details`,
  `ts_ms`.
- `system_state` — рядок на акаунт: `risk_status` `NORMAL`/`RESTRICTED`/`HALTED`, `emergency_run_id` (Emergency Stop
  активний ⇔ не NULL; складений FK — запуск того самого акаунта), `last_reconcile_at_ms`, `version`;
  `risk_status_changed_at_ms` — остання зміна статусу (`RESTRICTED` знімається на пізнішій добі UTC),
  `halt_release_audit_id` — підтвердження виходу з `HALTED` (міграція 0010). Рядок створює тригер
  `ctb_account_system_state()` при вставці акаунта; TRUNCATE заборонений, DELETE — лише каскадом з акаунтом без історії.
  Тригер `ctb_system_state_guard()`: вхід у `HALTED` — лише з `emergency_run_id` (`HALTED` без запуску Emergency Stop
  неможливий); вихід — лише в `NORMAL`, після `RELEASED` Emergency Stop, з новим підтвердженим записом `audit_log`
  `risk.halted.release` того самого акаунта, не старшим за вхід у `HALTED` (один запис — один вихід); `account_id`
  незмінний. Міграція 0011: вихід із `HALTED` — лише без жодного не-`RELEASED` запуску акаунта; новий
  `emergency_run_id` — лише активний запуск, а запуск, що ще не `RELEASED`, не відв'язати; поки `HALTED`,
  `risk_status_changed_at_ms` незмінний.
- `emergency_runs` — `trigger` `UI`/`RISK_HALTED`/`CRITICAL_ERROR`/`TELEGRAM`, `group_id` («Зупинити все»),
  `status` `RUNNING` → `COMPLETED` (цільовий стан досягнуто) → `RELEASED` (вихід вручну: потрібні `released_at_ms` і
  `confirmed_audit_id` — підтверджений запис цього акаунта з дією `emergency.release`, один запис — один вихід), `current_step` 1…6, `report`. Частковий
  `UNIQUE (account_id) WHERE status <> 'RELEASED'`: новий тригер при `COMPLETED`-запуску продовжує той самий запуск.
- `emergency_steps` — `UNIQUE (run_id, step_no, attempt)`, `status` `STARTED`/`SUCCEEDED`/`FAILED`,
  `finished_at_ms` заданий ⇔ не `STARTED`.
- `equity_snapshots` — `UNIQUE (account_id, ts_ms)`; `equity`, `wallet_balance`, `unrealized_pnl`, `peak_equity`
  (≥ `equity`), `day_start_equity` (USDT, з біржі); `ledger_cursor_id` (міграція 0007) — останній врахований рядок
  журналу, складений FK `(ledger_cursor_id, account_id) → ledger (id, account_id)` (лише свій акаунт);
  `confirmed_audit_id` (міграція 0010) — знімок, перезакріплений людиною (пік і початок дня = equity без звірки з
  журналом): підтверджений `audit_log` того самого акаунта з дією `risk.anchors.reset` або (лише поки акаунт у
  `HALTED`) `risk.halted.release`; пік = початок дня = equity (тригер `ctb_equity_reanchor_guard()`, 0010/0011; один
  запис — один знімок).
- `ledger` — **append-only**; `UNIQUE (account_id, event_id, kind)`, `kind` `FEE`/`FUNDING`/`REALIZED_PNL`/
  `DEPOSIT`/`WITHDRAWAL`, `amount` зі знаком (`DEPOSIT > 0`, `WITHDRAWAL < 0`), `currency`, `symbol` (канонічний
  або NULL), `ts_ms`; `cash_balance` — гаманець після запису журналу (0007, перевірка «журнал наздогнав баланс»);
  `UNIQUE (id, account_id)` — ціль курсора знімка (0007).

Схема створюється міграціями `migrations/versions/0001_initial_schema.py`, `0007_equity_ledger_cursor.py`, `0010_risk_status_guards.py` і `0011_risk_status_guards_tighten.py`; обмеження й тригери перевіряють `tests/db/test_constraints.py`, `tests/db/test_guards.py`, `tests/db/test_risk_status_guards.py` і `tests/db/test_migrations.py`.


## Стан реалізації

| Задача | Статус | Що зроблено |
| --- | --- | --- |
| T0.4 | `[x]` | таблиці ризику, Emergency Stop, `equity_snapshots`, `ledger` |
| T2.2 | `[x]` | модель витрат, `calc_position_size()`, чисті ліміти |
| T3.4 | `[x]` | `ledger` з журналу біржі, `equity_snapshots` з корекцією піку й початку дня (`EquityRecorder`) |
| T4.1 | `[x]` | `RiskGate` і pre-trade перевірки: версії `risk_config` (`config.py`), коди причин, `gate.py`, `permit.py`, примус допуску в `order_state` / `submission` (рішення 0036) |
| T4.2 | `[x]` | Ліміти рахунку та статуси Risk Engine |

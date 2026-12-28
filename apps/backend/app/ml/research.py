"""Дослідницький прогін на ринкових даних з БД (T2.14, T2.20; ТЗ §5А.3 п. 2–10, 13, §5А.11; T2.12 (а), (б)).

`python -m app.ml.research iteration-one [--variant …]`:

1. Читає з БД свічки 1h, mark, funding, деривативи і кеш інструментів (`demo`) для `TRADING_SYMBOL` і
   `RESEARCH_SYMBOLS` (`load_research_inputs`). Дані заздалегідь качає воркер: `python -m app.jobs.enqueue market-data`.
2. Нова розбивка: спільне вікно свічок усіх символів, hold-out — останні 20% (запечатаний), фолди walk-forward
   подовжуються за найрідшим кандидатом `PRIMARY_CANDIDATES`.
3. `run_iteration_one`: каталог бейзлайнів і кандидатів → вибір 1–2 правил → meta-експеримент на кожне → перегляд
   Gate G1 без запису. Кожна спроба — у журналі лінії, тож N для DSR росте з кожним запуском: запускати свідомо.
4. Звіт для людини — Markdown у `docs/research/` (шлях — у лозі `research_report_written`, `logs/research/`).

`python -m app.ml.research iteration-two --variant …` (T2.20): ті самі дані й та сама розбивка, що в ітерації 1 цього
варіанта; звіт ітерації 1 відновлюється з журналу (`iteration_one_from_journal`: рівно один каталог на тих самих фолдах,
таргеті, витратах, символах і seed і його meta-спроби, перегляди G1 — на поточному журналі). Ітерація 2
(`run_iteration_two`, пряме 3-класове прогнозування) — лише варіант, обраний після ітерації 1 (`ITERATION_TWO_VARIANTS`,
рішення 0025), лише якщо ітерація 1 не пройшла G1, hold-out лінії ще не відкривали й ітерацію 2 на цих фолдах ще не
проганяли; інакше код 16 без запису (`REFUSAL_HINTS`). Одна спроба `direct` у журналі лінії.

`python -m app.ml.research derivatives [--trading-symbol …]` (T2.24, рішення 0057): дослідження правил з даних
деривативів на варіанті B (`DERIVATIVES_VARIANTS`) тієї самої лінії й тих самих фолдів. Історії несуть ряди funding і
OI (`load_research_inputs(derivatives=True)`), `run_derivatives_research` пише каталог `always_flat` +
`funding_extreme`, а якщо правило строго над `always_flat` — meta-модель (без Optuna) і `rule_only` у власних стадіях
журналу. Повтор на тих самих фолдах, відкритий відрізок і бюджет (≤ 4 спроби деривативів на лінію, N ≤ 40) — код 17 без
запису (`DERIVATIVES_REFUSAL_HINTS`). Допуск, артефакт і live для цих правил відмовляють: навіть пройдений G1 — лише
окрема задача до hold-out.

`python -m app.ml.research order-flow [--trading-symbol …]` (T2.27, рішення 0060): етап 1 дослідження потоку ордерів на
варіанті B (`ORDER_FLOW_VARIANTS`) тієї самої лінії й тих самих фолдів. `SymbolData` несуть години `order_flow_hourly`
(`load_research_inputs(order_flow=True)`), `run_order_flow_research` пише `direct` і meta на правилі лінії
(`ORDER_FLOW_META_RULES`) з рецептом журналу у власних стадіях і рахує умову етапу 2 з журналу.
`python -m app.ml.research order-flow-optuna [--trading-symbol …]` — етап 2: лише якщо meta етапу 1 виконала умову,
Optuna (межі §5А.7) до 30 точок на лінію (`run_order_flow_search`); перерваний пошук продовжується тією самою командою.
Колонки не обрано, потік ордерів не покриває train фолду чи його прогалини викидають забагато рядків, повтор, відкритий
відрізок, бюджет (етап 1 — 2 спроби на лінію, N ≤ 42; етап 2 — 30 точок на лінію, N ≤ 102), немає етапу 1 чи його
сигналу — код 18 без запису (`ORDER_FLOW_REFUSAL_HINTS`). Скільки рядків викинуто за символом і фолдом — у звіті.
Допуск, артефакт і live для моделей з цими фічами відмовляють.

Hold-out не відкривається ніколи: рішення відкрити його приймає людина окремим викликом `open_holdout_after_recheck`
(ТЗ §5А.10, рішення 0074). На одній БД одночасно працює лише один прогін (advisory lock `RESEARCH_LOCK_ID`).

Рахунок бектесту — параметри дослідження, а не `risk_config` live: ризик на угоду, плече й ліміти — `RiskLimits`
за замовчуванням (ТЗ §8.2); `min_equity_usd` і `max_notional_per_symbol_usd`, які в ТЗ «задаються», — аргументи
команди з консервативними значеннями за замовчуванням.

Лінія — `--trading-symbol` (без прапорця — `TRADING_SYMBOL`), лише з `LINE_VARIANTS` і лише з дозволеними їй варіантами
(рішення 0025, 0026: BTC — baseline/A/B/C, ETH — B). Нова лінія бере запечатаний відрізок програми
(`program_sealed_holdout`), тож не бачить запечатаного року іншої. Звіт показує спроби лінії і N журналу (усі лінії).

Коди виходу: 0 — прогін завершено (незалежно від вердикту G1); 1 — необроблений виняток; 2 — аргументи (і варіант, не
дозволений лінії — до підключення до БД);
10 — інший прогін уже працює; 11 — БД недоступна; 12 — lock прогону втрачено до кінця (звіт з попередженням);
13 — даних бракує для розбивки; 14 — розбивку відхилено (зазвичай hold-out лінії вже зафіксований попереднім
прогоном, а нове вікно даних дає інший: повторний прогін лінії — рішення людини, T2.17); 15 — конфіг невалідний;
16 — ітерацію 2 не запущено: ітерації 1 цього варіанта в журналі немає, вона неоднозначна чи не збігається з даними,
пройшла G1, hold-out лінії вже відкривали або ітерацію 2 на цих фолдах уже прогнано; 17 — дослідження деривативів не
запущено: на цих фолдах уже прогнано, відрізок уже відкривали або план не вміщується в бюджет лінії чи журналу;
18 — стадію потоку ордерів не запущено (колонки, покриття, звірка прогалин застаріла, повтор, відрізок, бюджет, етап 1
або його сигнал, інші рядки чи дані, ніж в етапі 1).
"""

from __future__ import annotations

import argparse
import asyncio
import datetime as dt
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Final

from pydantic import ValidationError
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection

from app.core.clock import now_ms
from app.core.config import REPO_ROOT, Settings
from app.core.db import DB_ERRORS, create_engine, session_factory
from app.core.instance_lock import LOCK_NAMESPACE, RESEARCH_LOCK_ID
from app.core.logging import configure_logging, get_logger, shutdown_logging
from app.data.backfill import backfill_symbols
from app.ml.decision import ENTRY_RULE_WARMUP_FOLDS
from app.ml.features import HOUR_MS, OrderFlowGapsStale
from app.ml.models import ExperimentTrial
from app.ml.optuna_search import OptunaDataError, OptunaInputs, load_research_inputs
from app.ml.order_flow_columns import coverage_table
from app.ml.research_cycle import (
    CHANGE_LINE_OR_TIMEFRAME,
    DERIVATIVES_JOURNAL_LIMIT,
    DERIVATIVES_LINE_BUDGET,
    DERIVATIVES_SEPARATE_TASK,
    DERIVATIVES_STOP,
    ITERATION_TWO,
    ORDER_FLOW_DIRECT_SEARCH,
    ORDER_FLOW_JOURNAL_LIMIT,
    ORDER_FLOW_MIN_POSITIVE_FOLDS,
    ORDER_FLOW_OPTUNA,
    ORDER_FLOW_OPTUNA_LINE_BUDGET,
    ORDER_FLOW_SEPARATE_TASK,
    ORDER_FLOW_STAGE_ONE_JOURNAL_LIMIT,
    ORDER_FLOW_STAGE_ONE_TRIALS,
    ORDER_FLOW_STOP,
    WAIT_FOR_HUMAN_HOLDOUT,
    DerivativesRefused,
    DerivativesReport,
    IterationOneReport,
    IterationTwoReport,
    JournalMismatch,
    OrderFlowRefused,
    OrderFlowReport,
    OrderFlowSearchReport,
    RuleResult,
    SessionFactory,
    StageTwoSignal,
    direct_runs_on_same_folds,
    iteration_one_from_journal,
    run_derivatives_research,
    run_iteration_one,
    run_iteration_two,
    run_order_flow_research,
    run_order_flow_search,
)
from app.ml.score_quality import ScoreQuality
from app.ml.statistics import (
    DSR_MIN,
    G1_COST_FACTOR,
    G1_DSR,
    G1_ENTRY_RULE,
    G1_EVALUATED_FOLDS,
    G1_FILTER,
    G1_FOLD_SHARE,
    G1_MEDIAN_PF,
    G1_MIN_TRADES_FOLD,
    G1_MIN_TRADES_TOTAL,
    G1_PBO,
    G1_STRESS,
    MEDIAN_PF_MIN,
    MIN_EVALUATED_FOLDS,
    MIN_OOS_TRADES,
    PBO_MAX,
    PROFITABLE_FOLD_SHARE,
    FoldOutcome,
    GateThresholds,
    fold_outcomes_from_metrics,
)
from app.ml.strategy import RuleReport, StrategyComparison, SymbolHistory
from app.ml.trade_sim import TargetParams
from app.ml.validation import (
    H4_MS,
    TIMEFRAME_NAMES,
    OrderFlowCoverage,
    ResearchSplit,
    SplitLeakError,
    journal_trial_count,
    line_trial_count,
    program_sealed_holdout,
    sealed_holdout,
)
from app.risk.costs import CostModel
from app.risk.limits import RiskLimits

EXIT_OK: Final = 0
EXIT_UNCAUGHT: Final = 1
EXIT_USAGE: Final = 2
EXIT_LOCK_HELD: Final = 10
EXIT_DB_UNAVAILABLE: Final = 11
EXIT_LOCK_LOST: Final = 12
EXIT_DATA: Final = 13
EXIT_SPLIT_REJECTED: Final = 14
EXIT_CONFIG_INVALID: Final = 15
EXIT_ITERATION_TWO_REFUSED: Final = 16
EXIT_DERIVATIVES_REFUSED: Final = 17
EXIT_ORDER_FLOW_REFUSED: Final = 18

COMMAND_ITERATION_ONE: Final = "iteration-one"
COMMAND_ITERATION_TWO: Final = "iteration-two"
COMMAND_DERIVATIVES: Final = "derivatives"
COMMAND_ORDER_FLOW: Final = "order-flow"
COMMAND_ORDER_FLOW_OPTUNA: Final = "order-flow-optuna"
ORDER_FLOW_COMMANDS: Final = frozenset({COMMAND_ORDER_FLOW, COMMAND_ORDER_FLOW_OPTUNA})
REPORT_DIR: Final = REPO_ROOT / "docs" / "research"
# Параметри рахунку бектесту за замовчуванням (не live). Розмір угоди задає ризик 0,5% (ТЗ §8.2), тож межа номіналу
# символу з запасом не обмежує угоди на 10 000 USDT; підтримуюча маржа 1% — консервативніша за 0,5% першого тиру BTC.
DEFAULT_SEED: Final = 1
DEFAULT_INITIAL_EQUITY: Final = Decimal("10000")
DEFAULT_MAINTENANCE_MARGIN_RATE: Final = Decimal("0.01")
DEFAULT_MIN_EQUITY_USD: Final = Decimal("1000")
DEFAULT_MAX_NOTIONAL_PER_SYMBOL_USD: Final = Decimal("50000")

REASON_TEXT: Final[Mapping[str, str]] = {
    G1_MIN_TRADES_FOLD: "у якомусь оціненому фолді менше мінімуму угод торгового символу",
    G1_MIN_TRADES_TOTAL: f"менше {MIN_OOS_TRADES} угод торгового символу на оцінених фолдах",
    G1_EVALUATED_FOLDS: (f"оцінених фолдів (без {ENTRY_RULE_WARMUP_FOLDS} прогрівних) менше {MIN_EVALUATED_FOLDS}"),
    G1_MEDIAN_PF: f"медіана profit factor фолдів нижча за {MEDIAN_PF_MIN}",
    G1_FOLD_SHARE: f"прибуткових фолдів менше {(PROFITABLE_FOLD_SHARE * 100).normalize():f}%",
    G1_COST_FACTOR: "фолди пораховано не з базовими витратами",
    G1_STRESS: "результат не витримує подвоєння комісій і slippage",
    G1_FILTER: "ML-фільтр не кращий за правило без фільтра",
    G1_ENTRY_RULE: "правило входу не оцінене лише минулими фолдами (або не підігнане)",
    G1_DSR: f"DSR < {DSR_MIN}: результат пояснюється кількістю спроб, а не перевагою",
    G1_PBO: f"PBO ≥ {PBO_MAX}: вибір найкращої конфігурації нестабільний",
}
NEXT_STEP_TEXT: Final[Mapping[str, str]] = {
    ITERATION_TWO: (
        "Жодне правило не пройшло перегляд G1. За ТЗ §5А.11 далі — ітерація 2 (пряме 3-класове прогнозування) "
        "на тих самих фолдах, або зміна таймфрейму/таргета. Hold-out не відкривати."
    ),
    WAIT_FOR_HUMAN_HOLDOUT: (
        "Хоча б одне правило пройшло перегляд G1 на порогах ТЗ. Рішення відкрити hold-out (≤ 2 відкриттів на лінію) "
        "приймає людина окремим викликом `open_holdout_after_recheck`; спершу — модель допуску (`fit_frozen_meta`)."
    ),
    CHANGE_LINE_OR_TIMEFRAME: (
        "Ітерація 2 теж не пройшла перегляд G1. За ТЗ §5А.11 далі — інший торговий символ або таймфрейм, а після 2–3 "
        "розумних ітерацій без переваги — висновок «моделі для торгівлі немає». Hold-out не відкривати."
    ),
    DERIVATIVES_STOP: (
        "Правила з даних деривативів не пройшли перегляд G1 на цій лінії (або правило не обійшло «завжди FLAT»): "
        "лінія зупиняється. Якщо так на обох лініях — висновок «переваги в позиціонуванні деривативів на цьому "
        "таргеті немає»; наступне дослідження — лише з новими даними окремим рішенням (рішення 0057, розділ 4). "
        "Hold-out не відкривати."
    ),
    DERIVATIVES_SEPARATE_TASK: (
        "Хоча б одна спроба пройшла перегляд G1 на порогах ТЗ. Допуск, артефакт і live для правил деривативів "
        "відмовляють (рішення 0057): до hold-out — окрема задача (live-дані деривативів у `primary_side`, торговий "
        "шлях R3, 4h у live). Hold-out не відкривати."
    ),
    ORDER_FLOW_STOP: (
        "Потік ордерів не дав сигналу на цій лінії (умову етапу 2 не виконано або G1 не пройдено): лінія зупиняється. "
        "Якщо так на обох лініях — висновок «переваги в потоці ордерів на цьому таргеті немає», задачі live не "
        "відкриваються (рішення 0060, розділ 5). Hold-out не відкривати."
    ),
    ORDER_FLOW_OPTUNA: (
        "Meta з потоком ордерів виконала умову етапу 2 (рішення 0060, розділ 4): далі — `python -m app.ml.research "
        f"order-flow-optuna` для цієї лінії, не більше {ORDER_FLOW_OPTUNA_LINE_BUDGET} точок. Hold-out не відкривати."
    ),
    ORDER_FLOW_DIRECT_SEARCH: (
        "Умову етапу 2 виконав лише `direct`: пошуку Optuna для `direct` немає (рішення власника 2026-12-22) — його "
        "додає окрема робота за рішенням власника. Hold-out не відкривати."
    ),
    ORDER_FLOW_SEPARATE_TASK: (
        "Спроба пройшла перегляд G1 на порогах ТЗ. Допуск, артефакт і live для моделей з фічами потоку ордерів "
        "відмовляють (рішення 0060, розділ 5): до hold-out — окрема задача live (колектор `publicTrade`, звірка годин "
        "з архівом ≥ 7 діб, 4h у live). Hold-out не відкривати."
    ),
}

_LOG = get_logger("app.ml.research")


class ResearchLockHeld(Exception):
    """Інший дослідницький прогін на цій БД ще працює."""


class IterationTwoRefused(Exception):
    """Ітерацію 2 не запущено (код 16) — до будь-якого запису. `kind` вибирає підказку людині.

    `missing` / `ambiguous` / `inconsistent` / `repeated` — з `JournalMismatch`; `passed` — ітерація 1 пройшла
    перегляд G1; `holdout_opened` — hold-out лінії вже відкривали.
    """

    def __init__(self, kind: str, message: str) -> None:
        super().__init__(message)
        self.kind = kind


REFUSAL_HINTS: Final[Mapping[str, str]] = {
    "missing": "спершу python -m app.ml.research iteration-one з тим самим --variant і --seed (ТЗ §5А.3 п. 13)",
    "ambiguous": "ітерацію 1 прогнали кілька разів на тих самих фолдах: який прогін брати — рішення людини",
    "inconsistent": "журнал не збігається з даними прогону: розібратись; iteration-one повторно не запускати (+N)",
    "repeated": "ітерацію 2 цього варіанта вже прогнано: повтор з іншим seed — прихований вибір, лише новим рішенням",
    "passed": "ітерація 1 пройшла перегляд G1: далі — рішення людини про hold-out (T2.18), не ітерація 2",
    "holdout_opened": "hold-out лінії вже відкривали: нова ітерація після відкриття — підгонка під нього",
}
# Підказки до коду 17 (`DerivativesRefused.kind`, рішення 0057).
DERIVATIVES_REFUSAL_HINTS: Final[Mapping[str, str]] = {
    "repeated": "дослідження деривативів на цих фолдах уже прогнано: повтор з іншим seed — прихований вибір",
    "holdout_opened": "hold-out відрізка вже відкривали: дослідження після перегляду — підгонка під нього",
    "budget_line": (
        f"бюджет лінії — {DERIVATIVES_LINE_BUDGET} спроби деривативів (рішення 0057): більше — лише новим рішенням"
    ),
    "budget_journal": (
        f"N журналу після прогону — не більше {DERIVATIVES_JOURNAL_LIMIT} (рішення 0057): більше — лише новим рішенням"
    ),
}


# Підказки до коду 18 (`OrderFlowRefused.kind`, рішення 0060).
ORDER_FLOW_REFUSAL_HINTS: Final[Mapping[str, str]] = {
    "columns_not_chosen": (
        "колонки, що поступаються потоку ордерів, ще не обрано: python -m app.ml.order_flow_columns, результат — у "
        "рішення 0060 і ORDER_FLOW_REPLACED_PRICE_COLUMNS"
    ),
    "choice_mismatch": (
        "колонки обрано на іншому вікні або символах: python -m app.ml.order_flow_columns, далі — порядок звірки в "
        "рішенні 0060, розділ 3"
    ),
    "not_covered": (
        "немає рядків годин потоку ордерів або прогалини викидають забагато рядків. Прогалина на весь ряд — потік "
        "завантажено раніше за свічки: python -m app.jobs.enqueue order-flow перезвірить завантажені доби без нового "
        "завантаження. Втрати за символом і фолдом — python -m app.ml.order_flow_columns --coverage. Меж не змінювати: "
        "лише новим рішенням (рішення 0060, розділ 4)"
    ),
    "gaps_stale": (
        "свічку або годину потоку змінено після звірки: python -m app.jobs.enqueue order-flow звірить завантажені доби "
        "без нового завантаження й запише прогалину, потім — та сама команда (рішення 0060, розділ 4)"
    ),
    "repeated": "етап на цих фолдах уже прогнано (або пошук пройшов бюджет): повтор — прихований вибір",
    "holdout_opened": "hold-out відрізка вже відкривали: дослідження після перегляду — підгонка під нього",
    "budget_line": "план не вміщується в бюджет лінії рішення 0060: більше — лише новим рішенням",
    "budget_journal": (
        f"N журналу — не більше {ORDER_FLOW_STAGE_ONE_JOURNAL_LIMIT} після етапу 1 і {ORDER_FLOW_JOURNAL_LIMIT} після "
        "етапу 2 (рішення 0060): більше — лише новим рішенням"
    ),
    "missing": "спершу python -m app.ml.research order-flow з тим самим --trading-symbol і --seed",
    "inconsistent": (
        "журнал етапу 1 або пошуку не збігається з прогоном: передати ті самі --seed, капітал, маржу й ліміти, що в "
        "етапі 1; якщо інші рядки чи дані — БД змінилась після етапу 1, розібратись; "
        "order-flow повторно не запускати (+N)"
    ),
    "no_signal": "етап 1 не виконав умови етапу 2: Optuna не запускається, лінія зупиняється (рішення 0060)",
    "direct_search_missing": "умову виконав лише direct: пошук для direct — окрема робота за рішенням власника",
}


@dataclass(frozen=True, slots=True)
class IterationTwoRun:
    """Ітерація 2 і що з журналу треба людині: відновлена ітерація 1, фолди спроби `direct` (торговий символ)."""

    after: IterationOneReport
    report: IterationTwoReport
    folds: tuple[FoldOutcome, ...]
    n_observations: tuple[int, ...]
    flat_rows: tuple[int, ...]


def research_limits(*, min_equity_usd: Decimal, max_notional_per_symbol_usd: Decimal) -> RiskLimits:
    """Ліміти бектесту: значення ТЗ §8.2 за замовчуванням і дві обов'язкові межі з аргументів."""
    return RiskLimits(min_equity_usd=min_equity_usd, max_notional_per_symbol_usd=max_notional_per_symbol_usd)


async def run(settings: Settings, args: argparse.Namespace) -> int:
    line = args.trading_symbol or settings.trading_symbol
    allowed = LINE_VARIANTS.get(line, ())
    if args.variant not in allowed:
        # Лінія і варіанти — лише зафіксовані рішеннями 0025, 0026: інший символ чи таргет — прихований вибір.
        _LOG.error("research_variant_refused", trading_symbol=line, variant=args.variant, allowed=list(allowed))
        return EXIT_USAGE
    try:
        url = settings.database_url()
    except ValueError:
        _LOG.error("research_config_invalid", reason="POSTGRES_APP_PASSWORD")
        return EXIT_CONFIG_INVALID
    engine = create_engine(url)
    try:
        async with engine.connect() as lock_connection:
            await _take_lock(lock_connection)
            sessions = session_factory(engine)
            symbols = backfill_symbols(trading_symbol=line, research_symbols=settings.research_symbols)
            limits = research_limits(
                min_equity_usd=args.min_equity_usd, max_notional_per_symbol_usd=args.max_notional_per_symbol_usd
            )
            chosen = VARIANTS[args.variant]
            target = chosen.target
            costs = CostModel()
            bar_ms = chosen.bar_ms
            started = now_ms()
            async with sessions() as session:
                # Свій відрізок лінії, а для нової лінії — спільний відрізок програми (рішення 0026).
                sealed = await sealed_holdout(session, line)
                program = await program_sealed_holdout(session)
            if sealed is not None and program is not None and sealed != program:
                raise SplitLeakError("запечатаний відрізок лінії не збігається з відрізком програми (рішення 0026)")
            sealed = sealed or program
            _LOG.info(
                "research_loading",
                symbols=list(symbols),
                trading_symbol=line,
                variant=args.variant,
                timeframe=TIMEFRAME_NAMES[bar_ms],
                target={
                    "tp_atr": str(target.tp_atr_mult),
                    "sl_atr": str(target.sl_atr_mult),
                    "horizon_bars": target.horizon_bars,
                },
                sealed_holdout=None if sealed is None else list(sealed),
            )
            inputs = await load_research_inputs(
                sessions,
                symbols=symbols,
                trading_symbol=line,
                limits=limits,
                initial_equity=args.initial_equity,
                maintenance_margin_rate=args.maintenance_margin_rate,
                seed=args.seed,
                target=target,
                costs=costs,
                bar_ms=bar_ms,
                # Лінія з експериментами вже має запечатаний hold-out: нове вікно мусить його повторити (рішення 0025).
                data_to_ms=None if sealed is None else sealed[1],
                # Ряди funding і OI для правил рішення 0057 — лише цій команді: вони входять у `data_hash` історій.
                derivatives=args.command == COMMAND_DERIVATIVES,
                # Години потоку ордерів (рішення 0060) — лише стадії `order_flow`: колонки інших стадій не змінюються.
                order_flow=args.command in ORDER_FLOW_COMMANDS,
            )
            if sealed is not None and (inputs.split.holdout_from_ms, inputs.split.holdout_to_ms) != sealed:
                raise SplitLeakError("розбивка не відтворює запечатаний hold-out лінії")
            _LOG.info(
                "research_split_ready",
                folds=len(inputs.split.folds),
                data_from_ms=inputs.split.data_from_ms,
                holdout_from_ms=inputs.split.holdout_from_ms,
            )
            outcome: IterationOneReport | IterationTwoRun | DerivativesReport | OrderFlowReport | OrderFlowSearchReport
            if args.command == COMMAND_ORDER_FLOW:
                outcome = await run_order_flow_research(
                    sessions,
                    inputs.histories,
                    split=inputs.split,
                    trading_symbol=line,
                    limits=limits,
                    initial_equity=args.initial_equity,
                    maintenance_margin_rate=args.maintenance_margin_rate,
                    seed=args.seed,
                    costs=costs,
                    params=target,
                    feature_data=inputs.feature_data,
                )
            elif args.command == COMMAND_ORDER_FLOW_OPTUNA:
                outcome = await run_order_flow_search(
                    sessions,
                    inputs.histories,
                    split=inputs.split,
                    trading_symbol=line,
                    limits=limits,
                    initial_equity=args.initial_equity,
                    maintenance_margin_rate=args.maintenance_margin_rate,
                    seed=args.seed,
                    costs=costs,
                    params=target,
                    feature_data=inputs.feature_data,
                )
            elif args.command == COMMAND_DERIVATIVES:
                outcome = await run_derivatives_research(
                    sessions,
                    inputs.histories,
                    split=inputs.split,
                    trading_symbol=line,
                    limits=limits,
                    initial_equity=args.initial_equity,
                    maintenance_margin_rate=args.maintenance_margin_rate,
                    seed=args.seed,
                    costs=costs,
                    params=target,
                    feature_data=inputs.feature_data,
                )
            elif args.command == COMMAND_ITERATION_TWO:
                outcome = await iteration_two(
                    sessions,
                    inputs,
                    trading_symbol=line,
                    limits=limits,
                    initial_equity=args.initial_equity,
                    maintenance_margin_rate=args.maintenance_margin_rate,
                    seed=args.seed,
                    target=target,
                    costs=costs,
                )
            else:
                outcome = await run_iteration_one(
                    sessions,
                    inputs.histories,
                    split=inputs.split,
                    trading_symbol=line,
                    limits=limits,
                    initial_equity=args.initial_equity,
                    maintenance_margin_rate=args.maintenance_margin_rate,
                    seed=args.seed,
                    costs=costs,
                    params=target,
                    feature_data=inputs.feature_data,
                )
            async with sessions() as session:
                n_line = await line_trial_count(session, line)
                n_journal = await journal_trial_count(session)
            lock_held = await _lock_still_held(lock_connection)
    except ResearchLockHeld:
        _LOG.error("research_lock_held", hint="інший прогін python -m app.ml.research ще працює")
        return EXIT_LOCK_HELD
    except IterationTwoRefused as exc:
        _LOG.error(
            "research_iteration_two_refused",
            kind=exc.kind,
            error=str(exc),
            hint=REFUSAL_HINTS.get(exc.kind, ""),
        )
        return EXIT_ITERATION_TWO_REFUSED
    except DerivativesRefused as exc:
        _LOG.error(
            "research_derivatives_refused",
            kind=exc.kind,
            error=str(exc),
            hint=DERIVATIVES_REFUSAL_HINTS.get(exc.kind, ""),
        )
        return EXIT_DERIVATIVES_REFUSED
    except OrderFlowRefused as exc:
        _LOG.error(
            "research_order_flow_refused",
            kind=exc.kind,
            error=str(exc),
            hint=ORDER_FLOW_REFUSAL_HINTS.get(exc.kind, ""),
        )
        return EXIT_ORDER_FLOW_REFUSED
    except OrderFlowGapsStale as exc:
        # Відмова завантажувача: до стадії й журналу не дійшло.
        _LOG.error(
            "research_order_flow_refused",
            kind="gaps_stale",
            error=str(exc),
            hint=ORDER_FLOW_REFUSAL_HINTS["gaps_stale"],
        )
        return EXIT_ORDER_FLOW_REFUSED
    except OptunaDataError as exc:
        _LOG.error(
            "research_data_insufficient", error=str(exc), hint="docs/runbooks/getting-started.md, розділ 7, код 13"
        )
        return EXIT_DATA
    except SplitLeakError as exc:
        # Розбивка не відтворює запечатаний hold-out лінії або create_experiment його відхилив. Раннер ріже дані по
        # кінцю запечатаного вікна (рішення 0025), тож це означає зміну даних на початку вікна чи витік — розібратись.
        _LOG.error("research_split_rejected", error=str(exc), hint="docs/runbooks/getting-started.md, крок 5А.3")
        return EXIT_SPLIT_REJECTED
    except DB_ERRORS as exc:
        _LOG.error("research_db_unavailable", error_type=type(exc).__name__)
        return EXIT_DB_UNAVAILABLE
    finally:
        await engine.dispose()
    finished = now_ms()
    variant = (
        f"{args.variant}-{TIMEFRAME_NAMES[bar_ms]}-tp{_fmt_mult(target.tp_atr_mult)}"
        f"-sl{_fmt_mult(target.sl_atr_mult)}-h{target.horizon_bars}"
    )
    path = args.report or REPORT_DIR / f"{_date(finished)}-{args.command}-{_slug(line)}-{variant}.md"
    if isinstance(outcome, OrderFlowReport):
        markdown = render_order_flow(
            outcome,
            inputs,
            trading_symbol=line,
            n_line_trials=n_line,
            n_journal_trials=n_journal,
            initial_equity=args.initial_equity,
            target=target,
            costs=costs,
            started_ms=started,
            finished_ms=finished,
        )
        next_step = outcome.next_step
        passed = [rule.spec_name for rule in outcome.rules if rule.passed]
        hold_out_opened = outcome.hold_out_opened
        chosen_rules: list[str] = [rule.spec_name for rule in outcome.rules]
    elif isinstance(outcome, OrderFlowSearchReport):
        markdown = render_order_flow_search(
            outcome,
            inputs,
            trading_symbol=line,
            n_line_trials=n_line,
            n_journal_trials=n_journal,
            initial_equity=args.initial_equity,
            target=target,
            costs=costs,
            started_ms=started,
            finished_ms=finished,
        )
        next_step = outcome.next_step
        passed = [outcome.best.spec_name] if outcome.best is not None and outcome.best.passed else []
        hold_out_opened = outcome.hold_out_opened
        chosen_rules = [] if outcome.best is None else [outcome.best.spec_name]
    elif isinstance(outcome, DerivativesReport):
        markdown = render_derivatives(
            outcome,
            inputs,
            trading_symbol=line,
            n_line_trials=n_line,
            n_journal_trials=n_journal,
            initial_equity=args.initial_equity,
            target=target,
            costs=costs,
            started_ms=started,
            finished_ms=finished,
        )
        next_step = outcome.next_step
        passed = [rule.spec_name for rule in outcome.rules if rule.passed]
        hold_out_opened = outcome.hold_out_opened
        chosen_rules = [] if outcome.selection.chosen is None else [outcome.selection.chosen.name]
    elif isinstance(outcome, IterationTwoRun):
        markdown = render_iteration_two(
            outcome,
            inputs,
            trading_symbol=line,
            n_line_trials=n_line,
            n_journal_trials=n_journal,
            initial_equity=args.initial_equity,
            target=target,
            costs=costs,
            started_ms=started,
            finished_ms=finished,
        )
        next_step = outcome.report.next_step
        passed = [outcome.report.experiment.spec_name] if outcome.report.experiment.passed else []
        hold_out_opened = outcome.report.hold_out_opened
        chosen_rules = []
    else:
        markdown = render_iteration_one(
            outcome,
            inputs,
            trading_symbol=line,
            n_line_trials=n_line,
            n_journal_trials=n_journal,
            initial_equity=args.initial_equity,
            target=target,
            costs=costs,
            started_ms=started,
            finished_ms=finished,
        )
        next_step = outcome.next_step
        passed = [rule.spec_name for rule in outcome.rules if rule.passed]
        hold_out_opened = outcome.hold_out_opened
        chosen_rules = [spec.name for spec in outcome.selection.chosen]
    if not lock_held:
        # Спроби вже в журналі (N їх рахує), але звіт міг не побачити спроб паралельного прогону.
        markdown = (
            "> **Увага:** блокування прогону втрачено до кінця роботи — число спроб лінії у звіті може бути "
            "неповним; актуальне N рахує журнал.\n\n" + markdown
        )
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(markdown, encoding="utf-8")
    _LOG.info(
        "research_report_written",
        path=str(path),
        command=args.command,
        next_step=next_step,
        chosen=chosen_rules,
        passed=passed,
        n_line_trials=n_line,
        n_journal_trials=n_journal,
        duration_ms=finished - started,
        hold_out_opened=hold_out_opened,
    )
    if not lock_held:
        _LOG.error("research_lock_lost", path=str(path))
        return EXIT_LOCK_LOST
    return EXIT_OK


async def iteration_two(
    sessions: SessionFactory,
    inputs: OptunaInputs,
    *,
    trading_symbol: str,
    limits: RiskLimits,
    initial_equity: Decimal,
    maintenance_margin_rate: Decimal,
    seed: int,
    target: TargetParams,
    costs: CostModel,
) -> IterationTwoRun:
    """Ітерація 2 на розбивці ітерації 1 цього варіанта. Відмова (`IterationTwoRefused`) — до будь-якого запису.

    Звіт ітерації 1 — з журналу (`iteration_one_from_journal`: ті самі фолди, таргет, витрати, символи й seed), не з
    пам'яті й не з аргументів. Hold-out лінії вже відкривали, ітерація 1 пройшла перегляд G1 або ітерацію 2 на цих
    фолдах уже прогнано — ітерація 2 не запускається (ТЗ §5А.3 п. 13, §5А.10; T2.20).
    """
    async with sessions() as session:
        try:
            after = await iteration_one_from_journal(
                session,
                split=inputs.split,
                trading_symbol=trading_symbol,
                symbols=tuple(history.symbol for history in inputs.histories),
                seed=seed,
                target=target,
                costs=costs,
            )
            earlier = await direct_runs_on_same_folds(
                session, split=inputs.split, trading_symbol=trading_symbol, target=target, costs=costs
            )
        except JournalMismatch as exc:
            raise IterationTwoRefused(exc.kind, str(exc)) from exc
    if after.hold_out_opened:
        raise IterationTwoRefused("holdout_opened", "hold-out лінії вже відкривали")
    if after.next_step != ITERATION_TWO:
        raise IterationTwoRefused("passed", "ітерація 1 пройшла перегляд G1")
    if earlier:
        raise IterationTwoRefused("repeated", f"ітерацію 2 на цих фолдах уже прогнано: {', '.join(earlier)}")
    report = await run_iteration_two(
        sessions,
        inputs.histories,
        after=after,
        split=inputs.split,
        trading_symbol=trading_symbol,
        limits=limits,
        initial_equity=initial_equity,
        maintenance_margin_rate=maintenance_margin_rate,
        seed=seed,
        costs=costs,
        params=target,
        feature_data=inputs.feature_data,
    )
    async with sessions() as session:
        trial = await session.get(ExperimentTrial, report.experiment.trial_id)
    if trial is None:
        raise RuntimeError("спроби ітерації 2 немає в журналі після запису")
    return IterationTwoRun(
        after=after,
        report=report,
        folds=fold_outcomes_from_metrics(trial.metrics),
        n_observations=tuple(int(item) for item in trial.params.get("n_observations", ())),
        flat_rows=tuple(int(item) for item in trial.params.get("flat_rows", ())),
    )


async def _lock_still_held(connection: AsyncConnection) -> bool:
    """Чи цей сеанс досі тримає lock прогону (обрив з'єднання звільняє його мовчки)."""
    found = await connection.scalar(
        text(
            "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND classid = :namespace "
            "AND objid = :lock_id AND objsubid = 2 AND granted AND pid = pg_backend_pid()"
        ),
        {"namespace": LOCK_NAMESPACE, "lock_id": RESEARCH_LOCK_ID},
    )
    await connection.commit()
    return found == 1


async def _take_lock(connection: AsyncConnection) -> None:
    got = await connection.scalar(
        text("SELECT pg_try_advisory_lock(:namespace, :lock_id)"),
        {"namespace": LOCK_NAMESPACE, "lock_id": RESEARCH_LOCK_ID},
    )
    await connection.commit()
    if got is not True:
        raise ResearchLockHeld


def render_iteration_one(
    report: IterationOneReport,
    inputs: OptunaInputs,
    *,
    trading_symbol: str,
    n_line_trials: int,
    n_journal_trials: int,
    initial_equity: Decimal,
    target: TargetParams,
    costs: CostModel,
    started_ms: int,
    finished_ms: int,
) -> str:
    """Звіт людині українською. Лише числа з журналу/звіту циклу, без оцінок «добре/погано» поза порогами ТЗ."""
    split = inputs.split
    lines: list[str] = [
        f"# Ітерація 1 на ринкових даних — {trading_symbol}, {_date(finished_ms)}",
        "",
        "> Згенеровано `python -m app.ml.research iteration-one` (T2.14). "
        + ("Hold-out **відкривався**." if report.hold_out_opened else "Hold-out **не відкривався**.")
        + " Кожна спроба нижче вже записана в журнал лінії й рахується в N для DSR.",
        "",
        *_data_section(
            inputs,
            trading_symbol=trading_symbol,
            n_line_trials=n_line_trials,
            n_journal_trials=n_journal_trials,
            initial_equity=initial_equity,
            target=target,
            costs=costs,
            started_ms=started_ms,
            finished_ms=finished_ms,
        ),
    ]
    if report.comparison is not None:
        lines.extend(_comparison_section(report.comparison))
    chosen = ", ".join(
        f"`{spec.name}`" + ("" if beats else " (не краще за «завжди FLAT»)")
        for spec, beats in zip(report.selection.chosen, report.selection.beats_flat, strict=True)
    )
    lines.extend([f"Обрано для meta-моделі: {chosen}.", "", "## Meta-модель і перегляд Gate G1", ""])
    lines.extend(_rules_section(report.rules, split))
    lines.extend(
        [
            "## Висновок",
            "",
            f"Наступний крок (`{report.next_step}`): {NEXT_STEP_TEXT.get(report.next_step, report.next_step)}",
            "",
        ]
    )
    return "\n".join(lines)


def render_iteration_two(
    outcome: IterationTwoRun,
    inputs: OptunaInputs,
    *,
    trading_symbol: str,
    n_line_trials: int,
    n_journal_trials: int,
    initial_equity: Decimal,
    target: TargetParams,
    costs: CostModel,
    started_ms: int,
    finished_ms: int,
) -> str:
    """Звіт ітерації 2 людині. Числа — з журналу спроби `direct` і переглядів G1, без оцінок поза порогами ТЗ."""
    split = inputs.split
    report = outcome.report
    after = outcome.after
    rule = report.experiment
    warmup = rule.preview.decision.warmup_folds
    lines: list[str] = [
        f"# Ітерація 2 (пряме прогнозування) на ринкових даних — {trading_symbol}, {_date(finished_ms)}",
        "",
        "> Згенеровано `python -m app.ml.research iteration-two` (T2.20). "
        + ("Hold-out **відкривався**." if report.hold_out_opened else "Hold-out **не відкривався**.")
        + " Спроба нижче вже записана в журнал лінії й рахується в N для DSR.",
        "",
        *_data_section(
            inputs,
            trading_symbol=trading_symbol,
            n_line_trials=n_line_trials,
            n_journal_trials=n_journal_trials,
            initial_equity=initial_equity,
            target=target,
            costs=costs,
            started_ms=started_ms,
            finished_ms=finished_ms,
        ),
        "## Ітерація 1 цього варіанта (з журналу)",
        "",
        "Каталог: "
        + ", ".join(f"`{item}`" for item in sorted({trial.experiment_id for trial in after.comparison_trials}))
        + "; обрано для meta: "
        + ", ".join(f"`{spec.name}`" for spec in after.selection.chosen)
        + ". Перегляд G1 — на журналі перед ітерацією 2 (з новими спробами лінії може відрізнятися від звіту "
        "ітерації 1 в обидва боки):",
        "",
        *_rules_section(after.rules, split),
        "## Пряме 3-класове прогнозування (`direct`) — фолди",
        "",
        "Одна LightGBM `multiclass` (FLAT / LONG / SHORT) на всіх свічках символів; сторона — argmax з унікальним "
        "максимумом, вхід — те саме правило входу, що в meta, підігнане лише на минулих фолдах (рішення 0024). Модель "
        "і рядки — спільні для всіх символів дослідження; торговий символ визначає лише, чиї угоди рахуються.",
        "",
        "| Фолд | Тест (UTC) | Рядків LONG/SHORT (усі символи) | FLAT (усі символи) | Угод торгового символу "
        "| Чистий, USDT | PF |",
        "| ---: | --- | ---: | ---: | ---: | ---: | ---: |",
    ]
    for index, fold in enumerate(split.folds):
        result = outcome.folds[index] if index < len(outcome.folds) else None
        observed = outcome.n_observations[index] if index < len(outcome.n_observations) else None
        flat = outcome.flat_rows[index] if index < len(outcome.flat_rows) else None
        label = f"{index}" + (" (прогрів)" if index < warmup else "")
        lines.append(
            f"| {label} | {_date(fold.test_start_ms)} … {_date(fold.test_end_ms)} "
            f"| {'—' if observed is None else observed} | {'—' if flat is None else flat} "
            f"| {'—' if result is None else result.n_trades} "
            f"| {'—' if result is None else _fmt(result.total_net_usd)} "
            f"| {'—' if result is None else _fmt(result.profit_factor)} |"
        )
    lines.extend(["", "## Перегляд Gate G1 ітерації 2", ""])
    lines.extend(_rules_section((rule,), split))
    lines.extend(
        [
            "## Висновок",
            "",
            f"Наступний крок (`{report.next_step}`): {NEXT_STEP_TEXT.get(report.next_step, report.next_step)}",
            "",
        ]
    )
    if rule.passed and split.bar_ms != HOUR_MS:
        lines.extend(
            [
                "Допуск hold-out, артефакт і live для 4h ще не підтримуються (рішення 0025): спершу окрема задача.",
                "",
            ]
        )
    return "\n".join(lines)


def render_derivatives(
    report: DerivativesReport,
    inputs: OptunaInputs,
    *,
    trading_symbol: str,
    n_line_trials: int,
    n_journal_trials: int,
    initial_equity: Decimal,
    target: TargetParams,
    costs: CostModel,
    started_ms: int,
    finished_ms: int,
) -> str:
    """Звіт дослідження деривативів людині (рішення 0057). Числа — з циклу і журналу, без оцінок поза порогами ТЗ."""
    split = inputs.split
    chosen = report.selection.chosen
    lines: list[str] = [
        f"# Правила з даних деривативів на ринкових даних — {trading_symbol}, {_date(finished_ms)}",
        "",
        "> Згенеровано `python -m app.ml.research derivatives` (T2.24, рішення 0057). "
        + ("Hold-out **відкривався**." if report.hold_out_opened else "Hold-out **не відкривався**.")
        + " Кожна спроба нижче вже записана в журнал лінії (власні стадії дослідження деривативів) і рахується в N "
        "для DSR. Лише дослідження: допуск, артефакт і live для цих правил відмовляють.",
        "",
        *_data_section(
            inputs,
            trading_symbol=trading_symbol,
            n_line_trials=n_line_trials,
            n_journal_trials=n_journal_trials,
            initial_equity=initial_equity,
            target=target,
            costs=costs,
            started_ms=started_ms,
            finished_ms=finished_ms,
        ),
        *_comparison_section(
            report.comparison,
            note=(
                "«Завжди FLAT» — опорний бейзлайн (у N, не в PBO), пораховано заново з поточною комісією й бектестом. "
                "Правило лишається кандидатом, лише якщо медіана його фолдів строго вища за «завжди FLAT»."
            ),
        ),
    ]
    if chosen is None:
        lines.extend(["Жодне правило не обійшло «завжди FLAT»: meta-модель і `rule_only` не проганялись.", ""])
    else:
        lines.extend(
            [
                f"Обрано: `{chosen.name}` — meta-модель (рецепт журналу, без Optuna) і `rule_only` (те саме правило "
                "без ML, окрема спроба в N).",
                "",
                "## Перегляд Gate G1",
                "",
                *_rules_section(report.rules, split),
                "### Стрес `rule_only` (ті самі сигнали, витрати ×2, торговий символ)",
                "",
                "| Фолд | Тест (UTC) | Сигналів | Угод | Чистий, USDT | PF |",
                "| ---: | --- | ---: | ---: | ---: | ---: |",
            ]
        )
        for fold, stress in zip(split.folds, report.rule_only_stress, strict=False):
            lines.append(
                f"| {fold.index} | {_date(fold.test_start_ms)} … {_date(fold.test_end_ms)} | {stress.n_signals} "
                f"| {stress.n_trades} | {_fmt(stress.total_net_usd)} | {_fmt(stress.profit_factor)} |"
            )
        lines.append("")
    lines.extend(
        [
            "## Висновок",
            "",
            f"Наступний крок (`{report.next_step}`): {NEXT_STEP_TEXT.get(report.next_step, report.next_step)}",
            "",
        ]
    )
    return "\n".join(lines)


_ORDER_FLOW_NOTE: Final = (
    "Лише дослідження (рішення 0060): допуск, артефакт і live для моделей з цими фічами відмовляють. Кожна спроба "
    "нижче вже записана в журнал лінії (власні стадії потоку ордерів) і рахується в N для DSR."
)


def render_order_flow(
    report: OrderFlowReport,
    inputs: OptunaInputs,
    *,
    trading_symbol: str,
    n_line_trials: int,
    n_journal_trials: int,
    initial_equity: Decimal,
    target: TargetParams,
    costs: CostModel,
    started_ms: int,
    finished_ms: int,
) -> str:
    """Звіт етапу 1 стадії `order_flow` людині (рішення 0060). Числа — з циклу і журналу, пороги — ТЗ."""
    split = inputs.split
    lines: list[str] = [
        f"# Потік ордерів, етап 1, на ринкових даних — {trading_symbol}, {_date(finished_ms)}",
        "",
        "> Згенеровано `python -m app.ml.research order-flow` (T2.27, рішення 0060). "
        + ("Hold-out **відкривався**." if report.hold_out_opened else "Hold-out **не відкривався**.")
        + " "
        + _ORDER_FLOW_NOTE,
        "",
        *_data_section(
            inputs,
            trading_symbol=trading_symbol,
            n_line_trials=n_line_trials,
            n_journal_trials=n_journal_trials,
            initial_equity=initial_equity,
            target=target,
            costs=costs,
            started_ms=started_ms,
            finished_ms=finished_ms,
        ),
        *_coverage_section(report.coverage),
        "## Перегляд Gate G1",
        "",
        "`direct` (пряме 3-класове прогнозування) і meta на правилі лінії з ітерації 1 варіанта B — з фічами потоку "
        "ордерів, рецепт журналу `lgbm_journal_params()`, без Optuna.",
        "",
        *_rules_section(report.rules, split),
        *_signals_section(report.signals),
        "## Висновок",
        "",
        f"Наступний крок (`{report.next_step}`): {NEXT_STEP_TEXT.get(report.next_step, report.next_step)}",
        "",
    ]
    return "\n".join(lines)


def render_order_flow_search(
    report: OrderFlowSearchReport,
    inputs: OptunaInputs,
    *,
    trading_symbol: str,
    n_line_trials: int,
    n_journal_trials: int,
    initial_equity: Decimal,
    target: TargetParams,
    costs: CostModel,
    started_ms: int,
    finished_ms: int,
) -> str:
    """Звіт етапу 2 (Optuna) стадії `order_flow` людині (рішення 0060)."""
    split = inputs.split
    lines: list[str] = [
        f"# Потік ордерів, етап 2 (Optuna), на ринкових даних — {trading_symbol}, {_date(finished_ms)}",
        "",
        "> Згенеровано `python -m app.ml.research order-flow-optuna` (T2.27, рішення 0060). "
        + ("Hold-out **відкривався**." if report.hold_out_opened else "Hold-out **не відкривався**.")
        + " "
        + _ORDER_FLOW_NOTE,
        "",
        *_data_section(
            inputs,
            trading_symbol=trading_symbol,
            n_line_trials=n_line_trials,
            n_journal_trials=n_journal_trials,
            initial_equity=initial_equity,
            target=target,
            costs=costs,
            started_ms=started_ms,
            finished_ms=finished_ms,
        ),
        *_coverage_section(report.coverage),
        *_signals_section(report.signals),
        "## Пошук",
        "",
        f"- Експеримент `{report.experiment_id}`: точок у журналі {report.trials_total} із "
        f"{ORDER_FLOW_OPTUNA_LINE_BUDGET} (бюджет лінії), цим прогоном — {report.trials_recorded}. Межі LightGBM — "
        "ТЗ §5А.7, метрика — медіана фолдів мінус розкид; кожна точка (і `PRUNED`, і `FAILED`) — +1 до N.",
    ]
    if report.stopped:
        lines.append(
            f"- Пошук зупинено межею N журналу ({ORDER_FLOW_JOURNAL_LIMIT}, рішення 0060) до бюджету лінії: більше — "
            "лише новим рішенням."
        )
    lines.append("")
    if report.best is None:
        lines.extend(["Жодна точка пошуку не завершилась (`COMPLETE`): перегляду G1 немає.", ""])
    else:
        lines.extend(
            [
                "## Перегляд Gate G1 найкращої точки (за метрикою пошуку)",
                "",
                *_rules_section((report.best,), split),
            ]
        )
    lines.extend(
        [
            "## Висновок",
            "",
            f"Наступний крок (`{report.next_step}`): {NEXT_STEP_TEXT.get(report.next_step, report.next_step)}",
            "",
        ]
    )
    return "\n".join(lines)


def _coverage_section(coverage: OrderFlowCoverage) -> list[str]:
    """Рядки, які викинули прогалини потоку ордерів (рішення 0060, розділ 4), і чого з цим прогоном не порівнювати."""
    return [
        "## Рядки, викинуті через прогалини потоку ордерів",
        "",
        *coverage_table(coverage),
        "",
        "Маска одна для `direct` і meta. **Різницю з `exp-0005` (BTC) чи `exp-0010` (ETH) не можна приписувати лише "
        "потоку ордерів:** відрізняються ще й інші колонки, набір рядків, комісія та семантика бектесту.",
        "",
    ]


def _signals_section(signals: Sequence[StageTwoSignal]) -> list[str]:
    lines = [
        "## Умова етапу 2 (рішення 0060, розділ 4)",
        "",
        "| Спроба | Експеримент | Стан | Медіана фолду, USDT | Фолдів у плюсі | Умова |",
        "| --- | --- | --- | ---: | ---: | --- |",
    ]
    for signal in signals:
        lines.append(
            f"| `{signal.spec_name}` | `{signal.experiment_id}` | {signal.state} | {_fmt(signal.median_net_usd)} "
            f"| {signal.positive_folds}/{signal.n_folds} | {'так' if signal.passed else 'ні'} |"
        )
    lines.extend(
        [
            "",
            f"Умова: медіана чистого результату торгового символу по всіх фолдах (прогрівні теж) > 0 і ≥ "
            f"{ORDER_FLOW_MIN_POSITIVE_FOLDS} фолдів у плюсі після витрат. Спроба не `COMPLETE` сигналу не дає. "
            f"Optuna — лише для meta; бюджет етапу 1 — {ORDER_FLOW_STAGE_ONE_TRIALS} спроби на лінію.",
            "",
        ]
    )
    return lines


def _data_section(
    inputs: OptunaInputs,
    *,
    trading_symbol: str,
    n_line_trials: int,
    n_journal_trials: int,
    initial_equity: Decimal,
    target: TargetParams,
    costs: CostModel,
    started_ms: int,
    finished_ms: int,
) -> list[str]:
    split = inputs.split
    return [
        "## Дані й розбивка",
        "",
        f"- Символи: {', '.join(item.symbol for item in inputs.histories)}; рішення — за {trading_symbol}.",
        f"- Спільне вікно свічок: {_date(split.data_from_ms)} … {_date(split.data_to_ms)} (UTC).",
        f"- Hold-out (запечатаний): {_date(split.holdout_from_ms)} … {_date(split.holdout_to_ms)} "
        f"({_pct(split.holdout_fraction)} історії).",
        f"- Walk-forward: {len(split.folds)} фолдів, перший тест з {_date(split.folds[0].test_start_ms)}, "
        f"подовжених до 6 міс.: {sum(1 for fold in split.folds if fold.extended)}; "
        f"embargo {split.embargo_bars} свічок; "
        f"мінімум угод на фолд {split.min_trades_per_fold}. Два перші фолди — прогрів правила входу (рішення 0024).",
        f"- Таймфрейм рішень і симуляції: {_timeframe_label(split.bar_ms)} "
        "(фічі — 1h-ряд на відкритті свічки, рішення 0025).",
        "- Пропущених свічок ТФ до hold-out (дірки даних або неповні 4h-кошики, без інтерполяції): "
        + "; ".join(f"{_slug(item.symbol).upper()} {_missing_bars(item, split)}" for item in inputs.histories)
        + ".",
        f"- Таргет: TP {target.tp_atr_mult}·ATR, SL {target.sl_atr_mult}·ATR (ATR цього таймфрейму), "
        f"горизонт {target.horizon_bars} свічок.",
        f"- Витрати: taker {_pct(costs.taker_fee_rate)} за сторону, slippage входу {costs.slippage_entry_atr}·ATR, "
        f"SL {costs.stop_slippage_atr}·ATR, TP {costs.slippage_tp_atr}·ATR.",
        f"- Рахунок бектесту: {initial_equity} USDT, ліміти Risk Engine за замовчуванням (ризик 0,5% на угоду).",
        f"- Спроб у лінії {trading_symbol} після прогону: **{n_line_trials}**; N для DSR — усі спроби журналу "
        f"(усі лінії, рішення 0026): **{n_journal_trials}**. "
        f"Тривалість: {round((finished_ms - started_ms) / 60_000)} хв.",
        "",
    ]


_CATALOG_NOTE: Final = (
    "«Завжди FLAT», «завжди LONG» і випадкові входи — опорні бейзлайни (у N, не в PBO). "
    "Правило лишається кандидатом, лише якщо медіана його фолдів строго вища за «завжди FLAT»."
)


def _comparison_section(comparison: StrategyComparison, *, note: str = _CATALOG_NOTE) -> list[str]:
    lines = [
        "## Каталог правил (торговий символ, out-of-sample walk-forward, після витрат)",
        "",
        "| Правило | Медіана фолду, USDT | Сума, USDT | Угод | Фолдів у плюсі | Медіана PF |",
        "| --- | ---: | ---: | ---: | ---: | ---: |",
    ]
    for variant in comparison.variants:
        lines.append(_variant_row(variant))
    lines.extend(["", note, ""])
    return lines


def _variant_row(variant: RuleReport) -> str:
    scores = variant.scores
    total = sum((score.trading_net_usd for score in scores), Decimal(0))
    positive = sum(1 for score in scores if score.trading_net_usd > 0)
    pfs = sorted(score.trading_profit_factor for score in scores if score.trading_profit_factor is not None)
    median_pf = _fmt(pfs[len(pfs) // 2]) if pfs else "—"
    return (
        f"| `{variant.spec.name}` | {_fmt(variant.median_net_usd)} | {_fmt(total)} | {variant.trading_trades} "
        f"| {positive}/{len(scores)} | {median_pf} |"
    )


def _rules_section(rules: Sequence[RuleResult], split: ResearchSplit) -> list[str]:
    lines = [
        "| Правило | Угод | Медіана PF | Фолдів у плюсі | DSR | PBO | G1 |",
        "| --- | ---: | ---: | ---: | ---: | ---: | --- |",
    ]
    explained: list[str] = []
    for rule in rules:
        decision = rule.preview.decision
        verdict = "пройдено" if rule.passed else "не пройдено"
        lines.append(
            f"| `{rule.spec_name}` (`{rule.experiment_id}`, спроба {rule.trial_id}) | {decision.n_trades} "
            f"| {_fmt(decision.median_pf) if decision.median_pf is not None and decision.n_trades else '—'} "
            f"| {_pct(decision.profitable_fold_share) if decision.profitable_fold_share is not None else '—'} "
            f"| {_fmt(rule.preview.dsr)} | {_fmt(rule.preview.pbo)} | {verdict} |"
        )
        for reason in decision.reasons:
            explained.append(f"- `{rule.spec_name}` — `{reason}`: {REASON_TEXT.get(reason, reason)}.")
        if rule.decision_error:
            explained.append(f"- `{rule.spec_name}` — правило входу не підігнано: {rule.decision_error}.")
    lines.append("")
    gate = GateThresholds()
    per_fold = max(gate.min_trades_per_fold, split.min_trades_per_fold)
    warmups = sorted({rule.preview.decision.warmup_folds for rule in rules})
    lines.append(
        f"Оцінені фолди — без прогрівних ({', '.join(str(item) for item in warmups) or '—'}); пороги ТЗ §5А.10: "
        f"медіана PF ≥ {gate.median_pf_min}, ≥ {(gate.profitable_fold_share * 100).normalize():f}% фолдів у плюсі, "
        f"≥ {per_fold} угод на фолд, ≥ {gate.min_oos_trades} угод, ≥ {gate.min_evaluated_folds} оцінених фолдів, "
        f"стрес ×{gate.stress_cost_factor}, DSR ≥ {gate.dsr_min}, PBO < {gate.pbo_max}."
    )
    lines.append("")
    if explained:
        lines.extend(["Причини відмови:", "", *explained, ""])
    lines.extend(_quality_section(rules, split))
    return lines


def _quality_section(rules: Sequence[RuleResult], split: ResearchSplit) -> list[str]:
    """AUC моделі по фолдах (рішення 0066). Спроба без моделі чи без цих чисел у журналі таблиці не має."""
    rows: list[str] = []
    for rule in rules:
        warmup = rule.preview.decision.warmup_folds
        for fold, quality in zip(split.folds, rule.preview.quality, strict=False):
            if quality is None:
                continue
            label = f"{fold.index}" + (" (прогрів)" if fold.index < warmup else "")
            rows.append(
                f"| `{rule.spec_name}` | {label} | {_quality_cells(quality.trading)} "
                f"| {_quality_cells(quality.all_symbols)} |"
            )
    if not rows:
        return []
    return [
        "### Чи розрізняє модель виграші й програші (out-of-sample)",
        "",
        "| Правило | Фолд | TP / решта (торговий) | AUC | Різниця p | TP / решта (усі символи) | AUC | Різниця p |",
        "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
        *rows,
        "",
        "AUC 0.50 — модель не краща за випадковий порядок; «різниця p» — середня ймовірність рядків, що дійшли до "
        "TP, мінус решти. AUC близько 0.50 і 0 угод — сигналу немає; AUC стабільно вище і 0 угод — сигнал є, але "
        "правило входу його не бере. Лише діагностика: Gate G1 цих чисел не читає, і обирати за ними спробу не можна.",
        "",
    ]


def _quality_cells(quality: ScoreQuality) -> str:
    return (
        f"{quality.n_positive} / {quality.n_negative} | {_fmt(quality.auc)} "
        f"| {'—' if quality.probability_gap is None else f'{quality.probability_gap:+.3f}'}"
    )


@dataclass(frozen=True, slots=True)
class Variant:
    """Заздалегідь зафіксований варіант таргета й таймфрейму лінії (рішення 0025). Інших CLI не приймає."""

    bar_ms: int
    target: TargetParams


# `baseline` — ітерація 1 2026-11-06 (ТЗ §5А.5); A, B, C — рішення 0025. Новий варіант — лише новим рішенням:
# кожен прогін назавжди додає спроби в N лінії, тож вибір не має залежати від результату попереднього.
VARIANTS: Final[Mapping[str, Variant]] = {
    "baseline": Variant(bar_ms=3_600_000, target=TargetParams()),
    "A": Variant(bar_ms=H4_MS, target=TargetParams(tp_atr_mult=Decimal(2), sl_atr_mult=Decimal(1), horizon_bars=24)),
    "B": Variant(
        bar_ms=H4_MS, target=TargetParams(tp_atr_mult=Decimal(3), sl_atr_mult=Decimal("1.5"), horizon_bars=48)
    ),
    "C": Variant(
        bar_ms=3_600_000, target=TargetParams(tp_atr_mult=Decimal(3), sl_atr_mult=Decimal("1.5"), horizon_bars=48)
    ),
}


# Ітерація 2 — лише на таргеті, обраному після ітерації 1 (рішення 0025, «Результат»: B). Інший варіант — нове
# рішення: ітерація 2 на кожному варіанті по черзі — прихований вибір кращого.
ITERATION_TWO_VARIANTS: Final[tuple[str, ...]] = ("B",)
# Дослідження деривативів — лише на варіанті B (рішення 0057, розділ 2): інший таргет — новий перебір, лише рішенням.
DERIVATIVES_VARIANTS: Final[tuple[str, ...]] = ("B",)
# Потік ордерів — лише на варіанті B (рішення 0060, розділ 4): інший таргет — новий перебір, лише рішенням.
ORDER_FLOW_VARIANTS: Final[tuple[str, ...]] = ("B",)
# Дослідницькі лінії і дозволені їм варіанти (рішення 0025 — BTC, 0026 — ETH лише з обраним B). Новий символ чи
# варіант — лише новим рішенням: перебір символів і таргетів по черзі — прихований вибір.
LINE_VARIANTS: Final[Mapping[str, tuple[str, ...]]] = {
    "BTC/USDT:USDT": ("baseline", "A", "B", "C"),
    "ETH/USDT:USDT": ("B",),
}


def _timeframe_label(bar_ms: int) -> str:
    return TIMEFRAME_NAMES.get(bar_ms, f"{bar_ms} мс")


def _missing_bars(history: SymbolHistory, split: ResearchSplit) -> int:
    """Скільки свічок ТФ бракує до hold-out від першої свічки символу у вікні (кошик з діркою — пропуск).

    Дослідження бачить свічки лише до `holdout_from_ms` (`load_research_inputs` відрізає hold-out), тож і рахунок — до
    нього: запечатаний рік у пропуски не входить.
    """
    inside = [
        bar.open_time_ms for bar in history.candles if split.data_from_ms <= bar.open_time_ms < split.holdout_from_ms
    ]
    if not inside:
        return 0
    expected = (split.holdout_from_ms - inside[0]) // split.bar_ms
    return max(expected - len(inside), 0)


def _fmt_mult(value: Decimal) -> str:
    return format(value.normalize(), "f").replace(".", "_")


def _date(ms: int) -> str:
    return dt.datetime.fromtimestamp(ms / 1000, tz=dt.UTC).strftime("%Y-%m-%d")


def _slug(symbol: str) -> str:
    return symbol.split("/")[0].lower()


def _fmt(value: Decimal | None) -> str:
    if value is None:
        return "—"
    return f"{value.quantize(Decimal('0.01')):f}" if value.is_finite() else str(value)


def _pct(value: Decimal) -> str:
    return f"{(value * 100).normalize():f}%"


def _decimal(text_value: str) -> Decimal:
    try:
        value = Decimal(text_value)
    except InvalidOperation as exc:
        raise argparse.ArgumentTypeError("очікувалось десяткове число") from exc
    if not value.is_finite() or value <= 0:
        raise argparse.ArgumentTypeError("число має бути додатним")
    return value


def main(argv: Sequence[str] | None = None) -> int:
    """Точка входу `python -m app.ml.research`."""
    args = _parse_args(argv)
    try:
        settings = Settings()
    except ValidationError:
        return EXIT_CONFIG_INVALID
    configure_logging(settings, process="research")
    try:
        return asyncio.run(run(settings, args))
    except (SystemExit, KeyboardInterrupt):
        raise
    except BaseException:  # noqa: BLE001 — маскований лог і код 1; текст винятку в stderr без маски не потрапляє
        _LOG.critical("uncaught_exception", exc_info=True)
        return EXIT_UNCAUGHT
    finally:
        shutdown_logging()


def _parse_args(argv: Sequence[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="python -m app.ml.research",
        description="Дослідницький прогін на даних з БД. Пише спроби в журнал лінії; hold-out не відкриває.",
        allow_abbrev=False,
    )
    commands = parser.add_subparsers(dest="command", required=True)
    one = commands.add_parser(COMMAND_ITERATION_ONE, help="бейзлайни, вибір правила, meta-модель, перегляд G1")
    two = commands.add_parser(
        COMMAND_ITERATION_TWO,
        help="пряме 3-класове прогнозування на фолдах ітерації 1 того самого варіанта (з журналу), перегляд G1",
    )
    derivatives = commands.add_parser(
        COMMAND_DERIVATIVES,
        help="правила з даних деривативів (рішення 0057): каталог проти «завжди FLAT», meta і rule_only, перегляд G1",
    )
    order_flow = commands.add_parser(
        COMMAND_ORDER_FLOW,
        help="потік ордерів, етап 1 (рішення 0060): direct і meta з новими фічами, умова етапу 2, перегляд G1",
    )
    order_flow_optuna = commands.add_parser(
        COMMAND_ORDER_FLOW_OPTUNA,
        help=(
            f"потік ордерів, етап 2 (рішення 0060): Optuna meta за умовою етапу 1, ≤ {ORDER_FLOW_OPTUNA_LINE_BUDGET} "
            "точок на лінію; продовжує перерваний пошук"
        ),
    )
    for command, variants, default in (
        (one, sorted(VARIANTS), "baseline"),
        (two, list(ITERATION_TWO_VARIANTS), ITERATION_TWO_VARIANTS[0]),
        (derivatives, list(DERIVATIVES_VARIANTS), DERIVATIVES_VARIANTS[0]),
        (order_flow, list(ORDER_FLOW_VARIANTS), ORDER_FLOW_VARIANTS[0]),
        (order_flow_optuna, list(ORDER_FLOW_VARIANTS), ORDER_FLOW_VARIANTS[0]),
    ):
        command.add_argument("--seed", type=int, default=DEFAULT_SEED)
        command.add_argument("--initial-equity", type=_decimal, default=DEFAULT_INITIAL_EQUITY)
        command.add_argument("--maintenance-margin-rate", type=_decimal, default=DEFAULT_MAINTENANCE_MARGIN_RATE)
        command.add_argument("--min-equity-usd", type=_decimal, default=DEFAULT_MIN_EQUITY_USD)
        command.add_argument(
            "--max-notional-per-symbol-usd", type=_decimal, default=DEFAULT_MAX_NOTIONAL_PER_SYMBOL_USD
        )
        command.add_argument(
            "--variant",
            choices=variants,
            default=default,
            help="зафіксований варіант таргета й таймфрейму (рішення 0025): " + ", ".join(variants),
        )
        command.add_argument("--report", type=Path, default=None, help="куди записати звіт Markdown")
        command.add_argument(
            "--trading-symbol",
            choices=sorted(LINE_VARIANTS),
            default=None,
            help="дослідницька лінія (рішення 0026); без прапорця — TRADING_SYMBOL з конфігу",
        )
    return parser.parse_args(list(argv) if argv is not None else None)


if __name__ == "__main__":
    raise SystemExit(main())

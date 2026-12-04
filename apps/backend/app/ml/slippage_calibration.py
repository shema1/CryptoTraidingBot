"""Калібрування slippage за фактичними fills (ТЗ §5.2.2, §5.7; T5.8 3/4; рішення 0049 п. 9).

Звіт і рекомендація для **наступного** навчання: `cost_model` затвердженої моделі не змінюється (це зміна моделі,
потрібне нове затвердження). Модуль лише читає БД.

**Джерело** — рядки `decision_log` `stage = RESULT`, `decision = SLIPPAGE`, які пише цикл бота
(`app/trading/slippage.py`, один рядок на ордер): фактичний `slippage_atr` (частки ATR(t-1) входу, «+» — проти
угоди) і `details.expected_slippage_atr` — те, що для цього рядка закладала модель витрат моделі, яка відкрила угоду
(`details.model_version`). Режим — з бота рядка.

**Ноги** — як у симуляторі угоди (`trade_sim`): `ENTRY` = вхід і time-stop (обидва market, нога входу), `STOP` — SL,
`TARGET` — TP.

**Рішення власника (2026-12-04):**

- рекомендація — лише з рядків режимів `CALIBRATION_MODES` (Demo і Live; ТЗ §5.7: ціни Testnet нереалістичні);
  статистика кожного режиму — ще й окремою таблицею (Live видно окремо від Demo; Testnet — без рекомендації);
- рядок входу чи time-stop із затримкою першого fill від відкриття опорної свічки понад `CALIBRATION_MAX_DELAY_MS`
  (або без затримки в рядку, або з від'ємною — аномалія годинника) — пізній: зсув ціни там від затримки (повтори,
  простій), а не від виконання. У рекомендацію не йде, але середнє з ним звіт показує. SL/TP спрацьовують за
  тригером — затримки в них немає;
- рекомендація лише **підвищує** параметр: `max(поточне, каліброване)`. Нижчий фактичний slippage звіт лише показує:
  знизити витрати (а отже підняти EV і розмір) — рішення людини при новому затвердженні.

**Каліброване** значення ноги — поточна частка ATR ноги плюс перевищення: `середнє фактичне − середнє очікуване`.
Очікуване рядка вже містить компоненту bps (у частках ATR), тож bps не змінюються, а ATR-частка росте рівно на
перевищення. Менше за `CALIBRATION_MIN_ROWS` вчасних рядків — `INSUFFICIENT_DATA`, параметр лишається. SL без явного
значення (2× входу, ТЗ §5.2.2) лишається неявним, якщо 2× рекомендованого входу його покриває; інакше стає явним.
Явний SL не буває меншим за рекомендований вхід.

Нога `STOP` міряється від рівня SL (`positions.sl_price`), тож геп через стоп у Live потрапляє в її slippage, а
симулятор моделює геп окремо (вихід від `open` + STOP-slippage): рекомендація SL з гепами консервативна (геп
врахується двічі). Рядків немає для входів, відхилених gate за `max_slippage_bps`, для ліквідацій і ADL, закриттів
PPM і Emergency Stop та ордерів, старших за `SLIPPAGE_LOOKBACK_MS` (`app/trading/slippage.py`).

Запуск: `python -m app.ml.slippage_calibration [--model-version V ...] [--json]`.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import math
import sys
from collections import Counter
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from decimal import ROUND_CEILING, ROUND_HALF_EVEN, Decimal, InvalidOperation
from enum import StrEnum
from types import MappingProxyType
from typing import Any, Final

from pydantic import ValidationError
from sqlalchemy import select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import Settings
from app.core.db import MODES, create_engine, session_factory
from app.core.logging import configure_logging, get_logger, shutdown_logging
from app.ml.artifacts import ArtifactError, cost_model_of
from app.ml.models import ModelArtifact
from app.ml.validation import costs_payload
from app.risk.costs import CostModel, SlippageLeg
from app.risk.numbers import fixed_context
from app.trading.models import Bot, DecisionLog
from app.trading.slippage import (
    DETAIL_DELAY_MS,
    DETAIL_EXPECTED,
    DETAIL_MODEL_VERSION,
    SLIPPAGE_DECISION,
    SLIPPAGE_SERIES,
    SLIPPAGE_STAGE,
    SlippageKind,
)

__all__ = [
    "CALIBRATION_MAX_DELAY_MS",
    "CALIBRATION_MIN_ROWS",
    "CALIBRATION_MODES",
    "CalibrationError",
    "CalibrationStatus",
    "LegCalibration",
    "LegStats",
    "SlippageCalibration",
    "SlippageObservation",
    "calibrate",
    "calibrate_model",
    "calibrate_models",
    "calibration_model_versions",
    "leg_stats",
    "load_observations",
    "main",
    "render_markdown",
]

_LOG = get_logger("app.ml.slippage_calibration")

# Режими, з рядків яких рахується рекомендація (рішення власника 2026-12-04; ТЗ §5.7 — ціни Testnet нереалістичні).
CALIBRATION_MODES: Final = ("demo", "live")
# Вхід і time-stop із першим fill пізніше за це від відкриття опорної свічки — пізні (рішення власника 2026-12-04).
CALIBRATION_MAX_DELAY_MS: Final = 60_000
# Менше вчасних рядків ноги — рекомендації немає; та сама довжина серії, що в попередженні циклу бота.
CALIBRATION_MIN_ROWS: Final = SLIPPAGE_SERIES

EXIT_OK: Final = 0
EXIT_UNCAUGHT: Final = 1
EXIT_DB_UNAVAILABLE: Final = 11
EXIT_MODEL_REFUSED: Final = 13
EXIT_CONFIG_INVALID: Final = 15

_SHOW: Final = Decimal("1e-6")  # показ середніх і перцентилів
_STEP: Final = Decimal("1e-4")  # крок рекомендації (вгору)
_LEGS: Final = (SlippageLeg.ENTRY, SlippageLeg.STOP, SlippageLeg.TARGET)
_LEG_OF: Final[Mapping[SlippageKind, SlippageLeg]] = MappingProxyType(
    {
        SlippageKind.ENTRY: SlippageLeg.ENTRY,
        SlippageKind.TIME_STOP: SlippageLeg.ENTRY,
        SlippageKind.STOP_LOSS: SlippageLeg.STOP,
        SlippageKind.TAKE_PROFIT: SlippageLeg.TARGET,
    }
)
_DELAYED: Final = frozenset({SlippageKind.ENTRY, SlippageKind.TIME_STOP})


class CalibrationError(Exception):
    """Модель не відкалібрувати: її немає або модель витрат не читається."""


class CalibrationStatus(StrEnum):
    INSUFFICIENT_DATA = "INSUFFICIENT_DATA"  # вчасних рядків менше за `CALIBRATION_MIN_ROWS`
    RAISE = "RAISE"  # фактичний slippage понад модель — рекомендація вища за поточне
    KEEP = "KEEP"  # фактичний у межі моделі (або нижче) — параметр лишається


@dataclass(frozen=True, slots=True)
class SlippageObservation:
    """Рядок slippage ордера: фактичний і очікуваний моделлю (частки ATR), режим бота, затримка першого fill."""

    kind: SlippageKind
    mode: str
    actual_atr: Decimal
    expected_atr: Decimal
    delay_ms: int | None


@dataclass(frozen=True, slots=True)
class LegStats:
    """Статистика ноги по вчасних рядках (`rows`); пізні (`late`) — лише в `mean_actual_with_late_atr`."""

    leg: SlippageLeg
    rows: int
    late: int
    kinds: Mapping[str, int]
    mean_actual_atr: Decimal | None
    mean_expected_atr: Decimal | None
    median_actual_atr: Decimal | None
    p90_actual_atr: Decimal | None
    share_above_expected: Decimal | None
    mean_actual_with_late_atr: Decimal | None
    excess_atr: Decimal | None  # середнє фактичне − середнє очікуване, без округлення показу


@dataclass(frozen=True, slots=True)
class LegCalibration:
    stats: LegStats
    current_atr: Decimal
    calibrated_atr: Decimal | None
    recommended_atr: Decimal
    status: CalibrationStatus


@dataclass(frozen=True, slots=True)
class SlippageCalibration:
    """Звіт однієї моделі: ноги Demo+Live з рекомендацією, статистика кожного режиму окремо (Live видно окремо від
    Demo; Testnet — без рекомендації), рекомендована модель витрат."""

    model_version: str
    current: CostModel
    legs: tuple[LegCalibration, ...]
    by_mode: Mapping[str, tuple[LegStats, ...]]
    recommended: CostModel
    malformed_rows: int

    def payload(self) -> dict[str, Any]:
        """JSON-сумісний звіт: числа — рядки Decimal, модель витрат — у форматі `model_metadata.cost_model`."""
        return {
            "model_version": self.model_version,
            "calibration_modes": list(CALIBRATION_MODES),
            "max_delay_ms": CALIBRATION_MAX_DELAY_MS,
            "min_rows": CALIBRATION_MIN_ROWS,
            "malformed_rows": self.malformed_rows,
            "current_cost_model": costs_payload(self.current),
            "recommended_cost_model": costs_payload(self.recommended),
            "legs": [
                {
                    **_stats_payload(item.stats),
                    "current_atr": _text(item.current_atr),
                    "calibrated_atr": _text(item.calibrated_atr),
                    "recommended_atr": _text(item.recommended_atr),
                    "status": item.status.value,
                }
                for item in self.legs
            ],
            "by_mode": {mode: [_stats_payload(item) for item in legs] for mode, legs in self.by_mode.items()},
        }


# --- чисті функції ---


def _is_late(observation: SlippageObservation) -> bool:
    if observation.kind not in _DELAYED:
        return False
    # Від'ємна затримка (fill раніше за опорну свічку: зсув годинника чи хибний `reference_ms`) — аномалія, не вчасно.
    delay = observation.delay_ms
    return delay is None or delay < 0 or delay > CALIBRATION_MAX_DELAY_MS


def _show(value: Decimal) -> Decimal:
    return value.quantize(_SHOW, rounding=ROUND_HALF_EVEN)


def _rank(values: Sequence[Decimal], share: Decimal) -> Decimal:
    """Перцентиль найближчого рангу: `values[⌈share·n⌉ − 1]` відсортованих (без інтерполяції)."""
    ordered = sorted(values)
    index = max(math.ceil(share * len(ordered)), 1) - 1
    return ordered[index]


@fixed_context
def leg_stats(observations: Iterable[SlippageObservation], leg: SlippageLeg) -> LegStats:
    """Статистика ноги `leg` за всіма переданими рядками (фільтр режиму — справа викликача)."""
    mine = [item for item in observations if _LEG_OF[item.kind] is leg]
    timely = [item for item in mine if not _is_late(item)]
    kinds = Counter(item.kind.value for item in timely)
    with_late = _show(sum((item.actual_atr for item in mine), Decimal(0)) / len(mine)) if mine else None
    if not timely:
        return LegStats(leg, 0, len(mine), MappingProxyType({}), None, None, None, None, None, with_late, None)
    count = Decimal(len(timely))
    actual = [item.actual_atr for item in timely]
    mean_actual = sum(actual, Decimal(0)) / count
    mean_expected = sum((item.expected_atr for item in timely), Decimal(0)) / count
    above = sum(1 for item in timely if item.actual_atr > item.expected_atr)
    return LegStats(
        leg=leg,
        rows=len(timely),
        late=len(mine) - len(timely),
        kinds=MappingProxyType(dict(sorted(kinds.items()))),
        mean_actual_atr=_show(mean_actual),
        mean_expected_atr=_show(mean_expected),
        median_actual_atr=_rank(actual, Decimal("0.5")),
        p90_actual_atr=_rank(actual, Decimal("0.9")),
        share_above_expected=(Decimal(above) / count).quantize(_STEP, rounding=ROUND_HALF_EVEN).normalize(),
        mean_actual_with_late_atr=with_late,
        excess_atr=mean_actual - mean_expected,
    )


def _current_atr(costs: CostModel, leg: SlippageLeg) -> Decimal:
    if leg is SlippageLeg.ENTRY:
        return costs.slippage_entry_atr
    if leg is SlippageLeg.STOP:
        return costs.stop_slippage_atr
    return costs.slippage_tp_atr


def _calibrate_leg(stats: LegStats, current: Decimal) -> LegCalibration:
    if stats.rows < CALIBRATION_MIN_ROWS or stats.excess_atr is None:
        return LegCalibration(stats, current, None, current, CalibrationStatus.INSUFFICIENT_DATA)
    calibrated = _show(current + stats.excess_atr)
    if stats.excess_atr > 0:  # порівняння без округлення показу: будь-яке перевищення піднімає параметр
        recommended = (current + stats.excess_atr).quantize(_STEP, rounding=ROUND_CEILING).normalize()
        return LegCalibration(stats, current, calibrated, max(recommended, current), CalibrationStatus.RAISE)
    return LegCalibration(stats, current, calibrated, current, CalibrationStatus.KEEP)


@fixed_context
def calibrate(
    model_version: str,
    costs: CostModel,
    observations: Iterable[SlippageObservation],
    *,
    malformed_rows: int = 0,
) -> SlippageCalibration:
    """Звіт і рекомендація для моделі з моделлю витрат `costs` (див. docstring модуля)."""
    rows = list(observations)
    used = [item for item in rows if item.mode in CALIBRATION_MODES]
    legs = {leg: _calibrate_leg(leg_stats(used, leg), _current_atr(costs, leg)) for leg in _LEGS}

    entry = legs[SlippageLeg.ENTRY].recommended_atr
    stop = legs[SlippageLeg.STOP]
    if costs.slippage_sl_atr is None:
        # Неявний SL = 2× входу (ТЗ §5.2.2): лишається неявним, поки 2× рекомендованого входу покриває серію SL.
        stop_atr = max(stop.recommended_atr, entry * 2)
        explicit_stop = None if stop_atr == entry * 2 else stop_atr
    else:
        # Явний SL не менший за рекомендований вхід (ТЗ §5.2.2: SL — дорожча нога; рев'ю T5.8 3/4).
        stop_atr = max(stop.recommended_atr, entry)
        explicit_stop = stop_atr
    if stop_atr != stop.recommended_atr:
        # SL піднято слідом за входом (неявні 2×): статус `RAISE`, навіть коли власних рядків SL замало — інакше
        # людина не побачить, що рекомендований SL інший.
        status = CalibrationStatus.RAISE if stop_atr > stop.current_atr else stop.status
        legs[SlippageLeg.STOP] = LegCalibration(stop.stats, stop.current_atr, stop.calibrated_atr, stop_atr, status)

    payload = costs.model_dump()
    payload.update(
        slippage_entry_atr=entry,
        slippage_sl_atr=explicit_stop,
        slippage_tp_atr=legs[SlippageLeg.TARGET].recommended_atr,
    )
    return SlippageCalibration(
        model_version=model_version,
        current=costs,
        legs=tuple(legs[leg] for leg in _LEGS),
        by_mode=MappingProxyType(
            {
                mode: tuple(leg_stats([item for item in rows if item.mode == mode], leg) for leg in _LEGS)
                for mode in MODES
                if any(item.mode == mode for item in rows)
            }
        ),
        recommended=CostModel(**payload),
        malformed_rows=malformed_rows,
    )


def _text(value: Decimal | None) -> str | None:
    return None if value is None else format(value, "f")


def _stats_payload(stats: LegStats) -> dict[str, Any]:
    return {
        "leg": stats.leg.value,
        "rows": stats.rows,
        "late": stats.late,
        "kinds": dict(stats.kinds),
        "mean_actual_atr": _text(stats.mean_actual_atr),
        "mean_expected_atr": _text(stats.mean_expected_atr),
        "median_actual_atr": _text(stats.median_actual_atr),
        "p90_actual_atr": _text(stats.p90_actual_atr),
        "share_above_expected": _text(stats.share_above_expected),
        "mean_actual_with_late_atr": _text(stats.mean_actual_with_late_atr),
    }


def _cell(value: Decimal | None) -> str:
    return "—" if value is None else format(value, "f")


def _stats_row(stats: LegStats) -> str:
    return (
        f"| {stats.leg.value} | {stats.rows} | {stats.late} | {_cell(stats.mean_actual_atr)} | "
        f"{_cell(stats.mean_expected_atr)} | {_cell(stats.median_actual_atr)} | {_cell(stats.p90_actual_atr)} | "
        f"{_cell(stats.share_above_expected)} | {_cell(stats.mean_actual_with_late_atr)} |"
    )


def _mode_sections(report: SlippageCalibration, header: str) -> list[str]:
    lines: list[str] = []
    for mode, legs in report.by_mode.items():
        note = "" if mode in CALIBRATION_MODES else " (без рекомендації)"
        lines += [f"## Режим {mode}{note}", "", header, *(_stats_row(item) for item in legs), ""]
    return lines


def render_markdown(report: SlippageCalibration) -> str:
    """Звіт українською для людини (Markdown)."""
    header = (
        "| Нога | Рядків | Пізніх | Середнє факт. | Середнє очік. | Медіана | p90 | Частка понад модель "
        "| Середнє з пізніми |\n|---|---|---|---|---|---|---|---|---|"
    )
    lines = [
        f"# Калібрування slippage — модель `{report.model_version}`",
        "",
        "Частки ATR(t-1) входу, «+» — проти угоди. Рекомендація — з рядків "
        f"{' і '.join(mode.capitalize() for mode in CALIBRATION_MODES)}; вхід і time-stop із першим fill пізніше "
        f"{CALIBRATION_MAX_DELAY_MS // 1000} с від опорної свічки — пізні й у рекомендацію не йдуть; мінімум "
        f"{CALIBRATION_MIN_ROWS} вчасних рядків на ногу. Рекомендація лише підвищує параметри. "
        "`cost_model` затвердженої моделі не змінюється — значення для наступного навчання.",
        "",
        "## Demo + Live",
        "",
        header,
        *(_stats_row(item.stats) for item in report.legs),
        "",
        "| Нога | Поточне | Каліброване | Рекомендоване | Статус |",
        "|---|---|---|---|---|",
        *(
            f"| {item.stats.leg.value} | {_cell(item.current_atr)} | {_cell(item.calibrated_atr)} | "
            f"{_cell(item.recommended_atr)} | {item.status.value} |"
            for item in report.legs
        ),
        "",
        *_mode_sections(report, header),
        "## Рекомендована модель витрат (`cost_model`)",
        "",
        "```json",
        json.dumps(costs_payload(report.recommended), ensure_ascii=False, indent=2, sort_keys=True),
        "```",
    ]
    if report.malformed_rows:
        lines += ["", f"Пропущено рядків без читабельних значень: {report.malformed_rows}."]
    return "\n".join(lines) + "\n"


# --- БД ---


def _decimal(value: Any) -> Decimal | None:
    if isinstance(value, Decimal):
        return value if value.is_finite() else None
    if not isinstance(value, str):
        return None
    try:
        parsed = Decimal(value)
    except InvalidOperation:
        return None
    return parsed if parsed.is_finite() else None


def _observation(kind: Any, mode: str, actual: Any, details: Any) -> SlippageObservation | None:
    if not isinstance(details, Mapping):
        return None
    try:
        slippage_kind = SlippageKind(kind)
    except ValueError:
        return None
    actual_atr = _decimal(actual)
    expected_atr = _decimal(details.get(DETAIL_EXPECTED))
    delay = details.get(DETAIL_DELAY_MS)
    if actual_atr is None or expected_atr is None or (delay is not None and type(delay) is not int):
        return None
    return SlippageObservation(slippage_kind, mode, actual_atr, expected_atr, delay)


async def load_observations(session: AsyncSession, model_version: str) -> tuple[list[SlippageObservation], int]:
    """Рядки slippage моделі `model_version` (за `details.model_version`) з режимом бота; друге — кількість
    рядків цієї моделі, які не прочитати (немає очікуваного, невідомий тип, нечислове значення)."""
    rows = await session.execute(
        select(DecisionLog.reason_code, DecisionLog.slippage_atr, DecisionLog.details, Bot.mode)
        .join(Bot, Bot.id == DecisionLog.bot_id)
        .where(
            DecisionLog.stage == SLIPPAGE_STAGE,
            DecisionLog.decision == SLIPPAGE_DECISION,
            DecisionLog.slippage_atr.is_not(None),
            DecisionLog.details[DETAIL_MODEL_VERSION].astext == model_version,
        )
        .order_by(DecisionLog.id)
    )
    observations: list[SlippageObservation] = []
    malformed = 0
    for kind, actual, details, mode in rows:
        observation = _observation(kind, mode, actual, details)
        if observation is None:
            malformed += 1
        else:
            observations.append(observation)
    return observations, malformed


async def calibration_model_versions(session: AsyncSession) -> list[str]:
    """Версії моделей, для яких є рядки slippage."""
    version = DecisionLog.details[DETAIL_MODEL_VERSION].astext
    rows = await session.execute(
        select(version)
        .where(
            DecisionLog.stage == SLIPPAGE_STAGE,
            DecisionLog.decision == SLIPPAGE_DECISION,
            DecisionLog.slippage_atr.is_not(None),
            version.is_not(None),
        )
        .distinct()
        .order_by(version)
    )
    return [value for (value,) in rows if isinstance(value, str)]


async def calibrate_model(session: AsyncSession, model_version: str) -> SlippageCalibration:
    """Звіт моделі з БД. Модель витрат — `models.metadata_json.cost_model` (те саме джерело, що в gate і писачі
    рядків). Лише читання."""
    metadata = (
        await session.execute(select(ModelArtifact.metadata_json).where(ModelArtifact.model_version == model_version))
    ).scalar_one_or_none()
    if not isinstance(metadata, Mapping):
        raise CalibrationError(f"моделі {model_version} немає")
    try:
        costs = cost_model_of(metadata)
    except (ArtifactError, ValidationError, ValueError, InvalidOperation) as exc:
        raise CalibrationError(f"модель витрат {model_version} не читається: {exc}") from exc
    observations, malformed = await load_observations(session, model_version)
    return calibrate(model_version, costs, observations, malformed_rows=malformed)


# --- CLI ---


async def calibrate_models(
    session: AsyncSession, versions: Sequence[str]
) -> tuple[list[SlippageCalibration], dict[str, str]]:
    """Звіти моделей `versions` (порожньо — усіх, що мають рядки). Модель, яку не відкалібрувати, не зриває звіти
    решти: друге — `{версія: причина}`."""
    targets = list(versions) or await calibration_model_versions(session)
    reports: list[SlippageCalibration] = []
    failures: dict[str, str] = {}
    for version in targets:
        try:
            reports.append(await calibrate_model(session, version))
        except CalibrationError as exc:
            failures[version] = str(exc)[:200]
    return reports, failures


async def run(settings: Settings, *, model_versions: Sequence[str], as_json: bool) -> int:
    """Звіти у stdout. Лише читання БД. Код 13 — хоча б одну модель не відкалібрувати (звіти решти надруковано)."""
    try:
        url = settings.database_url()
    except ValueError:
        _LOG.error("slippage_calibration_config_invalid", reason="POSTGRES_PASSWORD")
        return EXIT_CONFIG_INVALID
    engine = create_engine(url)
    try:
        sessions = session_factory(engine)
        async with sessions() as session:
            reports, failures = await calibrate_models(session, model_versions)
    except (OSError, SQLAlchemyError) as exc:
        _LOG.error("slippage_calibration_db_unavailable", error_type=type(exc).__name__)
        return EXIT_DB_UNAVAILABLE
    finally:
        await engine.dispose()
    for version, reason in failures.items():
        _LOG.error("slippage_calibration_model_refused", model_version=version, error=reason)
    if as_json:
        sys.stdout.write(json.dumps([report.payload() for report in reports], ensure_ascii=False, indent=2) + "\n")
    elif not reports and not failures:
        sys.stdout.write("Рядків slippage немає: боти ще не мали виконаних ордерів.\n")
    else:
        sys.stdout.write("\n".join(render_markdown(report) for report in reports))
    return EXIT_MODEL_REFUSED if failures else EXIT_OK


def _parse_args(argv: Sequence[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="python -m app.ml.slippage_calibration",
        description="Звіт калібрування slippage за фактичними fills і рекомендація cost_model для наступного "
        "навчання. Лише читання БД; затверджена модель не змінюється.",
        allow_abbrev=False,
    )
    parser.add_argument("--model-version", action="append", default=[], help="модель (можна кілька; без — усі)")
    parser.add_argument("--json", action="store_true", help="JSON замість Markdown")
    return parser.parse_args(list(argv) if argv is not None else None)


def main(argv: Sequence[str] | None = None) -> int:
    """Точка входу `python -m app.ml.slippage_calibration`."""
    args = _parse_args(argv)
    try:
        settings = Settings()
    except ValidationError:
        return EXIT_CONFIG_INVALID
    configure_logging(settings, process="slippage_calibration")
    try:
        return asyncio.run(run(settings, model_versions=args.model_version, as_json=args.json))
    except (SystemExit, KeyboardInterrupt):
        raise
    except BaseException:  # noqa: BLE001 — маскований лог і код 1
        _LOG.critical("uncaught_exception", exc_info=True)
        return EXIT_UNCAUGHT
    finally:
        shutdown_logging()


if __name__ == "__main__":
    raise SystemExit(main())

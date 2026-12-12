"""Розбір доби архіву угод (T2.26, рішення 0060): формати заголовка, межі години й доби, точні суми, потік gzip."""

from __future__ import annotations

import gzip
import random
from collections.abc import Sequence
from decimal import Decimal

import pytest

from app.data.order_flow import (
    ArchiveFormatError,
    DayParser,
    HourFlow,
    order_flow_job_params,
    parse_archive_timestamp_ms,
    parse_order_flow_job_params,
)
from tests.exchange.factories import OTHER_SYMBOL, SYMBOL

HOUR = 3_600_000
DAY = 86_400_000
DAY_MS = 1_634_256_000_000  # 2021-10-15T00:00:00Z
DAY_S = DAY_MS // 1000
HEADER_2021 = "timestamp,symbol,side,size,price,tickDirection,trdMatchID,grossValue,homeNotional,foreignNotional"
HEADER_2026 = HEADER_2021 + ",RPI"


def _row(ts: str, side: str, size: str, price: str, *, rpi: str | None = None, symbol: str = "BTCUSDT") -> str:
    cells = [ts, symbol, side, size, price, "PlusTick", "id", "1e+08", size, "1"]
    if rpi is not None:
        cells.append(rpi)
    return ",".join(cells)


def _gz(lines: Sequence[str]) -> bytes:
    return gzip.compress(("\n".join(lines) + "\n").encode("ascii"))


def _parse(
    data: bytes, *, chunk: int | None = None, floor_ms: int = DAY_MS, symbol: str = "BTCUSDT"
) -> tuple[HourFlow, ...]:
    parser = DayParser(raw_symbol=symbol, day_ms=DAY_MS, floor_ms=floor_ms)
    step = chunk or len(data) or 1
    for start in range(0, len(data), step):
        parser.feed(data[start : start + step])
    return parser.finish()


def _hour(hours: Sequence[HourFlow], index: int) -> HourFlow:
    return next(hour for hour in hours if hour.open_time_ms == DAY_MS + index * HOUR)


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("1634342398.1897", 1_634_342_398_189),
        ("1634342398.18", 1_634_342_398_180),
        ("1634342398.1", 1_634_342_398_100),
        ("1634342398.9999", 1_634_342_398_999),
        ("1634342398", 1_634_342_398_000),
        ("1634342398.000", 1_634_342_398_000),
    ],
    ids=["4-digits", "2-digits", "1-digit", "truncated-not-rounded", "integer", "zeros"],
)
def test_timestamp_is_parsed_to_integer_ms_without_float(raw: str, expected: int) -> None:
    assert parse_archive_timestamp_ms(raw) == expected


@pytest.mark.parametrize(
    "raw",
    ["", "1.6e9", "-1634342398", ".5", "1634342398.", "1634342398.1a", "１２３", " 1634342398", "nan"],
    ids=["empty", "exponent", "negative", "no-whole", "dot-only", "letter", "fullwidth", "space", "nan"],
)
def test_bad_timestamp_is_a_format_error(raw: str) -> None:
    with pytest.raises(ArchiveFormatError):
        parse_archive_timestamp_ms(raw)


def test_both_header_formats_give_the_same_hours_and_columns_are_read_by_name() -> None:
    old = _gz([HEADER_2021, _row(f"{DAY_S + 5}.25", "Buy", "0.5", "100"), _row(f"{DAY_S + 7}", "Sell", "2", "99.5")])
    new = _gz(
        [
            HEADER_2026,
            _row(f"{DAY_S + 5}.25", "Buy", "0.5", "100", rpi="0"),
            _row(f"{DAY_S + 7}", "Sell", "2", "99.5", rpi="0"),
        ]
    )
    # Ті самі колонки в іншому порядку: парсер бере їх за назвою.
    shuffled = _gz(
        [
            "RPI,price,size,side,symbol,timestamp,trdMatchID",
            f"0,100,0.5,Buy,BTCUSDT,{DAY_S + 5}.25,a",
            f"0,99.5,2,Sell,BTCUSDT,{DAY_S + 7},b",
        ]
    )
    expected = _parse(old)
    assert _parse(new) == expected
    assert _parse(shuffled) == expected
    first = _hour(expected, 0)
    assert first == HourFlow(
        open_time_ms=DAY_MS,
        n_trades=2,
        rpi_n_trades=0,
        buy_qty=Decimal("0.5"),
        sell_qty=Decimal("2"),
        buy_notional=Decimal("50.0"),
        sell_notional=Decimal("199.0"),
        max_trade_notional=Decimal("199.0"),
    )


@pytest.mark.parametrize("missing", ["timestamp", "symbol", "side", "size", "price"])
def test_header_without_a_required_column_is_a_format_error(missing: str) -> None:
    names = [name for name in HEADER_2021.split(",") if name != missing]
    with pytest.raises(ArchiveFormatError, match="немає колонок"):
        _parse(_gz([",".join(names)]))


def test_hour_boundary_is_exact_to_the_last_fraction_of_a_second() -> None:
    hours = _parse(
        _gz(
            [
                HEADER_2021,
                _row(f"{DAY_S + 3599}.9999", "Buy", "1", "10"),
                _row(f"{DAY_S + 3600}", "Sell", "3", "10"),
                _row(f"{DAY_S + 3600}.0001", "Sell", "4", "10"),
            ]
        )
    )
    assert _hour(hours, 0).n_trades == 1
    assert _hour(hours, 0).buy_qty == Decimal(1)
    assert _hour(hours, 1).n_trades == 2
    assert _hour(hours, 1).sell_qty == Decimal(7)


def test_hour_from_whole_seconds_matches_the_millisecond_rule() -> None:
    # Гарячий цикл бере годину з цілих секунд; має збігатися з (ms − day) // HOUR для будь-якого дробу.
    rng = random.Random(7)  # noqa: S311 — детермінована вибірка для тесту, не криптографія
    for _ in range(2000):
        offset_s = rng.randrange(0, DAY // 1000)
        frac = "".join(rng.choice("0123456789") for _ in range(rng.randrange(0, 5)))
        stamp = f"{DAY_S + offset_s}" + (f".{frac}" if frac else "")
        expected = (parse_archive_timestamp_ms(stamp) - DAY_MS) // HOUR
        hours = _parse(_gz([HEADER_2021, _row(stamp, "Buy", "1", "1")]))
        assert [hour.open_time_ms for hour in hours if hour.n_trades] == [DAY_MS + expected * HOUR]


@pytest.mark.parametrize(
    "stamp",
    [f"{DAY_S - 1}.9999", f"{DAY_S + DAY // 1000}", f"{DAY_S + DAY // 1000}.0001"],
    ids=["previous-day", "next-midnight", "next-day"],
)
def test_trade_outside_the_day_is_a_format_error(stamp: str) -> None:
    with pytest.raises(ArchiveFormatError, match="поза добою"):
        _parse(_gz([HEADER_2021, _row(stamp, "Buy", "1", "10")]))


def test_last_second_of_the_day_belongs_to_hour_23() -> None:
    hours = _parse(_gz([HEADER_2021, _row(f"{DAY_S + DAY // 1000 - 1}.9999", "Sell", "1", "10")]))
    assert _hour(hours, 23).n_trades == 1


def test_hour_without_trades_is_a_row_of_zeros() -> None:
    hours = _parse(_gz([HEADER_2021, _row(f"{DAY_S + 10}", "Buy", "1", "10")]))
    assert len(hours) == 24
    empty = _hour(hours, 5)
    assert empty == HourFlow(
        open_time_ms=DAY_MS + 5 * HOUR,
        n_trades=0,
        rpi_n_trades=0,
        buy_qty=Decimal(0),
        sell_qty=Decimal(0),
        buy_notional=Decimal(0),
        sell_notional=Decimal(0),
        max_trade_notional=Decimal(0),
    )


def test_order_of_rows_does_not_matter() -> None:
    rows = [
        _row(f"{DAY_S + i * 97}.{i % 10}", "Buy" if i % 3 else "Sell", f"0.{i + 1}", f"{100 + i}") for i in range(300)
    ]
    ascending = _parse(_gz([HEADER_2021, *rows]))
    descending = _parse(_gz([HEADER_2021, *reversed(rows)]))
    assert ascending == descending


def test_sums_are_exact_decimals() -> None:
    # 0.1 × 3 у float — 0.30000000000000004; тут — рівно 0.3, notional — рівно size × price.
    hours = _parse(
        _gz(
            [
                HEADER_2021,
                _row(f"{DAY_S + 1}", "Buy", "0.1", "50402.70"),
                _row(f"{DAY_S + 2}", "Buy", "0.1", "50402.70"),
                _row(f"{DAY_S + 3}", "Buy", "0.1", "50402.71"),
            ]
        )
    )
    first = _hour(hours, 0)
    assert first.buy_qty == Decimal("0.3")
    assert first.buy_notional == Decimal("15120.811")
    assert first.max_trade_notional == Decimal("5040.271")
    assert first.sell_qty == Decimal(0)


def test_rpi_trades_are_counted_separately_and_stay_in_the_sums() -> None:
    hours = _parse(
        _gz(
            [
                HEADER_2026,
                _row(f"{DAY_S + 1}", "Buy", "1", "10", rpi="1"),
                _row(f"{DAY_S + 2}", "Sell", "2", "10", rpi="0"),
            ]
        )
    )
    first = _hour(hours, 0)
    assert (first.n_trades, first.rpi_n_trades) == (2, 1)
    assert first.buy_qty + first.sell_qty == Decimal(3)


@pytest.mark.parametrize(
    "line",
    [
        _row(f"{DAY_S + 1}", "BUY", "1", "10"),
        _row(f"{DAY_S + 1}", "Buy", "0", "10"),
        _row(f"{DAY_S + 1}", "Buy", "-1", "10"),
        _row(f"{DAY_S + 1}", "Buy", "1", "NaN"),
        _row(f"{DAY_S + 1}", "Buy", "1", "Infinity"),
        _row(f"{DAY_S + 1}", "Buy", "x", "10"),
        _row(f"{DAY_S + 1}", "Buy", "1", "10", symbol="ETHUSDT"),
        _row(f"{DAY_S + 1}", "Buy", "1", "10") + ",extra",
    ],
    ids=["side", "zero-size", "negative-size", "nan-price", "inf-price", "text-size", "other-symbol", "width"],
)
def test_bad_row_is_a_format_error(line: str) -> None:
    with pytest.raises(ArchiveFormatError):
        _parse(_gz([HEADER_2021, line]))


def test_unknown_rpi_flag_is_a_format_error() -> None:
    with pytest.raises(ArchiveFormatError, match="RPI"):
        _parse(_gz([HEADER_2026, _row(f"{DAY_S + 1}", "Buy", "1", "10", rpi="true")]))


@pytest.mark.parametrize("chunk", [1, 2, 7, 64, 1000], ids=lambda size: f"chunk-{size}")
def test_chunk_boundaries_may_cut_lines_and_the_gzip_header(chunk: int) -> None:
    rows = [_row(f"{DAY_S + i * 61}.{i}", "Sell" if i % 2 else "Buy", f"{i + 1}", "3.5") for i in range(200)]
    data = _gz([HEADER_2026.replace(",RPI", ",RPI"), *[row + ",0" for row in rows]])
    assert _parse(data, chunk=chunk) == _parse(data)


def test_crlf_lines_and_trailing_blank_lines_are_accepted() -> None:
    text = f"{HEADER_2021}\r\n{_row(f'{DAY_S + 1}', 'Buy', '1', '10')}\r\n\r\n"
    hours = _parse(gzip.compress(text.encode("ascii")))
    assert _hour(hours, 0).n_trades == 1


def test_several_gzip_members_are_one_stream() -> None:
    first = gzip.compress(f"{HEADER_2021}\n{_row(f'{DAY_S + 1}', 'Buy', '1', '10')}\n".encode("ascii"))
    second = gzip.compress(f"{_row(f'{DAY_S + 2}', 'Sell', '2', '10')}\n".encode("ascii"))
    hours = _parse(first + second, chunk=5)
    assert (_hour(hours, 0).buy_qty, _hour(hours, 0).sell_qty) == (Decimal(1), Decimal(2))


def test_truncated_gzip_is_a_format_error() -> None:
    data = _gz([HEADER_2021, *[_row(f"{DAY_S + i}", "Buy", "1", "10") for i in range(500)]])
    with pytest.raises(ArchiveFormatError, match="обірвано"):
        _parse(data[: len(data) // 2])


def test_corrupt_gzip_and_non_ascii_are_format_errors() -> None:
    data = bytearray(_gz([HEADER_2021, _row(f"{DAY_S + 1}", "Buy", "1", "10")]))
    data[12] ^= 0xFF
    with pytest.raises(ArchiveFormatError):
        _parse(bytes(data))
    with pytest.raises(ArchiveFormatError, match="ASCII"):
        _parse(gzip.compress(f"{HEADER_2021}\nцифри\n".encode()))


def test_empty_file_is_a_format_error() -> None:
    with pytest.raises(ArchiveFormatError, match="порожній"):
        _parse(gzip.compress(b""))


def test_hours_before_the_listing_floor_are_not_returned() -> None:
    hours = _parse(_gz([HEADER_2021, _row(f"{DAY_S + 5 * 3600 + 1}", "Buy", "1", "10")]), floor_ms=DAY_MS + 5 * HOUR)
    assert [hour.open_time_ms for hour in hours] == [DAY_MS + h * HOUR for h in range(5, 24)]
    assert hours[0].n_trades == 1


def test_parser_cannot_be_reused_after_finish() -> None:
    parser = DayParser(raw_symbol="BTCUSDT", day_ms=DAY_MS, floor_ms=DAY_MS)
    parser.feed(_gz([HEADER_2021]))
    parser.finish()
    with pytest.raises(RuntimeError):
        parser.feed(b"")
    with pytest.raises(RuntimeError):
        parser.finish()


def test_job_params_are_day_aligned_without_duplicates() -> None:
    end = DAY_MS + 2 * DAY
    params = order_flow_job_params((SYMBOL, OTHER_SYMBOL), DAY_MS, end, parallel_days=4)
    job = parse_order_flow_job_params(params)
    assert (job.symbols, job.start_ms, job.end_ms, job.parallel_days) == ((SYMBOL, OTHER_SYMBOL), DAY_MS, end, 4)
    assert parse_order_flow_job_params({**params, "end_ms": None}).end_ms is None
    with pytest.raises(ValueError, match="дублікати"):
        parse_order_flow_job_params({**params, "symbols": [SYMBOL, SYMBOL]})
    with pytest.raises(ValueError, match="доби"):
        parse_order_flow_job_params({**params, "start_ms": DAY_MS + HOUR})
    with pytest.raises(ValueError, match="пізніше"):
        parse_order_flow_job_params({**params, "end_ms": DAY_MS})
    with pytest.raises(ValueError, match="parallel_days"):
        parse_order_flow_job_params({**params, "parallel_days": 9})
    with pytest.raises(ValueError, match="рівно"):
        parse_order_flow_job_params({**params, "extra": 1})

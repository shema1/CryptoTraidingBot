"""`scripts/compare_test_runs.py` (T0.11): паралельний прогін мусить давати ті самі результати, що послідовний."""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path
from types import ModuleType

import pytest

from app.core.config import REPO_ROOT

SCRIPT = REPO_ROOT / "scripts" / "compare_test_runs.py"


def _load() -> ModuleType:
    spec = importlib.util.spec_from_file_location("compare_test_runs", SCRIPT)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules["compare_test_runs"] = module
    spec.loader.exec_module(module)
    return module


def _xml(path: Path, cases: dict[str, str]) -> Path:
    """cases: `class::name` -> passed|failed|error|skipped|xfail."""
    body = []
    for tid, outcome in cases.items():
        cls, name = tid.split("::")
        inner = {
            "passed": "",
            "failed": '<failure message="boom"/>',
            "error": '<error message="boom"/>',
            "skipped": '<skipped type="pytest.skip" message="reason"/>',
            "xfail": '<skipped type="pytest.xfail" message="xfail"/>',
        }[outcome]
        body.append(f'<testcase classname="{cls}" name="{name}" time="0.5">{inner}</testcase>')
    path.write_text(
        f'<testsuites><testsuite name="pytest" time="3">{"".join(body)}</testsuite></testsuites>', encoding="utf-8"
    )
    return path


BASE = {"a.t::test_1": "passed", "a.t::test_2[x]": "passed", "b.t::test_3": "skipped", "b.t::test_4": "xfail"}


def test_identical_runs_have_no_discrepancies(tmp_path: Path) -> None:
    mod = _load()
    a, b = _xml(tmp_path / "a.xml", BASE), _xml(tmp_path / "b.xml", dict(reversed(BASE.items())))
    assert mod.main([str(a), str(b)]) == 0


@pytest.mark.parametrize(
    ("change", "needle"),
    [
        ({"a.t::test_1": "failed"}, "passed"),
        ({"a.t::test_1": "skipped"}, "skipped"),  # став skipped лише в паралельному прогоні
        ({"b.t::test_4": "skipped"}, "xfail"),
        ({"a.t::test_2[x]": None}, "немає в"),  # тест загубився
        ({"c.t::test_new": "passed"}, "зайвий"),
    ],
)
def test_any_difference_fails(tmp_path: Path, capsys: pytest.CaptureFixture[str], change: dict, needle: str) -> None:
    mod = _load()
    other = {**BASE, **change}
    other = {k: v for k, v in other.items() if v is not None}
    a, b = _xml(tmp_path / "a.xml", BASE), _xml(tmp_path / "b.xml", other)
    assert mod.main([str(a), str(b)]) == 1
    assert needle in capsys.readouterr().out


def test_a_duplicated_test_fails(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    mod = _load()
    a = _xml(tmp_path / "a.xml", BASE)
    b = tmp_path / "b.xml"
    b.write_text(
        a.read_text(encoding="utf-8").replace("</testsuite>", '<testcase classname="a.t" name="test_1"/></testsuite>'),
        encoding="utf-8",
    )
    assert mod.main([str(a), str(b)]) == 1
    assert "дубль" in capsys.readouterr().out


def test_every_later_report_is_compared_with_the_first(tmp_path: Path) -> None:
    mod = _load()
    a, ok, bad = (
        _xml(tmp_path / "a.xml", BASE),
        _xml(tmp_path / "ok.xml", BASE),
        _xml(tmp_path / "bad.xml", {**BASE, "a.t::test_1": "failed"}),
    )
    assert mod.main([str(a), str(ok), str(bad)]) == 1


def test_unreadable_report_is_an_input_error(tmp_path: Path) -> None:
    mod = _load()
    with pytest.raises(SystemExit):
        mod.main([str(tmp_path / "missing.xml"), str(tmp_path / "missing2.xml")])

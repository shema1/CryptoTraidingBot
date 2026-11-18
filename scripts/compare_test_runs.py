#!/usr/bin/env python3
"""Потестово звіряє JUnit-звіти двох (або більше) прогонів pytest (задача T0.11).

Вимога: паралельний запуск (`-n auto`) не змінює результатів тестів. Еталон — послідовний прогін.
Скрипт перевіряє для кожного звіту проти першого (еталона):
- той самий набір зібраних тестів (id із параметрами): жоден не загубився і не додався;
- жоден id не зустрічається двічі в одному звіті (дубль);
- той самий результат кожного тесту: passed / failed / error / skipped / xfail (xfail — skipped з типом `xfail`
  у JUnit, тому розрізняється за повідомленням; `xpass` при `xfail_strict` — failed).
Особливо: тест, що став `skipped` лише в паралельному прогоні, — розбіжність.

Використання:
  python3 scripts/compare_test_runs.py seq.xml par1.xml [par2.xml ...]
Вихід 0 — розбіжностей немає; 1 — є (список у stdout); 2 — помилка вхідних даних.
"""
from __future__ import annotations

import sys
import xml.etree.ElementTree as ET
from collections import Counter
from dataclasses import dataclass, field
from pathlib import Path


@dataclass
class RunReport:
    path: str
    outcomes: dict[str, str] = field(default_factory=dict)
    duplicates: list[str] = field(default_factory=list)
    time_s: float = 0.0

    def counts(self) -> Counter[str]:
        return Counter(self.outcomes.values())


def _outcome(case: ET.Element) -> str:
    for tag, name in (("error", "error"), ("failure", "failed")):
        if case.find(tag) is not None:
            return name
    skipped = case.find("skipped")
    if skipped is not None:
        kind = (skipped.get("type") or "") + " " + (skipped.get("message") or "")
        return "xfail" if "xfail" in kind.lower() else "skipped"
    return "passed"


def parse_junit(path: Path) -> RunReport:
    try:
        root = ET.parse(path).getroot()
    except (OSError, ET.ParseError) as exc:
        raise SystemExit(f"не вдалося прочитати {path}: {exc}") from exc
    report = RunReport(path=str(path))
    suites = [root] if root.tag == "testsuite" else list(root.iter("testsuite"))
    for suite in suites:
        report.time_s += float(suite.get("time") or 0)
        for case in suite.iter("testcase"):
            # Той самий id = класс + ім'я (з параметрами). У файлах без класу — лише файл через classname.
            tid = f"{case.get('classname', '')}::{case.get('name', '')}"
            if tid in report.outcomes:
                report.duplicates.append(tid)
            report.outcomes[tid] = _outcome(case)
    return report


def compare(base: RunReport, other: RunReport) -> list[str]:
    problems: list[str] = []
    problems += [f"дубль у {base.path}: {t}" for t in base.duplicates]
    problems += [f"дубль у {other.path}: {t}" for t in other.duplicates]
    missing = sorted(base.outcomes.keys() - other.outcomes.keys())
    extra = sorted(other.outcomes.keys() - base.outcomes.keys())
    problems += [f"немає в {other.path}: {t}" for t in missing]
    problems += [f"зайвий у {other.path}: {t}" for t in extra]
    for tid in sorted(base.outcomes.keys() & other.outcomes.keys()):
        if base.outcomes[tid] != other.outcomes[tid]:
            problems.append(f"{tid}: {base.outcomes[tid]} ({base.path}) → {other.outcomes[tid]} ({other.path})")
    return problems


def main(argv: list[str]) -> int:
    if len(argv) < 2:
        print(__doc__)
        return 2
    reports = [parse_junit(Path(a)) for a in argv]
    base = reports[0]
    print(f"еталон {base.path}: {dict(base.counts())}, {len(base.outcomes)} тестів, {base.time_s:.0f} с (сума часу тестів)")
    bad = False
    for other in reports[1:]:
        problems = compare(base, other)
        print(f"{other.path}: {dict(other.counts())}, {len(other.outcomes)} тестів, {other.time_s:.0f} с (сума часу тестів)")
        for p in problems:
            print("  РОЗБІЖНІСТЬ:", p)
        bad = bad or bool(problems)
    print("РОЗБІЖНОСТІ Є" if bad else "розбіжностей немає")
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))

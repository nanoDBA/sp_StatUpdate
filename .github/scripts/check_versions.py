#!/usr/bin/env python3
"""Fail when the version strings of a procedure disagree with each other or with the README.

For each procedure file the header Version line, the newest history entry and the
@procedure_version default must be the same string, @procedure_version_date must be
the date inside that string, and the README's current-version line must name it.
"""

import re
import sys
from pathlib import Path

PROC_VERSION = r"\d+\.\d+\.\d+\.\d{4}\.\d{2}\.\d{2}"
DIAG_VERSION = r"\d{4}\.\d{2}\.\d{2}(?:\.\d+)?"


def _first(pattern, text, flags=re.MULTILINE):
    match = re.search(pattern, text, flags)
    return match.group(1) if match else None


def _date_in(version):
    match = re.search(r"(\d{4})\.(\d{2})\.(\d{2})", version or "")
    return "".join(match.groups()) if match else None


def check_procedure(sql, version_pattern, history_pattern):
    """Return (version, problems) for one procedure's source text."""
    problems = []
    header = _first(r"^Version:\s+(" + version_pattern + r")\b", sql)
    history = _first(history_pattern, sql)
    variable = _first(r"@procedure_version\s+varchar\(\d+\)\s*=\s*'([^']+)'", sql)
    variable_date = _first(r"@procedure_version_date\s+datetime\s*=\s*'(\d{8})'", sql)
    if header is None:
        problems.append("no header Version line found")
    if history is None:
        problems.append("no history entry found")
    if variable is None:
        problems.append("no @procedure_version default found")
    if variable_date is None:
        problems.append("no @procedure_version_date default found")
    if header and history and header != history:
        problems.append(f"header Version {header} but newest history entry {history}")
    if header and variable and header != variable:
        problems.append(f"header Version {header} but @procedure_version {variable}")
    if variable and variable_date and _date_in(variable) != variable_date:
        problems.append(f"@procedure_version {variable} but @procedure_version_date {variable_date}")
    return header or variable, problems


def check_all(proc_sql, diag_sql, readme):
    problems = []
    proc, found = check_procedure(
        proc_sql, PROC_VERSION, r"^History:\s+(" + PROC_VERSION + r")\s+-")
    problems += [f"sp_StatUpdate.sql: {p}" for p in found]
    diag, found = check_procedure(
        diag_sql, DIAG_VERSION, r"^Version:[^\n]*\n\s+(" + DIAG_VERSION + r")\s+-")
    problems += [f"sp_StatUpdate_Diag.sql: {p}" for p in found]
    line = _first(r"^(\*\*Current version:\*\*[^\n]*)$", readme)
    if line is None:
        problems.append("README.md: no 'Current version' line found")
    else:
        named = re.findall(r"`([0-9.]+)`", line)
        if proc and proc not in named:
            problems.append(f"README.md: current-version line does not name procedure version {proc}")
        if diag and diag not in named:
            problems.append(f"README.md: current-version line does not name diagnostic version {diag}")
    if proc and not re.search(r"^- \*\*" + re.escape(proc) + r"\*\*", readme, re.MULTILINE):
        problems.append(f"README.md: no version-history entry for {proc}")
    return problems


def main():
    root = Path(__file__).resolve().parents[2]
    problems = check_all(
        (root / "sp_StatUpdate.sql").read_text(encoding="utf-8-sig"),
        (root / "sp_StatUpdate_Diag.sql").read_text(encoding="utf-8-sig"),
        (root / "README.md").read_text(encoding="utf-8-sig"),
    )
    for problem in problems:
        print(f"VERSION MISMATCH: {problem}")
    if problems:
        return 1
    print("Version strings agree.")
    return 0


if __name__ == "__main__":
    sys.exit(main())

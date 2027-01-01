#!/usr/bin/env python3
"""Test the version agreement check with one agreeing sample and one fault at a time."""

from check_versions import check_all

PROC = """Version:    3.1.2.2026.05.04 (Major.Minor.Patch.YYYY.MM.DD)
            - Version logged on each run

History:    3.1.2.2026.05.04 - Newest change.
            3.1.1.2026.05.01 - Older change.
        @procedure_version varchar(20) = '3.1.2.2026.05.04',
        @procedure_version_date datetime = '20260504',
"""
DIAG = """Version:    2026.05.04.1 (CalVer)
            2026.05.04.1 - Newest change.

            2026.05.01 - Older change.
        @procedure_version varchar(20) = '2026.05.04.1',
        @procedure_version_date datetime = '20260504';
"""
README = """**Current version:** `3.1.2.2026.05.04` (proc) &nbsp;·&nbsp; `2026.05.04.1` (diag)

- **3.1.2.2026.05.04** - Newest change.
"""


def problems(proc=PROC, diag=DIAG, readme=README):
    return check_all(proc, diag, readme)


def main():
    assert problems() == []

    found = problems(proc=PROC.replace("Version:    3.1.2", "Version:    3.1.3"))
    assert any("newest history entry" in p for p in found), found
    assert any("@procedure_version 3.1.2" in p for p in found), found

    found = problems(proc=PROC.replace("History:    3.1.2.2026.05.04", "History:    3.1.1.2026.05.01"))
    assert found == ["sp_StatUpdate.sql: header Version 3.1.2.2026.05.04 but newest history entry 3.1.1.2026.05.01"], found

    found = problems(proc=PROC.replace("= '3.1.2.2026.05.04'", "= '3.1.1.2026.05.01'"))
    assert any("@procedure_version 3.1.1.2026.05.01" in p for p in found), found

    found = problems(proc=PROC.replace("'20260504'", "'20260503'"))
    assert found == ["sp_StatUpdate.sql: @procedure_version 3.1.2.2026.05.04 but @procedure_version_date 20260503"], found

    found = problems(diag=DIAG.replace("= '2026.05.04.1'", "= '2026.05.04'"))
    assert any(p.startswith("sp_StatUpdate_Diag.sql: header Version") for p in found), found

    found = problems(diag=DIAG.replace("            2026.05.04.1 - Newest", "            2026.05.03 - Newest"))
    assert any("newest history entry 2026.05.03" in p for p in found), found

    found = problems(readme=README.replace("`3.1.2.2026.05.04`", "`3.1.1.2026.05.01`"))
    assert found == ["README.md: current-version line does not name procedure version 3.1.2.2026.05.04"], found

    found = problems(readme=README.replace("`2026.05.04.1`", "`2026.05.01`"))
    assert found == ["README.md: current-version line does not name diagnostic version 2026.05.04.1"], found

    found = problems(readme=README.replace("- **3.1.2.2026.05.04**", "- **3.1.1.2026.05.01**"))
    assert found == ["README.md: no version-history entry for 3.1.2.2026.05.04"], found

    found = problems(proc="no versions here")
    assert any("no header Version line" in p for p in found), found

    print("check_versions tests passed.")


if __name__ == "__main__":
    main()

#!/usr/bin/env python3
"""Test direct reads and state how comments and literal SQL text are handled."""

from check_no_temp_env_reads import find_powershell_reads, find_python_reads


def main():
    powershell = """$path = Join-Path $env:TEMP 'sql-output.sql'
[Environment]::GetEnvironmentVariable('TMP')
"""
    assert find_powershell_reads(powershell) == [(1, "TEMP"), (2, "TMP")]

    python = """import os
from os import getenv as read_env
first = os.environ["TEMP"]
second = os.environ.get("TMP")
third = read_env("TEMP")
"""
    assert find_python_reads(python) == [(3, "TEMP"), (4, "TMP"), (5, "TEMP")]

    powershell_platform = """$path = [IO.Path]::GetTempPath()
"""
    python_platform = """import tempfile
path = tempfile.gettempdir()
"""
    assert find_powershell_reads(powershell_platform) == []
    assert find_python_reads(python_platform) == []

    # Comments and single-quoted SQL literals are data; mentions inside them are ignored.
    powershell_text = """# $env:TEMP
$sql = 'SELECT "$env:TMP", [Environment]::GetEnvironmentVariable("TEMP")'
$sql = @'
SELECT '$env:TEMP', 'os.environ["TMP"]'
'@
"""
    assert find_powershell_reads(powershell_text) == []

    escaped_powershell_text = '$literal = "`$env:TEMP"\n'
    assert find_powershell_reads(escaped_powershell_text) == []

    python_text = '''# os.environ["TEMP"]
sql = "SELECT '$env:TEMP', os.environ['TMP']"
'''
    assert find_python_reads(python_text) == []

    print("PASS: direct reads are caught; platform temp APIs pass; comments and literal SQL text are ignored.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

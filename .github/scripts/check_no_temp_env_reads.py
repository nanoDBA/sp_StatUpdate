#!/usr/bin/env python3
"""Reject direct TEMP/TMP reads in tracked test and CI source files."""

import ast
import re
import subprocess
import sys
from pathlib import Path

SOURCE_SUFFIXES = {".py", ".ps1", ".psm1"}
TEMP_NAMES = {"TEMP", "TMP"}
PS_ENV_REFERENCE = re.compile(
    r"\$env:\s*(TEMP|TMP)\b|\$\{\s*env:\s*(TEMP|TMP)\s*\}", re.IGNORECASE
)
PS_ENV_GETTER = re.compile(
    r"(?:\[\s*(?:System\.)?Environment\s*\]|(?:System\.)?Environment)"
    r"\s*::\s*GetEnvironmentVariable\s*\(", re.IGNORECASE
)
PS_ENV_PROVIDER_READ = re.compile(
    r"\b(?:Get-Item|Get-ChildItem|Get-Content)\s+(?:-LiteralPath\s+|-Path\s+)?"
    r"Env:\s*(TEMP|TMP)\b", re.IGNORECASE
)


def _line_at(source, offset):
    return source.count("\n", 0, offset) + 1


def _blank(chars, start, end):
    for offset in range(start, end):
        if chars[offset] not in "\r\n":
            chars[offset] = " "


def _backtick_escaped(source, offset, lower_bound=0):
    count = 0
    cursor = offset - 1
    while cursor >= lower_bound and source[cursor] == "`":
        count += 1
        cursor -= 1
    return count % 2 == 1


def _mask_expandable_text(source, chars, start, end):
    """Blank string text but retain interpolated direct TEMP/TMP references."""
    _blank(chars, start, end)
    for match in PS_ENV_REFERENCE.finditer(source, start, end):
        if _backtick_escaped(source, match.start(), start):
            continue
        chars[match.start():match.end()] = source[match.start():match.end()]


def _here_string_end(source, start, marker):
    line_end = source.find("\n", start)
    if line_end < 0:
        return len(source)
    cursor = line_end + 1
    while cursor < len(source):
        next_end = source.find("\n", cursor)
        if next_end < 0:
            next_end = len(source)
        if source[cursor:next_end].rstrip("\r") == marker:
            return next_end
        cursor = next_end + 1
    return len(source)


def mask_powershell_non_code(source):
    """Mask comments and literal strings while preserving line numbers."""
    chars = list(source)
    length = len(source)
    i = 0
    while i < length:
        if source.startswith("<#", i):
            start = i
            depth = 1
            i += 2
            while i < length and depth:
                if source.startswith("<#", i):
                    depth += 1
                    i += 2
                elif source.startswith("#>", i):
                    depth -= 1
                    i += 2
                else:
                    i += 1
            _blank(chars, start, i)
            continue
        if source[i] == "#":
            end = source.find("\n", i)
            if end < 0:
                end = length
            _blank(chars, i, end)
            i = end
            continue
        if source.startswith("@'", i) and source[i + 2:i + 3] in {"\n", "\r"}:
            end = _here_string_end(source, i, "'@")
            _blank(chars, i, end)
            i = end
            continue
        if source.startswith('@"', i) and source[i + 2:i + 3] in {"\n", "\r"}:
            end = _here_string_end(source, i, '"@')
            _mask_expandable_text(source, chars, i, end)
            i = end
            continue
        if source[i] == "'":
            start = i
            i += 1
            while i < length:
                if source.startswith("''", i):
                    i += 2
                elif source[i] == "'":
                    i += 1
                    break
                else:
                    i += 1
            _blank(chars, start, i)
            continue
        if source[i] == '"':
            start = i
            i += 1
            while i < length:
                if source[i] == "`":
                    i = min(length, i + 2)
                elif source[i] == '"':
                    i += 1
                    break
                else:
                    i += 1
            _mask_expandable_text(source, chars, start, i)
            continue
        i += 1
    return "".join(chars)


def find_powershell_reads(source):
    code = mask_powershell_non_code(source)
    findings = []
    for match in PS_ENV_REFERENCE.finditer(code):
        if _backtick_escaped(code, match.start()):
            continue
        name = next(group for group in match.groups() if group)
        findings.append((_line_at(source, match.start()), name.upper()))
    for match in PS_ENV_PROVIDER_READ.finditer(code):
        findings.append((_line_at(source, match.start()), match.group(1).upper()))
    for match in PS_ENV_GETTER.finditer(code):
        argument = re.match(r"\s*(['\"])(TEMP|TMP)\1", source[match.end():], re.IGNORECASE)
        if argument:
            findings.append((_line_at(source, match.start()), argument.group(2).upper()))
    return sorted(set(findings))


def _string_value(node):
    if isinstance(node, ast.Constant) and isinstance(node.value, (str, bytes)):
        value = node.value.decode(errors="ignore") if isinstance(node.value, bytes) else node.value
        return value.upper()
    return None


def _first_key_argument(call):
    if call.args:
        return _string_value(call.args[0])
    for keyword in call.keywords:
        if keyword.arg in {"key", "name"}:
            return _string_value(keyword.value)
    return None


def find_python_reads(source):
    try:
        tree = ast.parse(source)
    except SyntaxError as error:
        return [(error.lineno or 1, f"PYTHON SYNTAX: {error.msg}")]

    os_names = set()
    environ_names = set()
    getenv_names = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name == "os":
                    os_names.add(alias.asname or alias.name.split(".", 1)[0])
        elif isinstance(node, ast.ImportFrom) and node.module == "os":
            for alias in node.names:
                if alias.name == "environ":
                    environ_names.add(alias.asname or alias.name)
                elif alias.name == "getenv":
                    getenv_names.add(alias.asname or alias.name)

    def is_os_environ(node):
        return (
            isinstance(node, ast.Attribute)
            and node.attr == "environ"
            and isinstance(node.value, ast.Name)
            and node.value.id in os_names
        ) or (isinstance(node, ast.Name) and node.id in environ_names)

    findings = []
    for node in ast.walk(tree):
        key = None
        if isinstance(node, ast.Subscript) and is_os_environ(node.value):
            key = _string_value(node.slice)
        elif isinstance(node, ast.Call):
            function = node.func
            if isinstance(function, ast.Attribute) and function.attr == "get" and is_os_environ(function.value):
                key = _first_key_argument(node)
            elif isinstance(function, ast.Attribute) and function.attr == "getenv":
                if isinstance(function.value, ast.Name) and function.value.id in os_names:
                    key = _first_key_argument(node)
            elif isinstance(function, ast.Name) and function.id in getenv_names:
                key = _first_key_argument(node)
        if key in TEMP_NAMES:
            findings.append((node.lineno, key))
    return sorted(set(findings))


def tracked_source_files(repo_root):
    result = subprocess.run(
        ["git", "ls-files", "--", "tests", ".github"], cwd=repo_root,
        check=False, capture_output=True, text=True, encoding="utf-8"
    )
    if result.returncode:
        raise RuntimeError(result.stderr.strip() or "git ls-files failed")
    files = []
    for name in result.stdout.splitlines():
        path = Path(name)
        if path.suffix.lower() in SOURCE_SUFFIXES:
            files.append((path.as_posix(), repo_root / path))
    return files


def main():
    repo_root = Path(__file__).resolve().parents[2]
    try:
        files = tracked_source_files(repo_root)
    except RuntimeError as error:
        print(f"ERROR: could not list tracked source files: {error}", file=sys.stderr)
        return 2

    findings = []
    for relative, path in files:
        source = path.read_text(encoding="utf-8-sig")
        scanner = find_python_reads if path.suffix.lower() == ".py" else find_powershell_reads
        for line, name in scanner(source):
            findings.append(f"{relative}:{line}: {name if name.startswith('PYTHON SYNTAX:') else 'direct read of ' + name}")

    if findings:
        print("Direct TEMP/TMP environment reads are not allowed; use the platform temporary-directory API.")
        for finding in findings:
            print(finding)
        return 1
    print(f"OK: {len(files)} tracked PowerShell/Python file(s), no direct TEMP/TMP environment reads")
    return 0


if __name__ == "__main__":
    sys.exit(main())

#!/usr/bin/env python3
"""Reject variable or expression message arguments to RAISERROR."""

from pathlib import Path
import re
import sys


def _tokens(sql):
    """Yield (kind, value, start, end) while skipping SQL comments."""
    i = 0
    while i < len(sql):
        if sql[i].isspace():
            i += 1
            continue
        if sql.startswith("--", i):
            newline = sql.find("\n", i + 2)
            i = len(sql) if newline < 0 else newline + 1
            continue
        if sql.startswith("/*", i):
            close = sql.find("*/", i + 2)
            i = len(sql) if close < 0 else close + 2
            continue
        start = i
        if sql[i] in "Nn" and i + 1 < len(sql) and sql[i + 1] == "'":
            i += 1
        if sql[i] == "'":
            i += 1
            while i < len(sql):
                if sql[i] == "'":
                    if i + 1 < len(sql) and sql[i + 1] == "'":
                        i += 2
                        continue
                    i += 1
                    break
                i += 1
            yield "string", sql[start:i], start, i
            continue
        if sql[i] == "[":
            i += 1
            while i < len(sql):
                if sql[i] == "]":
                    if i + 1 < len(sql) and sql[i + 1] == "]":
                        i += 2
                        continue
                    i += 1
                    break
                i += 1
            yield "quoted_identifier", sql[start:i], start, i
            continue
        if sql[i].isalpha() or sql[i] in "_@#$":
            i += 1
            while i < len(sql) and (sql[i].isalnum() or sql[i] in "_@#$"):
                i += 1
            yield "word", sql[start:i], start, i
            continue
        if sql[i].isdigit():
            i += 1
            while i < len(sql) and sql[i].isdigit():
                i += 1
            yield "number", sql[start:i], start, i
            continue
        i += 1
        yield "punctuation", sql[start:i], start, i


def find_unsafe_calls(sql, _line_offset=0, _depth=0):
    tokens = list(_tokens(sql))
    findings = []
    for index, token in enumerate(tokens):
        if token[0] == "string" and _depth < 5:
            literal = token[1]
            content = literal[2:-1] if literal[:1].casefold() == "n" else literal[1:-1]
            content = content.replace("''", "'")
            has_sql_statement = re.search(
                r"(?im)^\s*(?:BEGIN|END|IF|DECLARE|SELECT|SET|EXEC|INSERT|UPDATE|DELETE)\b",
                content,
            )
            has_raiserror = re.search(r"(?im)^\s*raiserror\s*\(", content)
            if has_sql_statement and has_raiserror:
                outer_line = sql.count("\n", 0, token[2]) + 1
                findings.extend(
                    (outer_line + line - 1 + _line_offset, argument)
                    for line, argument in find_unsafe_calls(content, _depth=_depth + 1)
                )
        if token[0] != "word" or token[1].casefold() != "raiserror":
            continue
        if index + 1 >= len(tokens) or tokens[index + 1][1] != "(":
            continue
        open_index = index + 1
        depth = 0
        first_comma = None
        for current in range(open_index, len(tokens)):
            value = tokens[current][1]
            if value == "(":
                depth += 1
            elif value == ")":
                depth -= 1
                if depth == 0:
                    break
            elif value == "," and depth == 1:
                first_comma = current
                break
        if first_comma is None:
            continue
        first_arg = tokens[open_index + 1:first_comma]
        allowed = len(first_arg) == 1 and first_arg[0][0] in {"string", "number"}
        if not allowed:
            start = tokens[open_index][3]
            end = tokens[first_comma][2]
            line = sql.count("\n", 0, token[2]) + 1 + _line_offset
            findings.append((line, sql[start:end].strip()))
    return findings


def main(paths):
    failed = False
    for path_text in paths:
        path = Path(path_text)
        text = path.read_text(encoding="utf-8-sig")
        for line, first_arg in find_unsafe_calls(text):
            print(f"{path}:{line}: RAISERROR message argument must be a literal or message id: {first_arg}")
            failed = True
    if not failed:
        print(f"OK: {len(paths)} file(s), RAISERROR message arguments are literals or message ids")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))

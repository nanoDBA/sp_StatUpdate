#!/usr/bin/env python3
"""Keep README outcome-code tables aligned with values emitted by the procedure."""

import json
import re
import sys
from pathlib import Path

CODE = re.compile(r"^[A-Z][A-Z0-9_]*$")


def sql_tokens(sql):
    """Yield (kind, value) tokens, skipping T-SQL comments and preserving strings."""
    i = 0
    size = len(sql)
    while i < size:
        if sql[i].isspace():
            i += 1
            continue
        if sql.startswith("--", i):
            end = sql.find("\n", i + 2)
            i = size if end < 0 else end + 1
            continue
        if sql.startswith("/*", i):
            i += 2
            depth = 1
            while i < size and depth:
                if sql.startswith("/*", i):
                    depth += 1
                    i += 2
                elif sql.startswith("*/", i):
                    depth -= 1
                    i += 2
                else:
                    i += 1
            continue
        if sql[i] == "'":
            i += 1
            value = []
            while i < size:
                if sql.startswith("''", i):
                    value.append("'")
                    i += 2
                elif sql[i] == "'":
                    i += 1
                    break
                else:
                    value.append(sql[i])
                    i += 1
            yield "string", "".join(value)
            continue
        if sql[i] == "[":
            i += 1
            value = []
            while i < size:
                if sql.startswith("]]", i):
                    value.append("]")
                    i += 2
                elif sql[i] == "]":
                    i += 1
                    break
                else:
                    value.append(sql[i])
                    i += 1
            yield "word", "".join(value).casefold()
            continue
        if sql[i] == "@" or sql[i].isalpha() or sql[i] == "_":
            start = i
            i += 1
            while i < size and (sql[i].isalnum() or sql[i] in "_@$#"):
                i += 1
            value = sql[start:i]
            kind = "variable" if value.startswith("@") else "word"
            yield kind, value.casefold()
            continue
        yield "symbol", sql[i]
        i += 1


def _expression_strings(tokens, start):
    """Read string tokens through the current assignment expression."""
    values = []
    depth = 0
    for kind, value in tokens[start:]:
        if kind == "symbol":
            if value == "(":
                depth += 1
            elif value == ")":
                depth = max(0, depth - 1)
            elif depth == 0 and value in {",", ";"}:
                break
        elif kind == "word" and value == "go" and depth == 0:
            break
        elif kind == "string":
            values.append(value)
    return values


def _codes(values):
    found = set()
    for value in values:
        for candidate in value.split("|"):
            candidate = candidate.strip()
            if CODE.fullmatch(candidate):
                found.add(candidate)
    return found


def extract_warning_codes(sql):
    tokens = list(sql_tokens(sql))
    values = []
    for i, (kind, value) in enumerate(tokens[:-1]):
        if kind == "variable" and value == "@warningscodesout" and tokens[i + 1] == ("symbol", "="):
            values.extend(_expression_strings(tokens, i + 2))
    return _codes(values)


def extract_procedure_parameters(sql):
    """Read the parameter names from the ALTER PROCEDURE signature."""
    tokens = list(sql_tokens(sql))
    for i in range(len(tokens) - 1):
        if tokens[i:i + 2] != [("word", "alter"), ("word", "procedure")]:
            continue
        parameters = set()
        depth = 0
        for kind, value in tokens[i + 2:]:
            if kind == "symbol":
                if value == "(":
                    depth += 1
                elif value == ")":
                    depth = max(0, depth - 1)
            elif kind == "word" and value == "as" and depth == 0:
                break
            elif kind == "variable":
                parameters.add(value)
        if parameters:
            return parameters
    return set()


def _current_readme_scope(readme):
    match = re.search(r"^## Parameter Reference\b[\s\S]*?(?=^## Migrating from v2\b|\Z)", readme, re.MULTILINE)
    return match.group(0) if match else ""


def extract_reference_table_parameters(readme):
    """Find parameter references in current API and outcome reference tables."""
    scope = _current_readme_scope(readme)
    outcome_sections = []
    for heading in ("StopReason Values", "Warning Values"):
        section = re.search(
            rf"^### {re.escape(heading)}\s*$([\s\S]*?)(?=^### |\Z)",
            readme,
            re.MULTILINE,
        )
        if section:
            outcome_sections.append(section.group(1))
    lines = [line for line in scope.splitlines() if line.lstrip().startswith("|")]
    for section in outcome_sections:
        lines.extend(line for line in section.splitlines() if line.lstrip().startswith("|"))
    return {name.casefold() for line in lines for name in re.findall(r"@[A-Za-z][A-Za-z0-9_]*", line)}


def extract_example_variables(readme):
    """Find @variables in current README code fences, excluding historical v2 docs."""
    scope = _current_readme_scope(readme)
    variables = set()
    in_fence = False
    for line in scope.splitlines():
        if line.lstrip().startswith("```"):
            in_fence = not in_fence
        elif in_fence:
            variables.update(name.casefold() for name in re.findall(r"@[A-Za-z][A-Za-z0-9_]*", line))
    return variables


def extract_stop_reasons(sql):
    tokens = list(sql_tokens(sql))
    values = []
    targets = {"@stop_reason", "@stopreasonout"}
    for i, (kind, value) in enumerate(tokens[:-1]):
        if kind == "variable" and value in targets and tokens[i + 1] == ("symbol", "="):
            values.extend(_expression_strings(tokens, i + 2))
        elif kind == "word" and value == "stopreason" and tokens[i + 1] == ("symbol", "="):
            values.extend(_expression_strings(tokens, i + 2))
        elif kind == "word" and value == "stopreason" and i > 0 and tokens[i - 1] == ("word", "as"):
            if tokens[i - 1][0] == "word" and i >= 2 and tokens[i - 2][0] == "string":
                values.append(tokens[i - 2][1])
    return _codes(values)


def extract_readme_table(readme, heading):
    section = re.search(
        rf"^### {re.escape(heading)}\s*$([\s\S]*?)(?=^### |\Z)",
        readme,
        re.MULTILINE,
    )
    if not section:
        return {}, [f"README is missing the '### {heading}' section"]

    rows = {}
    problems = []
    for line_number, line in enumerate(section.group(1).splitlines(), 1):
        match = re.fullmatch(r"\s*\|\s*`([A-Z][A-Z0-9_]*)`\s*\|\s*([^|]*?)\s*\|\s*", line)
        if not match:
            continue
        code, description = match.groups()
        if code in rows:
            problems.append(f"{heading}: duplicate README row for {code}")
        if not description.strip():
            problems.append(f"{heading}: README row for {code} has no description")
        rows[code] = description.strip()
    if not rows:
        problems.append(f"{heading}: no code table rows found")
    return rows, problems


def check_contract(proc_sql, readme, allowlist, diag_sql=""):
    problems = []
    stop_codes = extract_stop_reasons(proc_sql)
    warning_codes = extract_warning_codes(proc_sql)
    readme_stop, found = extract_readme_table(readme, "StopReason Values")
    problems.extend(found)
    readme_warning, found = extract_readme_table(readme, "Warning Values")
    problems.extend(found)

    missing_stop = stop_codes - set(readme_stop)
    stale_stop = set(readme_stop) - stop_codes
    if missing_stop:
        problems.append("StopReason Values missing from README: " + ", ".join(sorted(missing_stop)))
    if stale_stop:
        problems.append("StopReason Values not set by procedure: " + ", ".join(sorted(stale_stop)))

    if not isinstance(allowlist, dict):
        problems.append("warning-code allow-list must be a JSON object")
        allowlist = {}
    warning_allowlist = allowlist.get("undocumented_warning_codes", {})
    if not isinstance(warning_allowlist, dict):
        problems.append("warning-code allow-list must be a JSON object")
        warning_allowlist = {}
    for code, reason in warning_allowlist.items():
        if not isinstance(code, str) or not CODE.fullmatch(code):
            problems.append(f"warning-code allow-list has invalid code {code!r}")
        if not isinstance(reason, str) or not reason.strip():
            problems.append(f"warning-code allow-list entry {code!r} needs a reason")

    documented_warning = set(readme_warning)
    allowed_warning = set(warning_allowlist)
    undocumented = warning_codes - documented_warning - allowed_warning
    stale_warning = documented_warning - warning_codes
    stale_allowlist = allowed_warning - warning_codes
    documented_and_allowed = documented_warning & allowed_warning
    if undocumented:
        problems.append("Warning Values missing from README and allow-list: " + ", ".join(sorted(undocumented)))
    if stale_warning:
        problems.append("Warning Values not emitted by procedure: " + ", ".join(sorted(stale_warning)))
    if stale_allowlist:
        problems.append("Warning allow-list entries not emitted by procedure: " + ", ".join(sorted(stale_allowlist)))
    if documented_and_allowed:
        problems.append("Warning codes cannot be both documented and allow-listed: " + ", ".join(sorted(documented_and_allowed)))

    procedure_parameters = extract_procedure_parameters(proc_sql) | extract_procedure_parameters(diag_sql)
    if not extract_procedure_parameters(proc_sql):
        problems.append("Could not read sp_StatUpdate parameters from its ALTER PROCEDURE signature")
    if not extract_procedure_parameters(diag_sql):
        problems.append("Could not read sp_StatUpdate_Diag parameters from its ALTER PROCEDURE signature")

    table_parameters = extract_reference_table_parameters(readme)
    unknown_table_parameters = table_parameters - procedure_parameters
    if unknown_table_parameters:
        problems.append("README reference tables name parameters not present in either procedure: " + ", ".join(sorted(unknown_table_parameters)))

    example_variables = extract_example_variables(readme)
    local_allowlist = allowlist.get("example_local_variables", {}) if isinstance(allowlist, dict) else {}
    if not isinstance(local_allowlist, dict):
        problems.append("example-local-variable allow-list must be a JSON object")
        local_allowlist = {}
    for name, reason in local_allowlist.items():
        if not isinstance(name, str) or not re.fullmatch(r"@[A-Za-z][A-Za-z0-9_]*", name):
            problems.append(f"example-local-variable allow-list has invalid name {name!r}")
        if not isinstance(reason, str) or not reason.strip():
            problems.append(f"example-local-variable allow-list entry {name!r} needs a reason")
    allowed_locals = {name.casefold() for name in local_allowlist if isinstance(name, str)}
    unknown_example_variables = example_variables - procedure_parameters - allowed_locals
    stale_local_allowlist = allowed_locals - example_variables
    if unknown_example_variables:
        problems.append("README examples use variables that are neither procedure parameters nor allow-listed locals: " + ", ".join(sorted(unknown_example_variables)))
    if stale_local_allowlist:
        problems.append("Example-local-variable allow-list entries not used in README examples: " + ", ".join(sorted(stale_local_allowlist)))
    return problems


def main():
    root = Path(__file__).resolve().parents[2]
    proc_sql = (root / "sp_StatUpdate.sql").read_text(encoding="utf-8-sig")
    readme = (root / "README.md").read_text(encoding="utf-8-sig")
    allowlist_path = root / ".github" / "readme-warning-allowlist.json"
    try:
        allowlist_data = json.loads(allowlist_path.read_text(encoding="utf-8-sig"))
        allowlist = allowlist_data
    except (OSError, json.JSONDecodeError, KeyError, TypeError) as error:
        print(f"README contract check failed: cannot read warning allow-list: {error}")
        return 1

    diag_sql = (root / "sp_StatUpdate_Diag.sql").read_text(encoding="utf-8-sig")
    problems = check_contract(proc_sql, readme, allowlist, diag_sql=diag_sql)
    if problems:
        print("README contract check failed:")
        for problem in problems:
            print(f"- {problem}")
        return 1

    print(
        "README contract check passed: "
        f"{len(extract_stop_reasons(proc_sql))} StopReason values, "
        f"{len(extract_warning_codes(proc_sql))} warning codes."
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())

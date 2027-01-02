#!/usr/bin/env python3
"""Unit tests for README outcome-code contract validation."""

from check_readme_contract import (
    check_contract,
    extract_procedure_parameters,
    extract_stop_reasons,
    extract_warning_codes,
)

PROCEDURES = """
ALTER PROCEDURE dbo.MainProc (@Valid int = 0) AS
BEGIN SET @stop_reason = N'DONE'; END;
ALTER PROCEDURE dbo.DiagProc (@DiagValid bit = 0) AS
BEGIN RETURN; END;
"""
DIAG_SQL = "ALTER PROCEDURE dbo.DiagProc (@DiagValid bit = 0) AS RETURN;"


def test_source_extraction_ignores_comments_and_message_text():
    sql = """
    -- SET @stop_reason = N'COMMENTED_STOP';
    /* nested /* SET @WarningsCodesOut = N'COMMENTED_WARNING'; */ ignored */
    DECLARE @stop_reason nvarchar(50);
    SET @stop_reason = N'INITIAL';
    SET @StopReasonOut = N'OUTPUT_REASON';
    SET @WarningsCodesOut = ISNULL(@WarningsCodesOut + N'|', N'') + N'WARN_ONE';
    IF 1 = 1 SET @stop_reason = CASE WHEN 1 = 1 THEN N'CASE_REASON' ELSE N'OTHER_REASON' END;
    UPDATE dbo.Log SET StopReason = CONVERT(nvarchar(50), N'DIRECT_REASON');
    SELECT StopReason = N'ROW_REASON';
    SELECT N'ALIAS_REASON' AS StopReason;
    SELECT N'@WarningsCodesOut = N''NOT_A_CODE''' AS Message;
    """
    assert extract_stop_reasons(sql) == {
        "INITIAL", "OUTPUT_REASON", "CASE_REASON", "OTHER_REASON",
        "DIRECT_REASON", "ROW_REASON", "ALIAS_REASON"
    }
    assert extract_warning_codes(sql) == {"WARN_ONE"}
    assert extract_procedure_parameters(PROCEDURES) == {"@valid"}


def test_warning_codes_allowlist_requires_a_reason_and_real_code():
    sql = PROCEDURES + "SET @stop_reason = N'DONE'; SET @WarningsCodesOut = N'DOCUMENTED'; SET @WarningsCodesOut = N'INTERNAL_ONLY';"
    readme = """### StopReason Values
| Code | When it appears |
|---|---|
| `DONE` | Normal completion. |

### Warning Values
| Code | When it appears |
|---|---|
| `DOCUMENTED` | The documented condition. |
"""
    allowlist = {"undocumented_warning_codes": {"INTERNAL_ONLY": "debug-only internal telemetry"}, "example_local_variables": {}}
    problems = check_contract(sql, readme, allowlist, diag_sql=DIAG_SQL)
    assert problems == [], problems
    allowlist["undocumented_warning_codes"] = {"INTERNAL_ONLY": "", "STALE": "not emitted"}
    problems = check_contract(sql, readme, allowlist, diag_sql=DIAG_SQL)
    assert any("needs a reason" in problem for problem in problems), problems
    assert any("not emitted by procedure: STALE" in problem for problem in problems), problems


def test_readme_tables_must_match_the_code_exactly():
    sql = PROCEDURES + "SET @stop_reason = N'DONE'; SET @WarningsCodesOut = N'WARN';"
    readme = """### StopReason Values
| Code | When it appears |
|---|---|
| `OLD` | A stale value. |

### Warning Values
| Code | When it appears |
|---|---|
| `WARN` | A warning. |
"""
    problems = check_contract(sql, readme, {}, diag_sql=DIAG_SQL)
    assert any("StopReason Values missing from README: DONE" in problem for problem in problems), problems
    assert any("StopReason Values not set by procedure: OLD" in problem for problem in problems), problems


def test_reference_tables_reject_parameters_missing_from_both_procedures():
    sql = PROCEDURES + "SET @stop_reason = N'DONE'; SET @WarningsCodesOut = N'WARN';"
    readme = """## Parameter Reference
| Parameter | Description |
|---|---|
| `@Valid` | Main procedure parameter. |
| `@NotAParameter` | Typo introduced for this test. |
| `@DiagValid` | Diagnostic procedure parameter. |

### StopReason Values
| Code | When it appears |
|---|---|
| `DONE` | Normal completion. |

### Warning Values
| Code | When it appears |
|---|---|
| `WARN` | Normal warning. |
"""
    problems = check_contract(sql, readme, {}, diag_sql=DIAG_SQL)
    assert any("@notaparameter" in problem for problem in problems), problems


def test_outcome_table_parameter_names_are_checked_too():
    sql = PROCEDURES + "SET @stop_reason = N'DONE'; SET @WarningsCodesOut = N'WARN';"
    readme = """## Parameter Reference
### StopReason Values
| Code | When it appears |
|---|---|
| `DONE` | Normal completion. |

### Warning Values
| Code | When it appears |
|---|---|
| `WARN` | Requires `@TypoInWarningTable = 1`. |
"""
    problems = check_contract(sql, readme, {}, diag_sql=DIAG_SQL)
    assert any("@typoinwarningtable" in problem for problem in problems), problems


def test_example_local_allowlist_is_narrow_and_used():
    sql = PROCEDURES + "SET @stop_reason = N'DONE'; SET @WarningsCodesOut = N'WARN';"
    readme = """## Parameter Reference
```sql
DECLARE @ExampleLocal int;
EXEC dbo.MainProc @Valid = @ExampleLocal;
```

### StopReason Values
| Code | When it appears |
|---|---|
| `DONE` | Normal completion. |

### Warning Values
| Code | When it appears |
|---|---|
| `WARN` | Normal warning. |
"""
    allowlist = {"undocumented_warning_codes": {}, "example_local_variables": {"@ExampleLocal": "Local value used in the SQL example."}}
    assert check_contract(sql, readme, allowlist, diag_sql=DIAG_SQL) == []
    allowlist["example_local_variables"]["@StaleLocal"] = "No longer used."
    assert any("@stalelocal" in problem for problem in check_contract(sql, readme, allowlist, diag_sql=DIAG_SQL))


if __name__ == "__main__":
    test_source_extraction_ignores_comments_and_message_text()
    test_warning_codes_allowlist_requires_a_reason_and_real_code()
    test_readme_tables_must_match_the_code_exactly()
    test_reference_tables_reject_parameters_missing_from_both_procedures()
    test_outcome_table_parameter_names_are_checked_too()
    test_example_local_allowlist_is_narrow_and_used()
    print("README contract tests passed.")

#!/usr/bin/env python3
"""Unit tests for README outcome-code contract validation."""

from check_readme_contract import check_contract, extract_stop_reasons, extract_warning_codes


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


def test_warning_codes_allowlist_requires_a_reason_and_real_code():
    sql = "SET @stop_reason = N'DONE'; SET @WarningsCodesOut = N'DOCUMENTED'; SET @WarningsCodesOut = N'INTERNAL_ONLY';"
    readme = """### StopReason Values
| Code | When it appears |
|---|---|
| `DONE` | Normal completion. |

### Warning Values
| Code | When it appears |
|---|---|
| `DOCUMENTED` | The documented condition. |
"""
    problems = check_contract(sql, readme, {"INTERNAL_ONLY": "debug-only internal telemetry"})
    assert problems == [], problems
    problems = check_contract(sql, readme, {"INTERNAL_ONLY": "", "STALE": "not emitted"})
    assert any("needs a reason" in problem for problem in problems), problems
    assert any("not emitted by procedure: STALE" in problem for problem in problems), problems


def test_readme_tables_must_match_the_code_exactly():
    sql = "SET @stop_reason = N'DONE'; SET @WarningsCodesOut = N'WARN';"
    readme = """### StopReason Values
| Code | When it appears |
|---|---|
| `OLD` | A stale value. |

### Warning Values
| Code | When it appears |
|---|---|
| `WARN` | A warning. |
"""
    problems = check_contract(sql, readme, {})
    assert any("StopReason Values missing from README: DONE" in problem for problem in problems), problems
    assert any("StopReason Values not set by procedure: OLD" in problem for problem in problems), problems


if __name__ == "__main__":
    test_source_extraction_ignores_comments_and_message_text()
    test_warning_codes_allowlist_requires_a_reason_and_real_code()
    test_readme_tables_must_match_the_code_exactly()
    print("README contract tests passed.")

#!/usr/bin/env python3
"""Unit tests for the RAISERROR message-format check."""

import unittest

from check_raiserror_format import find_unsafe_calls


class RaiserrorFormatTests(unittest.TestCase):
    def test_accepts_literal_format_with_arguments(self):
        sql = "RAISERROR(N'failed %s', 16, 1, @detail);"
        self.assertEqual(find_unsafe_calls(sql), [])

    def test_rejects_variable_message(self):
        sql = "RAISERROR(@message, 16, 1);"
        self.assertEqual(find_unsafe_calls(sql), [(1, "@message")])

    def test_rejects_concatenated_message(self):
        sql = "RAISERROR(N'failed: ' + @detail, 16, 1);"
        self.assertEqual(find_unsafe_calls(sql), [(1, "N'failed: ' + @detail")])

    def test_ignores_comments_and_string_contents(self):
        sql = "-- RAISERROR(@comment, 16, 1);\nSELECT N'RAISERROR(@text, 16, 1)';"
        self.assertEqual(find_unsafe_calls(sql), [])

    def test_checks_dynamic_sql_but_not_plain_message_text(self):
        sql = "DECLARE @sql nvarchar(max) = N'BEGIN\n  RAISERROR(@message, 16, 1);\nEND';"
        self.assertEqual(find_unsafe_calls(sql), [(2, "@message")])


if __name__ == "__main__":
    unittest.main()

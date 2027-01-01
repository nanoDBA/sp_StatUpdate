from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from release_gate import EXPECTED_RELEASE_SUITES, evaluate_gate, evaluate_version, validate_run, validate_suite_occurrences
from results_store import MemoryResultsStore, validate_persistable_run, write_run_list

COMMIT = "a" * 40
FINGERPRINT = "b" * 64


def valid_record(version="2022"):
    suites = [
        {
            "suite": name,
            "expected_count": 1,
            "started_at": "2026-11-12T12:00:00+00:00",
            "duration_ms": 1,
            "checks": [{"check": "sample", "result": "PASS", "duration_ms": 1}],
        }
        for name in sorted(EXPECTED_RELEASE_SUITES)
    ]
    return {
        "run_id": "run-test",
        "commit": COMMIT,
        "tooling_sha256": FINGERPRINT,
        "orchestration_id": "unit-test",
        "sql_version": version,
        "sql_build": "16.0.test",
        "started_at": "2026-11-12T12:00:00+00:00",
        "ended_at": "2026-11-12T12:01:00+00:00",
        "duration_ms": 60_000,
        "server_alive_at_end": True,
        "suites": suites,
    }


class PortableGateTests(unittest.TestCase):
    def test_only_filtered_trials_may_contain_a_suite_subset(self):
        self.assertEqual(
            {"LateParallelWorker"},
            validate_suite_occurrences({"LateParallelWorker": 1}, 1, allow_filtered_trial=True),
        )
        with self.assertRaises(ValueError):
            validate_suite_occurrences({"LateParallelWorker": 1}, 1, allow_filtered_trial=False)
        with self.assertRaises(ValueError):
            validate_suite_occurrences({}, 1, allow_filtered_trial=True)

    def test_single_version_accepts_complete_portable_run_without_ssms(self):
        record = valid_record()
        self.assertEqual([], validate_run(record, require_ssms=False))
        self.assertTrue(evaluate_version(COMMIT, "2022", record).would_tag)

    def test_single_version_rejects_missing_declared_suite(self):
        record = valid_record()
        record["suites"].pop()
        decision = evaluate_version(COMMIT, "2022", record)
        self.assertFalse(decision.would_tag)
        self.assertIn("missing_suite", {item.code for item in decision.refusals})

    def test_filtered_trial_cannot_be_a_release_verdict(self):
        record = valid_record()
        record["orchestration_id"] = "trial-single-suite"
        record["suites"] = [next(suite for suite in record["suites"] if suite["suite"] == "LateParallelWorker")]
        record["suites"][0]["checks"][0].update(result="FAIL", reason="expected red trial")
        self.assertEqual([], validate_persistable_run(record, require_ssms=False, require_complete=False))
        with tempfile.TemporaryDirectory() as directory:
            trial_path = Path(directory) / "trial.json"
            write_run_list(trial_path, record, require_ssms=False, require_complete=False)
            self.assertEqual("FAIL", json.loads(trial_path.read_text(encoding="utf-8"))["suites"][0]["checks"][0]["result"])
        store = MemoryResultsStore()
        store.save_run(record)
        saved = store.runs_for_commit(COMMIT, FINGERPRINT)[0]
        self.assertEqual("FAIL", saved["suites"][0]["checks"][0]["result"])
        decision = evaluate_version(COMMIT, "2022", record)
        self.assertFalse(decision.would_tag)
        self.assertIn("missing_suite", {item.code for item in decision.refusals})
        gate = evaluate_gate(COMMIT, [record], lambda _issue: True)
        missing_versions = {item.detail for item in gate.refusals if item.code == "missing_version"}
        self.assertIn("no results for SQL 2022", missing_versions)

    def test_health_stop_after_a_real_failure_preserves_fail_and_skipped_suites(self):
        record = valid_record()
        record["server_alive_at_end"] = False
        record["suites"][0]["checks"][0].update(result="FAIL", reason="real suite failure")
        record["suites"][1]["checks"][0].update(
            result="SKIPPED",
            reason="not run: server health probe failed after an earlier suite failure",
            issue="health-probe-failed",
        )
        self.assertEqual([], validate_run(record, require_ssms=False))
        decision = evaluate_version(COMMIT, "2022", record)
        self.assertFalse(decision.would_tag)
        codes = {item.code for item in decision.refusals}
        self.assertIn("fail", codes)
        self.assertIn("server_down_at_end", codes)
    def test_single_version_rejects_failed_check_and_wrong_identity(self):
        record = valid_record()
        record["suites"][0]["checks"][0].update(result="FAIL", reason="expected failure")
        decision = evaluate_version("c" * 40, "2019", record)
        codes = {item.code for item in decision.refusals}
        self.assertIn("fail", codes)
        self.assertIn("wrong_commit", codes)
        self.assertIn("wrong_version", codes)

    def test_release_gate_still_requires_all_versions_and_blocking_ssms_report(self):
        decision = evaluate_gate(COMMIT, [valid_record()], lambda _issue: True)
        codes = {item.code for item in decision.refusals}
        self.assertIn("missing_version", codes)
        self.assertIn("missing_ssms", codes)

    def test_unavailable_ssms_is_persisted_as_failed_blocking_check(self):
        filenames = (
            "sp_StatUpdate.sql",
            "sp_StatUpdate_Diag.sql",
            "sp_StatUpdate_XE_Session.sql",
            "sp_StatUpdate_Diag.v3.11.2-pre-fix.sql",
        )
        records = []
        unavailable_record = None
        for version in ("2019", "2022", "2025"):
            record = valid_record(version)
            unavailable = version == "2022"
            checks = []
            for filename in filenames:
                if unavailable:
                    result = "FAIL"
                    reason = "SSMS unavailable (VirtualizationException)"
                elif filename == "sp_StatUpdate_Diag.v3.11.2-pre-fix.sql":
                    result = "PASS"
                    reason = "SSMS 22.11.3; expected pre-fix parser rejection: Msg 102 batch 2 line 3"
                else:
                    result = "PASS"
                    reason = "SSMS 22.11.3; syntax check passed"
                checks.append({"check": filename, "result": result, "reason": reason, "duration_ms": 1})
            record["suites"].append(
                {
                    "suite": "SSMS",
                    "expected_count": len(filenames),
                    "started_at": "2026-11-12T12:00:00+00:00",
                    "duration_ms": len(filenames),
                    "checks": checks,
                }
            )
            records.append(record)
            if unavailable:
                unavailable_record = record

        self.assertEqual([], validate_run(unavailable_record))
        self.assertEqual([], validate_persistable_run(unavailable_record))
        decision = evaluate_gate(COMMIT, records, lambda _issue: True)
        self.assertFalse(decision.would_tag)
        ssms_failures = [item for item in decision.refusals if item.code == "fail" and "SSMS/" in item.detail]
        self.assertEqual(len(filenames), len(ssms_failures))
        self.assertTrue(all("SSMS unavailable" in item.detail for item in ssms_failures))

    def test_pre_fix_ssms_control_pass_requires_recorded_parser_rejection(self):
        filenames = (
            "sp_StatUpdate.sql",
            "sp_StatUpdate_Diag.sql",
            "sp_StatUpdate_XE_Session.sql",
            "sp_StatUpdate_Diag.v3.11.2-pre-fix.sql",
        )
        records = []
        for version in ("2019", "2022", "2025"):
            record = valid_record(version)
            checks = [
                {
                    "check": filename,
                    "result": "PASS",
                    "reason": "SSMS 22.11.3; syntax check passed",
                    "duration_ms": 1,
                }
                for filename in filenames
            ]
            record["suites"].append(
                {
                    "suite": "SSMS",
                    "expected_count": len(filenames),
                    "started_at": "2026-11-12T12:00:00+00:00",
                    "duration_ms": len(filenames),
                    "checks": checks,
                }
            )
            records.append(record)

        decision = evaluate_gate(COMMIT, records, lambda _issue: True)
        self.assertFalse(decision.would_tag)
        self.assertIn("ssms_control", {item.code for item in decision.refusals})

    def test_local_result_file_is_written_after_validation(self):
        record = valid_record()
        with tempfile.TemporaryDirectory() as temporary:
            output = Path(temporary) / "run.json"
            write_run_list(output, record, require_ssms=False)
            self.assertEqual(record, json.loads(output.read_text(encoding="utf-8")))


if __name__ == "__main__":
    unittest.main()

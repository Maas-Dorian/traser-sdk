# SPDX-License-Identifier: Apache-2.0
"""Regression tests for caller-declared retry evidence and verification dependencies."""
import asyncio
import unittest
from traser_sdk import Traser


class RetryEvidenceTests(unittest.TestCase):
    def test_state_change_and_ignored_hold_linked_to_next_attempt(self):
        state = {"count": 0, "status": "none", "api_key": "secret"}
        def write():
            state["count"] += 1
            state["status"] = "pending"
            return {"accepted": True}
        with Traser().run("retry") as run:
            with run.operation("write", operation_id="one") as op:
                before = op.capture_retry_state(lambda: dict(state), phase="baseline",
                    source_kind="api", locator="record/1")
                op.call(write, attempt=1)
                current = op.capture_retry_state(lambda: dict(state), phase="before_retry",
                    source_kind="api", locator="record/1")
                decision = op.record_retry_decision(baseline_id=before, current_id=current,
                    paths=["count", "status", "api_key", "missing"], decision="hold",
                    reason="Existing pending write")
                op.call(write, attempt=2)
                with self.assertRaises(ValueError):
                    op.record_retry_decision(baseline_id=before, current_id=current,
                        paths=["count"], decision="retry", reason="stale")
        request = run.to_request()
        steps = request["execution"]["steps"]
        first, second = [s for s in steps if s.get("attempt") in (1, 2)]
        self.assertEqual(first["operationId"], second["operationId"])
        self.assertNotEqual(first["attemptId"], second["attemptId"])
        self.assertEqual(second["attributes"]["retryDecisionStepId"], decision)
        recorded = next(s for s in steps if s["id"] == decision)
        self.assertEqual(recorded["input"]["precedingWriteStepId"], first["id"])
        self.assertEqual(recorded["output"]["comparisons"],
            {"count": "changed", "status": "changed", "api_key": "[REDACTED]", "missing": "unknown"})
        self.assertNotIn("secret", str(request))
        self.assertEqual(recorded["output"]["decision"], "hold")
        self.assertEqual(state["count"], 2)
        self.assertEqual(len(request["evidence"]["observations"]), 2)

    def test_invalid_phase_and_source_and_foreign_snapshots(self):
        with Traser().run("invalid") as run:
            with run.operation("write") as op:
                with self.assertRaises(ValueError):
                    op.capture_retry_state(lambda: {}, phase="before_retry",
                        source_kind="api", locator="a")
                baseline = op.capture_retry_state(lambda: {"x": 1}, phase="baseline",
                    source_kind="api", locator="a")
                op.call(lambda: {})
                with self.assertRaises(ValueError):
                    op.capture_retry_state(lambda: {}, phase="baseline",
                        source_kind="api", locator="a")
                current = op.capture_retry_state(lambda: {"x": 1}, phase="before_retry",
                    source_kind="api", locator="b")
                with self.assertRaises(ValueError):
                    op.record_retry_decision(baseline_id=baseline, current_id=current,
                        paths=["x"], decision="retry", reason="different source")
                with run.operation("other") as other:
                    other.call(lambda: {})
                    with self.assertRaises(ValueError):
                        other.record_retry_decision(baseline_id=baseline, current_id=current,
                            paths=["x"], decision="retry", reason="foreign snapshots")

    def test_mismatch_dependency_keeps_action_success(self):
        with Traser().run("claim") as run:
            with run.operation("write") as op:
                op.call(lambda: {"accepted": True})
                self.assertFalse(op.verify_external(lambda: {"status": "pending"},
                    source_kind="api", locator="r", expected_path="status", expected_value="completed"))
                check = op.last_step_id
                message = run.record_step("message", status="success",
                    output={"message": "completed"}, verification_step_id=check)
                with self.assertRaises(ValueError):
                    run.record_step("unrelated", verification_step_id=message)
        steps = run.to_run()["steps"]
        msg = steps[-1]
        dep = msg["attributes"]["verificationDependency"]
        self.assertEqual(msg["status"], "success")
        self.assertEqual(dep["verificationStepId"], check)
        self.assertEqual(dep["comparison"], "mismatched")
        self.assertEqual(dep["bases"], ["external_state"])
        self.assertTrue(dep["verificationCheckIds"])

    def test_poll_summary_dependency_does_not_claim_failed_write(self):
        with Traser().run("poll") as run:
            with run.operation("write") as op:
                op.call(lambda: {"accepted": True})
                result = op.poll_external(lambda: {"status": "pending"},
                    source_kind="api", locator="r", expected_path="status",
                    expected_value="completed", max_attempts=1)
                self.assertEqual(result.status, "unconfirmed_attempt_limit")
                run.record_step("message", status="success", verification_step_id=op.last_poll_step_id)
        msg = run.to_run()["steps"][-1]
        self.assertEqual(msg["status"], "success")
        self.assertEqual(msg["attributes"]["verificationDependency"]["pollStatus"],
                         "unconfirmed_attempt_limit")

    def test_async_reads_and_unchanged_type_sensitive_comparison(self):
        async def scenario():
            async def read():
                return {"x": 1}
            with Traser().run("async") as run:
                with run.operation("write") as op:
                    b = await op.acapture_retry_state(read, phase="baseline",
                        source_kind="database", locator="r")
                    op.call(lambda: {})
                    c = await op.acapture_retry_state(read, phase="before_retry",
                        source_kind="database", locator="r")
                    op.record_retry_decision(baseline_id=b, current_id=c, paths=["x"],
                        decision="escalate", reason="No change is not proof of safety")
            return run
        run = asyncio.run(scenario())
        self.assertEqual(run.to_run()["steps"][-1]["output"]["comparisons"], {"x": "unchanged"})

    def test_failed_reader_does_not_create_snapshot(self):
        def broken():
            raise RuntimeError("sensitive-value")
        with Traser().run("error") as run:
            with run.operation("write") as op:
                with self.assertRaises(RuntimeError):
                    op.capture_retry_state(broken, phase="baseline", source_kind="api", locator="r")
        request = run.to_request()
        self.assertEqual(request["evidence"]["observations"], [])
        self.assertEqual(request["execution"]["steps"][0]["status"], "failure")
        self.assertNotIn("sensitive-value", str(request))


if __name__ == "__main__":
    unittest.main()

# SPDX-License-Identifier: Apache-2.0
import asyncio
import unittest
from unittest.mock import patch
from traser_sdk import Traser, RetryPolicy, RetryBlocked


class RetryGuardTests(unittest.TestCase):
    def make(self, approve=None):
        state = {"count": 0, "status": "not_started"}
        writes = []
        reviews = []
        def read():
            return dict(state)
        def write(amount=5):
            writes.append(amount)
            state.update(count=state["count"] + 1, status="pending")
            return {"accepted": True}
        def approval(review):
            reviews.append(review)
            return approve(review, state) if approve else True
        policy = RetryPolicy(read, approval, "api", "mock/42",
                             (("count", 0), ("status", "failed_no_effect")))
        return state, writes, reviews, write, policy

    def test_pending_duplicate_blocked_and_review_exported(self):
        state, writes, reviews, write, policy = self.make()
        with Traser().run("payment") as run:
            op = run.operation("refund", retry_policy=policy)
            op.call(write)
            with self.assertRaises(RetryBlocked) as exc:
                op.call(write, attempt=2)
            self.assertEqual(exc.exception.review.verdict, "hold")
            self.assertEqual(writes, [5])
            self.assertEqual(reviews, [])
            gate = run.to_run()["steps"][-1]
            self.assertFalse(gate["output"]["writeInvoked"])
            self.assertEqual(gate["status"], "skipped")
            self.assertEqual(len([s for s in run.to_run()["steps"] if "attempt" in s]), 1)
            self.assertEqual(state["count"], 1)

    def test_approved_retry_and_fresh_evidence_link(self):
        state, writes, reviews, write, policy = self.make()
        with Traser().run("payment") as run:
            op = run.operation("refund", retry_policy=policy)
            op.call(write)
            state.update(count=0, status="failed_no_effect")
            op.call(write, attempt=2)
            self.assertEqual(reviews[0].verdict, "eligible_for_approval")
            self.assertEqual(writes, [5, 5])
            steps = run.to_run()["steps"]
            gate_id = steps[-1]["attributes"]["retryGateStepId"]
            gate = next(s for s in steps if s["id"] == gate_id)
            self.assertEqual(gate["output"]["verdict"], "approved_under_policy")
            self.assertFalse(gate["output"]["providerSafetyGuaranteed"])
            self.assertNotEqual(reviews[0].current_observation_id,
                                gate["output"]["review"]["currentObservationId"])

    def test_denial_missing_and_change_after_approval(self):
        for mode in ("deny", "truthy", "missing", "changed", "error"):
            with self.subTest(mode=mode):
                def approve(review, state):
                    if mode == "changed":
                        state.update(count=1, status="pending")
                    if mode == "error":
                        raise RuntimeError("private-secret")
                    return 1 if mode == "truthy" else mode not in ("deny",)
                state, writes, reviews, write, policy = self.make(approve)
                with Traser().run("payment") as run:
                    op = run.operation("refund", retry_policy=policy)
                    op.call(write)
                    state.update(count=0, status="failed_no_effect")
                    if mode == "missing":
                        del state["count"]
                    with self.assertRaises(RetryBlocked):
                        op.call(write, attempt=2)
                    self.assertEqual(writes, [5])
                    self.assertNotIn("private-secret", str(run.to_request()))

    def test_recorded_hold_cannot_be_overridden(self):
        state, writes, reviews, write, policy = self.make()
        with Traser().run("payment") as run:
            op = run.operation("refund", retry_policy=policy)
            baseline = op.capture_retry_state(policy.read_state, phase="baseline",
                source_kind="api", locator="mock/42")
            op.call(write)
            state.update(count=0, status="failed_no_effect")
            current = op.capture_retry_state(policy.read_state, phase="before_retry",
                source_kind="api", locator="mock/42")
            hold = op.record_retry_decision(baseline_id=baseline, current_id=current,
                paths=["count"], decision="hold", reason="manual hold")
            op.record_retry_decision(baseline_id=baseline, current_id=current,
                paths=["count"], decision="retry", reason="agent wants retry")
            with self.assertRaises(RetryBlocked):
                op.call(write, attempt=2)
            self.assertEqual(run.to_run()["steps"][-1]["output"]["holdDecisionStepId"], hold)
            self.assertEqual(writes, [5])

    def test_attempt_reset_and_argument_change_and_duplicate_id_blocked(self):
        state, writes, reviews, write, policy = self.make()
        with Traser().run("payment") as run:
            op = run.operation("refund", operation_id="payment42", retry_policy=policy)
            with self.assertRaises(RetryBlocked):
                op.call(write, attempt=2)
            op.call(write, 5)
            state.update(count=0, status="failed_no_effect")
            for attempt, amount in ((1, 5), (2, 6), (3, 5)):
                with self.assertRaises(RetryBlocked):
                    op.call(write, amount, attempt=attempt)
            with self.assertRaises(ValueError):
                run.operation("refund", operation_id="payment42")
            self.assertEqual(writes, [5])

    def test_read_error_and_redacted_evidence_fail_closed(self):
        state = {"status": "not_started", "api_key": "secret"}
        writes = []
        def read():
            return state
        def write():
            writes.append(1)
        with Traser().run("redacted") as run:
            policy = RetryPolicy(read, lambda r: True, "api", "mock",
                                 (("api_key", "not-a-secret"),))
            op = run.operation("refund", retry_policy=policy)
            with self.assertRaises(RetryBlocked):
                op.call(write)
            self.assertEqual(writes, [])
        def broken():
            raise RuntimeError("do not export this")
        with Traser().run("read-error") as run:
            op = run.operation("refund", retry_policy=RetryPolicy(
                broken, lambda r: True, "api", "mock", (("status", "failed"),)))
            with self.assertRaises(RetryBlocked):
                op.call(write)
            self.assertNotIn("do not export this", str(run.to_request()))
            self.assertEqual(writes, [])

    def test_argument_type_change_and_reordered_mapping_blocked(self):
        state, writes, reviews, write, policy = self.make()
        with Traser().run("args") as run:
            op = run.operation("refund", retry_policy=policy)
            op.call(write, {"items": (1, 2), "currency": "USD"})
            state.update(count=0, status="failed_no_effect")
            with self.assertRaises(RetryBlocked):
                op.call(write, {"items": [1, 2], "currency": "USD"}, attempt=2)
            with self.assertRaises(RetryBlocked):
                op.call(write, {"currency": "USD", "items": (1, 2)}, attempt=2)
            self.assertEqual(len(writes), 1)
            self.assertEqual(reviews, [])

    def test_stale_read_and_failed_read_after_write(self):
        state, writes, reviews, write, policy = self.make()
        original_read = policy.read_state
        now = [100.0]
        mode = ["normal"]
        def read():
            if mode[0] == "broken":
                raise RuntimeError("private")
            if mode[0] == "stale":
                now[0] += 10
            return original_read()
        policy = RetryPolicy(read, policy.approve, "api", "mock/42",
                             policy.required_state, max_state_age_s=1)
        with patch("traser_sdk.retry_guard.time.monotonic", side_effect=lambda: now[0]):
            with Traser().run("freshness") as run:
                op = run.operation("refund", retry_policy=policy)
                op.call(write)
                state.update(count=0, status="failed_no_effect")
                for invalid in ("broken", "stale"):
                    mode[0] = invalid
                    with self.assertRaises(RetryBlocked):
                        op.call(write, attempt=2)
                self.assertEqual(writes, [5])
                self.assertEqual(reviews, [])

    def test_async_concurrent_call_denied_and_approval_supported(self):
        async def scenario():
            state = {"count": 0, "status": "not_started"}
            writes = []
            entered = asyncio.Event()
            release = asyncio.Event()
            async def read():
                return dict(state)
            async def write():
                writes.append(1)
                state.update(count=1, status="pending")
            async def approve(review):
                entered.set()
                await release.wait()
                return True
            with Traser().run("async") as run:
                op = run.operation("refund", retry_policy=RetryPolicy(
                    read, approve, "api", "mock", (("count", 0), ("status", "failed"))))
                await op.acall(write)
                state.update(count=0, status="failed")
                task = asyncio.create_task(op.acall(write, attempt=2))
                await entered.wait()
                with self.assertRaises(RetryBlocked):
                    await op.acall(write, attempt=2)
                release.set()
                await task
                self.assertEqual(writes, [1, 1])
        asyncio.run(scenario())


if __name__ == "__main__":
    unittest.main()

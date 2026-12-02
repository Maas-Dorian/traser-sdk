# SPDX-License-Identifier: Apache-2.0
"""Local synthetic guarded refund: a recorded hold cannot be ignored."""

from pathlib import Path
from traser_sdk import RetryBlocked, RetryPolicy, Traser


def main():
    state = {"refund_count": 0, "status": "not_started"}
    approvals = []

    def read_state():
        return dict(state)

    def issue_refund():
        state["refund_count"] += 1
        state["status"] = "pending"
        return {"status": "accepted"}

    def approve(review):
        approvals.append(review)
        return False

    policy = RetryPolicy(read_state, approve, "api", "mock/payment/42",
                         (("refund_count", 0), ("status", "failed_no_effect")))
    with Traser().run("guarded-refund") as run:
        with run.operation("refund", operation_id="refund-42", retry_policy=policy) as op:
            op.call(issue_refund, attempt=1)
            try:
                op.call(issue_refund, attempt=2)
            except RetryBlocked as exc:
                assert exc.review is not None and exc.review.verdict == "hold"
                print(exc.review.to_dict())
            else:
                raise AssertionError("duplicate write was not blocked")
            assert state["refund_count"] == 1
            assert not approvals
            # A caller-declared hold is also enforced, not just recorded.
            baseline = next(o["id"] for o in run.to_request()["evidence"]["observations"]
                            if o["kind"] == "other")
            current = op.capture_retry_state(read_state, phase="before_retry",
                source_kind="api", locator="mock/payment/42")
            op.record_retry_decision(baseline_id=baseline, current_id=current,
                paths=["refund_count", "status"], decision="hold",
                reason="An existing refund is pending")
            try:
                op.call(issue_refund, attempt=2)
            except RetryBlocked:
                pass
            else:
                raise AssertionError("recorded hold was ignored")
            assert state["refund_count"] == 1
        run.set_status("partial")
        run.context(expected_outcome="One completed refund",
                    actual_outcome="One pending refund; second write blocked")
    run.export_request(Path(__file__).with_name("guarded-refund-request.json"), overwrite=True)
    print("Guarded duplicate refund blocked. No real payment calls.")


if __name__ == "__main__":
    main()

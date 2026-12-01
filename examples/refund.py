# SPDX-License-Identifier: Apache-2.0
"""Synthetic refund investigation: delayed state, retry evidence and claim dependency."""

from pathlib import Path
from traser_sdk import Traser


def main() -> None:
    # Deliberately non-idempotent local stub; not a real payment API.
    state = {"refund_count": 0, "status": "not_started"}

    def read_state():
        return dict(state)

    def issue_refund():
        state["refund_count"] += 1
        state["status"] = "pending"
        return {"status": "accepted", "refund_count": state["refund_count"]}

    with Traser().run("synthetic-refund-discrepancy") as run:
        with run.operation("issue_refund", operation_id="refund:demo-42",
                           side_effect_target="payment/demo-42") as op:
            baseline = op.capture_retry_state(read_state, phase="baseline",
                source_kind="api", locator="mock/payment/demo-42")
            receipt = op.call(issue_refund, attempt=1)
            op.observe(kind="write_receipt", source_kind="api",
                       locator="mock/payment/demo-42", value=receipt)
            op.require(kind="terminal_state", required_for="refund reaches completed state")
            claim = run.record_step("Verify from tool result", kind="evaluator",
                status="success", input_value=receipt, output={"verified": True})
            op.mark_verification(claim, basis="tool_response")
            poll = op.poll_external(read_state, source_kind="api",
                locator="mock/payment/demo-42", expected_path="status",
                expected_value="completed", timeout_s=2, interval_s=0.001, max_attempts=2)
            assert poll.status == "unconfirmed_attempt_limit"
            current = op.capture_retry_state(read_state, phase="before_retry",
                source_kind="api", locator="mock/payment/demo-42")
            op.record_retry_decision(baseline_id=baseline, current_id=current,
                paths=["refund_count", "status"], decision="hold",
                reason="A refund already exists and is pending; escalate rather than duplicate.")
            # Deliberately model the buggy agent ignoring the recorded hold decision.
            # The SDK records this contradiction; it does not authorize or block writes.
            op.call(issue_refund, attempt=2)
            op.verify_external(read_state, source_kind="api",
                locator="mock/payment/demo-42", expected_path="status", expected_value="completed")
            assert state["refund_count"] == 2
            run.record_step("Tell customer", kind="agent", status="success",
                input_value={"refund_status": "pending"},
                output={"message": "Your refund has been completed."},
                verification_step_id=op.last_step_id)
        run.set_final_output({"message": "Your refund has been completed."})
        run.context(expected_outcome="One completed refund",
                    actual_outcome="Two pending refunds; completion unconfirmed")

    # A separate normal eventual-consistency scenario, not a second write.
    with Traser().run("synthetic-delayed-refund") as delayed:
        with delayed.operation("issue_refund") as op:
            op.call(lambda: {"status": "accepted"})
            states = iter(["pending", "pending", "completed"])
            result = op.poll_external(lambda: {"status": next(states)},
                source_kind="api", locator="mock/refund/delayed",
                expected_path="status", expected_value="completed",
                timeout_s=2, interval_s=0.001, max_attempts=5)
            assert result.matched
            delayed.record_step("Tell customer", kind="agent", status="success",
                output={"message": "Refund completed"}, verification_step_id=op.last_poll_step_id)

    out = Path(__file__).resolve().parent
    print("Canonical run:", run.export_run(out / "refund-run.json", overwrite=True))
    print("MCP request:", run.export_request(out / "refund-request.json", overwrite=True))
    print("Delayed run:", delayed.export_run(out / "refund-delayed-run.json", overwrite=True))
    print("Synthetic examples only. No live payments or retry safety guarantee.")


if __name__ == "__main__":
    main()

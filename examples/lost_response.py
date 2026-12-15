# SPDX-License-Identifier: Apache-2.0
"""A merchant commits a write, then its response is lost.

From the repository root: PYTHONPATH=src python examples/lost_response.py
Both cases are local fixtures. No account, network, or payment is needed.

Like reading a merged PR after a timeout, a purchase lookup can establish an
outcome without identifying the request that caused it. The reconciliation
policy below confirms only the merchant's completion record. Output and
delivery need their own evidence.
"""
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory

from traser_sdk import OperationLedger, ReconciliationPolicy


class Merchant:
    def __init__(self):
        self.journal = {}
        self.results = {}
        self.effects = []  # Test harness only. The buyer cannot inspect this.

    def fulfill(self, purchase_id, *, persist_result):
        body = b"inventory: 42 coconuts"
        self.effects.append(purchase_id)
        self.journal[purchase_id] = {"purchase_id": purchase_id, "status": "complete"}
        if persist_result:
            self.results[purchase_id] = body
            self.journal[purchase_id]["sha256"] = sha256(body).hexdigest()
        # Neither reader gets the response or a provider-side attempt ID.
        raise TimeoutError("connection closed before the buyer received a reply")


def run_case(database, purchase_id, *, persist_result):
    merchant = Merchant()
    ledger = OperationLedger(database)
    policy = ReconciliationPolicy(
        source="fixture/merchant-journal",
        status_path="status",
        status_map=(("complete", "confirmed"),),
        expected_fields=(("purchase_id", purchase_id),),
    )
    ledger.register(purchase_id, intent={"purchase_id": purchase_id}, policy=policy)
    try:
        merchant.fulfill(purchase_id, persist_result=persist_result)
    except TimeoutError:
        ledger.record_submission(purchase_id, outcome="timeout")

    # Restart the buyer. Reconcile against the merchant's record for the order.
    report = OperationLedger(database).reconcile(purchase_id, merchant.journal.__getitem__)
    assert report["status"] == "confirmed" and report["writeAuthorized"] is False
    print(f"\n{purchase_id}: merchant marked complete; timed-out attempt unconfirmed.")

    # Read the existing output for this order. No second fulfillment call.
    body = merchant.results.get(purchase_id)
    if body is None:
        print("HOLD: lookup returned empty; no buyer receipt; execution unknown to buyer.")
    else:
        # The buyer acknowledges only the bytes it actually received on this read.
        receipt = {"purchase_id": purchase_id, "sha256": sha256(body).hexdigest()}
        assert receipt["sha256"] == merchant.journal[purchase_id]["sha256"]
        print(f"Recovered {body!r}; buyer receipt matches the merchant digest.")
    assert (body is not None) == persist_result
    assert merchant.effects == [purchase_id]
    print("Lab-only service journal: one committed effect.")


if __name__ == "__main__":
    with TemporaryDirectory() as directory:
        database = Path(directory) / "operations.sqlite"
        run_case(database, "stored-result", persist_result=True)
        run_case(database, "missing-result", persist_result=False)

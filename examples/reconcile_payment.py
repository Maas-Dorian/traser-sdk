# SPDX-License-Identifier: Apache-2.0
"""Synthetic recovery after a payment response is lost. No real payments."""
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from traser_sdk import OperationLedger, ReconciliationPolicy


def main():
    # The existing application owns approval and payment execution.
    provider_records = {}
    with TemporaryDirectory() as directory:
        path = Path(directory) / "operations.sqlite"
        policy = ReconciliationPolicy(
            source="mock/wallet", status_path="status",
            status_map=(("settled", "confirmed"), ("broadcast", "pending")),
            expected_fields=(("operation_id", "pay-42"), ("amount_minor", 2500),
                             ("currency", "USD"), ("recipient", "mock-recipient")),
        )
        ledger = OperationLedger(path)
        ledger.register("pay-42", intent={"amount_minor": 2500, "currency": "USD",
                                         "recipient": "mock-recipient"}, policy=policy)
        ledger.record_authorization("pay-42", reference="mock-approval-42", outcome="approved")
        # Simulate the existing approved payment path completing, then a crash
        # before any receipt is recorded. Traser never calls this path.
        provider_records["pay-42"] = {"operation_id": "pay-42", "amount_minor": 2500,
                                     "currency": "USD", "recipient": "mock-recipient",
                                     "status": "settled"}
        del ledger
        recovered = OperationLedger(path)
        assert recovered.due() == ["pay-42"]
        report = recovered.reconcile("pay-42", lambda op_id: provider_records[op_id])
        assert report["status"] == "confirmed"
        assert report["writeAuthorized"] is False
        assert len(provider_records) == 1
        print(json.dumps(report, indent=2))
        print("Recovered existing payment evidence without submitting another payment.")


if __name__ == "__main__":
    main()

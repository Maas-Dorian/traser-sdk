# SPDX-License-Identifier: Apache-2.0
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from traser_sdk import OperationLedger, ReconciliationPolicy


class LedgerTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / "ledger.db"
        self.now = 1000.0
        clock = patch("traser_sdk.reconciliation.time.time", side_effect=lambda: self.now)
        clock.start()
        self.addCleanup(clock.stop)
        self.policy = ReconciliationPolicy("mock/wallet", "status",
            (("settled", "confirmed"), ("pending", "pending"), ("failed", "failed")),
            (("id", "p1"), ("amount", 25)), interval_s=2, deadline_s=20, max_attempts=3)
        self.ledger = OperationLedger(self.path)
        self.ledger.register("p1", intent={"amount": 25}, policy=self.policy)

    def evidence(self, status="settled"):
        return {"id": "p1", "amount": 25, "status": status}

    def test_recover_without_receipt(self):
        reopened = OperationLedger(self.path)
        self.assertEqual(reopened.due(), ["p1"])
        result = reopened.reconcile("p1", lambda _: self.evidence())
        self.assertEqual(result["status"], "confirmed")
        self.assertFalse(result["writeAuthorized"])
        self.assertEqual(reopened.due(), [])

    def test_pending_and_restart(self):
        self.ledger.record_submission("p1", outcome="timeout")
        result = self.ledger.reconcile("p1", lambda _: self.evidence("pending"))
        self.assertEqual(result["status"], "pending")
        self.assertEqual(self.ledger.due(), [])
        self.now += 2
        result = OperationLedger(self.path).reconcile("p1", lambda _: self.evidence())
        self.assertEqual(result["status"], "confirmed")
        self.assertEqual(result["attempts"], 2)

    def test_mismatch_and_unknown_and_attempt_limit(self):
        for value in ({"id": "other", "amount": 25, "status": "settled"},
                      {"id": "p1", "amount": True, "status": "settled"},
                      {"id": "p1", "amount": 25, "status": "unrecognized"}):
            result = self.ledger.reconcile("p1", lambda _: value)
            self.assertEqual(result["status"], "unresolved")
            self.now += 2
        self.assertTrue(result["automaticChecksStopped"])
        self.assertFalse(result["writeAuthorized"])

    def test_read_error_redacts_message(self):
        def broken(_):
            raise RuntimeError("private credential")
        result = self.ledger.reconcile("p1", broken)
        self.assertEqual(result["reason"], "read_failed")
        self.assertNotIn("private credential", str(result))

    def test_deadline_does_not_call_reader(self):
        self.now += 21
        def never(_):
            self.fail("reader invoked after deadline")
        result = self.ledger.reconcile("p1", never)
        self.assertEqual(result["reason"], "deadline_elapsed")
        self.assertTrue(result["automaticChecksStopped"])

    def test_registration_conflict(self):
        self.ledger.register("p1", intent={"amount": 25}, policy=self.policy)
        with self.assertRaises(ValueError):
            self.ledger.register("p1", intent={"amount": 26}, policy=self.policy)

    def test_crashed_reader_lease_recovery(self):
        def crash(_):
            raise KeyboardInterrupt()
        with self.assertRaises(KeyboardInterrupt):
            self.ledger.reconcile("p1", crash, lease_s=3)
        self.assertEqual(self.ledger.due(), [])
        self.now += 4
        result = OperationLedger(self.path).reconcile("p1", lambda _: self.evidence())
        self.assertEqual(result["status"], "confirmed")
        self.assertEqual(result["attempts"], 2)

    def test_stale_worker_cannot_overwrite_newer_observation(self):
        def slow(_):
            self.now += 4
            newer = OperationLedger(self.path).reconcile("p1", lambda _: self.evidence())
            self.assertEqual(newer["status"], "confirmed")
            return self.evidence("pending")
        result = self.ledger.reconcile("p1", slow, lease_s=3)
        self.assertEqual(result["status"], "confirmed")
        self.assertEqual(len([e for e in result["events"] if e["kind"] == "external_observation"]), 1)

    def test_redacted_evidence_never_confirms(self):
        policy = ReconciliationPolicy("mock", "status", (("ok", "confirmed"),),
                                      (("api_key", "secret"),))
        self.ledger.register("p2", intent={}, policy=policy)
        result = self.ledger.reconcile("p2", lambda _: {"api_key": "secret", "status": "ok"})
        self.assertEqual(result["status"], "unresolved")
        self.assertNotIn("secret", str(result))

    def test_terminal_failure_does_not_authorize_write(self):
        result = self.ledger.reconcile("p1", lambda _: self.evidence("failed"))
        self.assertEqual(result["status"], "failed")
        self.assertFalse(result["writeAuthorized"])
        self.assertTrue(result["automaticChecksStopped"])


if __name__ == "__main__":
    unittest.main()

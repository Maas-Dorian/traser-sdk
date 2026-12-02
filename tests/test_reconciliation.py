# SPDX-License-Identifier: Apache-2.0
import subprocess
import sys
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
        import time
        self.real_time = time.time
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

    def test_secret_paths_and_intent_rejected(self):
        with self.assertRaises(ValueError):
            ReconciliationPolicy("mock", "status", (("ok", "confirmed"),),
                                 (("api_key", "secret"),))
        with self.assertRaises(ValueError):
            self.ledger.register("p2", intent={"api_key": "secret"}, policy=self.policy)

    def test_authorization_report_is_not_authorization(self):
        self.ledger.record_authorization("p1", reference="approval-42", outcome="approved")
        result = self.ledger.report("p1")
        self.assertFalse(result["writeAuthorized"])
        self.assertEqual(result["events"][-1]["evidence"]["basis"], "application_reported")

    def test_process_exit_after_intent_commit(self):
        path = Path(self.temp.name) / "crash.db"
        code = """
import os, sys
from traser_sdk import OperationLedger, ReconciliationPolicy
ledger = OperationLedger(sys.argv[1])
policy = ReconciliationPolicy("mock", "status", (("settled", "confirmed"),),
                             (("id", "p1"),))
ledger.register("p1", intent={"amount": 25}, policy=policy)
os._exit(17)
"""
        proc = subprocess.run([sys.executable, "-c", code, str(path)], check=False)
        self.assertEqual(proc.returncode, 17)
        with patch("traser_sdk.reconciliation.time.time", new=self.real_time):
            reopened = OperationLedger(path)
            result = reopened.reconcile("p1", lambda _: {"id": "p1", "status": "settled"})
            self.assertEqual(result["status"], "confirmed")

    def test_terminal_failure_does_not_authorize_write(self):
        result = self.ledger.reconcile("p1", lambda _: self.evidence("failed"))
        self.assertEqual(result["status"], "failed")
        self.assertFalse(result["writeAuthorized"])
        self.assertTrue(result["automaticChecksStopped"])


if __name__ == "__main__":
    unittest.main()

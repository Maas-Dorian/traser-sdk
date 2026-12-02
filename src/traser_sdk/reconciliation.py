# SPDX-License-Identifier: Apache-2.0
"""Read-only, durable reconciliation of externally executed operations.

The application owns operation identity, authorization, provider correlation and
status semantics. No submission or retry callback exists in this module.
Single-host SQLite pilot; one reconciliation worker per ledger is recommended.
"""
from __future__ import annotations

import inspect
import json
import math
import os
import re
import sqlite3
import time
import uuid
from contextlib import closing, contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable

from .recorder import _capture, _MISSING, _secret_key

_PATH = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)*$")
_STATES = {"confirmed", "pending", "failed", "unresolved"}
_MAX_BYTES = 128 * 1024


def _label(value, name):
    if not isinstance(value, str) or not value.strip() or len(value) > 256:
        raise ValueError(name + " must be a nonempty string of at most 256 characters")
    return value


def _path(value):
    if not isinstance(value, str) or len(value) > 256 or not _PATH.fullmatch(value) or any(
            key in {"__proto__", "prototype", "constructor"} or _secret_key(key) for key in value.split(".")):
        raise ValueError("invalid scalar field path")
    return value


def _scalar(value):
    return (type(value) in (str, int, float, bool, type(None))
            and (type(value) is not float or math.isfinite(value))
            and (type(value) is not str or value != "[REDACTED]"))


def _field(data, path):
    for key in path.split("."):
        if not isinstance(data, dict) or key not in data:
            return _MISSING
        data = data[key]
    return data if _scalar(data) else _MISSING


def _same(a, b):
    return type(a) is type(b) and a == b


def _json(value):
    safe, warning = _capture(value, _MAX_BYTES)
    if safe is _MISSING:
        raise ValueError("evidence cannot be captured")
    return json.dumps(safe, ensure_ascii=False, allow_nan=False, separators=(",", ":"))


@dataclass(frozen=True)
class ReconciliationPolicy:
    """Explicit status mapping and identity checks, owned by the application.

    expected_fields must include a stable provider-correlated operation ID and
    any other critical intent fields. The adapter must normalize actual provider
    evidence, not echo expected values. A missing field never confirms anything.
    """
    source: str
    status_path: str
    status_map: tuple[tuple[Any, str], ...]
    expected_fields: tuple[tuple[str, Any], ...]
    interval_s: float = 5
    deadline_s: float = 300
    max_attempts: int = 20

    def __post_init__(self):
        _label(self.source, "source")
        _path(self.status_path)
        if not isinstance(self.status_map, (tuple, list)) or not 1 <= len(self.status_map) <= 50:
            raise ValueError("provide 1 to 50 provider status mappings")
        statuses = []
        for value, state in self.status_map:
            if not _scalar(value) or state not in _STATES or any(_same(value, v) for v, _ in statuses):
                raise ValueError("invalid or duplicate provider status")
            statuses.append((value, state))
        if not isinstance(self.expected_fields, (tuple, list)) or not 1 <= len(self.expected_fields) <= 20:
            raise ValueError("provide 1 to 20 identity/intent conditions")
        fields = []
        for path, expected in self.expected_fields:
            _path(path)
            if path == self.status_path or not _scalar(expected) or expected is None or expected == "":
                raise ValueError("identity condition must be a nonempty scalar, separate from status")
            fields.append((path, expected))
        if len({p for p, _ in fields}) != len(fields):
            raise ValueError("duplicate identity fields")
        for name, value, maximum in (("interval_s", self.interval_s, 86400),
                                     ("deadline_s", self.deadline_s, 604800)):
            if type(value) not in (int, float) or not math.isfinite(value) or not 0 < value <= maximum:
                raise ValueError("invalid " + name)
        if type(self.max_attempts) is not int or not 1 <= self.max_attempts <= 100:
            raise ValueError("max_attempts must be 1..100")
        object.__setattr__(self, "status_map", tuple(statuses))
        object.__setattr__(self, "expected_fields", tuple(fields))

    def encoded(self):
        return _json({"source": self.source, "status_path": self.status_path,
                      "status_map": self.status_map, "expected_fields": self.expected_fields,
                      "interval_s": self.interval_s, "deadline_s": self.deadline_s,
                      "max_attempts": self.max_attempts})

    @classmethod
    def decode(cls, value):
        return cls(**json.loads(value))

    def classify(self, evidence):
        for path, expected in self.expected_fields:
            if not _same(_field(evidence, path), expected):
                return "unresolved", "identity_missing_or_mismatch"
        value = _field(evidence, self.status_path)
        for known, state in self.status_map:
            if _same(value, known):
                return state, "provider_status_mapped"
        return "unresolved", "unknown_provider_status"


class OperationLedger:
    """Explicitly persistent local evidence; no background or write execution.

    Call register before submission through the existing approved payment path.
    Call record_submission after the external attempt (including on timeout).
    A registered intent without a receipt is still recoverable by identity.
    Reconcile reads only; even a failed outcome is not permission to resubmit.
    """

    def __init__(self, path: str | Path):
        self.path = Path(path)
        if str(path) == ":memory:":
            raise ValueError("a durable file path is required")
        flags = os.O_CREAT | os.O_RDWR | getattr(os, "O_NOFOLLOW", 0)
        fd = os.open(self.path, flags, 0o600)
        try:
            if os.name == "posix":
                os.fchmod(fd, 0o600)
        finally:
            os.close(fd)
        with self._tx() as db:
            db.execute("""CREATE TABLE IF NOT EXISTS reconciliation_operations (
                id TEXT PRIMARY KEY, policy TEXT NOT NULL, intent TEXT NOT NULL,
                created REAL NOT NULL, deadline REAL NOT NULL, next_check REAL NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 0, status TEXT NOT NULL DEFAULT 'unresolved',
                reason TEXT NOT NULL DEFAULT 'intent_registered', done INTEGER NOT NULL DEFAULT 0,
                lease_token TEXT, lease_until REAL, observed_at REAL)""")
            db.execute("""CREATE TABLE IF NOT EXISTS reconciliation_events (
                seq INTEGER PRIMARY KEY AUTOINCREMENT, operation_id TEXT NOT NULL,
                at REAL NOT NULL, kind TEXT NOT NULL, payload TEXT NOT NULL,
                FOREIGN KEY(operation_id) REFERENCES reconciliation_operations(id))""")

    @contextmanager
    def _tx(self):
        with closing(sqlite3.connect(self.path, timeout=5, isolation_level=None)) as db:
            db.row_factory = sqlite3.Row
            db.execute("PRAGMA foreign_keys=ON")
            db.execute("PRAGMA synchronous=FULL")
            db.execute("BEGIN IMMEDIATE")
            try:
                yield db
                db.commit()
            except BaseException:
                db.rollback()
                raise

    def _event(self, db, op_id, kind, payload, now):
        db.execute("INSERT INTO reconciliation_events(operation_id,at,kind,payload) VALUES(?,?,?,?)",
                   (op_id, now, kind, _json(payload)))

    def register(self, operation_id: str, *, intent: dict, policy: ReconciliationPolicy):
        """Persist before existing application executes; repeated identical registration is harmless."""
        _label(operation_id, "operation_id")
        if not isinstance(intent, dict) or not isinstance(policy, ReconciliationPolicy):
            raise TypeError("intent dict and ReconciliationPolicy required")
        safe_intent, warning = _capture(intent, _MAX_BYTES)
        if safe_intent is _MISSING or warning:
            raise ValueError("intent must be capturable and must not contain secret-key fields")
        encoded_intent, encoded_policy = _json(safe_intent), policy.encoded()
        # Do not store a policy that cannot survive redaction/serialization intact.
        restored = ReconciliationPolicy.decode(encoded_policy)
        if restored != policy:
            raise ValueError("policy contains uncapturable or sensitive fields")
        now = time.time()
        with self._tx() as db:
            row = db.execute("SELECT intent,policy FROM reconciliation_operations WHERE id=?",
                             (operation_id,)).fetchone()
            if row:
                if row["intent"] != encoded_intent or row["policy"] != encoded_policy:
                    raise ValueError("operation identity already registered with different intent or policy")
                return
            db.execute("""INSERT INTO reconciliation_operations(id,policy,intent,created,deadline,next_check)
                          VALUES(?,?,?,?,?,?)""",
                       (operation_id, encoded_policy, encoded_intent, now, now + policy.deadline_s, now))
            self._event(db, operation_id, "intent_registered", {"intent": json.loads(encoded_intent)}, now)

    def record_authorization(self, operation_id: str, *, reference: str, outcome: str):
        """Record an existing application authorization report; never grant approval."""
        _label(reference, "authorization reference")
        if outcome not in {"approved", "denied", "unknown"}:
            raise ValueError("invalid authorization outcome")
        with self._tx() as db:
            if not db.execute("SELECT 1 FROM reconciliation_operations WHERE id=?", (operation_id,)).fetchone():
                raise KeyError(operation_id)
            self._event(db, operation_id, "authorization_reported",
                        {"reference": reference, "outcome": outcome,
                         "basis": "application_reported"}, time.time())

    def record_submission(self, operation_id: str, *, outcome: str, receipt: dict | None = None):
        """Record an application-reported submission outcome, never a provider confirmation."""
        if outcome not in {"accepted", "timeout", "error", "unknown"}:
            raise ValueError("invalid submission outcome")
        if receipt is not None and not isinstance(receipt, dict):
            raise TypeError("receipt must be a dict")
        with self._tx() as db:
            if not db.execute("SELECT 1 FROM reconciliation_operations WHERE id=?", (operation_id,)).fetchone():
                raise KeyError(operation_id)
            self._event(db, operation_id, "submission_reported",
                        {"outcome": outcome, "receipt": receipt}, time.time())

    def report(self, operation_id: str) -> dict:
        """Structured local review, with all observations and explicit uncertainty."""
        with self._tx() as db:
            row = db.execute("SELECT * FROM reconciliation_operations WHERE id=?", (operation_id,)).fetchone()
            if row is None:
                raise KeyError(operation_id)
            events = db.execute("SELECT seq,at,kind,payload FROM reconciliation_events WHERE operation_id=? ORDER BY seq",
                                (operation_id,)).fetchall()
            now = time.time()
            stopped = bool(row["done"])
            expired = now >= row["deadline"] and not stopped
            status = "unresolved" if expired else row["status"]
            reason = "deadline_elapsed" if expired else row["reason"]
            return {"operationId": operation_id, "intent": json.loads(row["intent"]),
                    "source": json.loads(row["policy"])["source"], "status": status,
                    "policy": json.loads(row["policy"]),
                    "reason": reason, "observedAt": row["observed_at"],
                    "attempts": row["attempts"], "automaticChecksStopped": stopped or expired,
                    "nextCheckAt": None if stopped or expired else row["next_check"],
                    "writeAuthorized": False, "automaticRetry": False,
                    "events": [{"sequence": e["seq"], "at": e["at"], "kind": e["kind"],
                                "evidence": json.loads(e["payload"])} for e in events]}

    def due(self, *, limit: int = 100) -> list[str]:
        if type(limit) is not int or not 1 <= limit <= 1000:
            raise ValueError("limit must be 1..1000")
        now = time.time()
        with self._tx() as db:
            return [r["id"] for r in db.execute(
                """SELECT id FROM reconciliation_operations WHERE done=0
                   AND (next_check<=? OR deadline<=?) AND (lease_until IS NULL OR lease_until<=?)
                   ORDER BY next_check,id LIMIT ?""", (now, now, now, limit))]

    def reconcile(self, operation_id: str, reader: Callable[[str], Any], *,
                  lease_s: float = 30) -> dict:
        """Run one due read. No lock is held during I/O; stale worker results are discarded.

        Host sets provider client timeouts shorter than the lease. Reader receives
        the stable operation ID. It must be read-only and correlate actual state.
        A crashed worker's lease expires; the next worker may read again.
        """
        if not callable(reader) or type(lease_s) not in (int, float) or not math.isfinite(lease_s) or not 0 < lease_s <= 300:
            raise ValueError("invalid reader or lease")
        now, token = time.time(), uuid.uuid4().hex
        claimed = False
        with self._tx() as db:
            row = db.execute("SELECT * FROM reconciliation_operations WHERE id=?", (operation_id,)).fetchone()
            if row is None:
                raise KeyError(operation_id)
            policy = ReconciliationPolicy.decode(row["policy"])
            if not row["done"] and (row["lease_until"] is None or row["lease_until"] <= now):
                if now >= row["deadline"] or row["attempts"] >= policy.max_attempts:
                    reason = "deadline_elapsed" if now >= row["deadline"] else "attempt_limit"
                    db.execute("""UPDATE reconciliation_operations SET status='unresolved',reason=?,done=1,
                                  lease_token=NULL,lease_until=NULL WHERE id=?""", (reason, operation_id))
                    self._event(db, operation_id, "reconciliation_stopped", {"reason": reason}, now)
                elif row["next_check"] <= now:
                    db.execute("""UPDATE reconciliation_operations SET lease_token=?,lease_until=?,
                                  attempts=attempts+1 WHERE id=?""", (token, now+lease_s, operation_id))
                    self._event(db, operation_id, "read_started", {"attempt": row["attempts"]+1}, now)
                    claimed = True
        if not claimed:
            return self.report(operation_id)
        try:
            raw = reader(operation_id)
            if not isinstance(raw, dict):
                if inspect.iscoroutine(raw):
                    raw.close()
                raise TypeError("reader must return a dict")
            evidence = json.loads(_json(raw))
            state, reason = policy.classify(evidence)
        except Exception as exc:
            evidence = {"errorType": type(exc).__name__}
            state, reason = "unresolved", "read_failed"
        finished = time.time()
        with self._tx() as db:
            row = db.execute("SELECT * FROM reconciliation_operations WHERE id=?", (operation_id,)).fetchone()
            if row["lease_token"] == token:
                observed_state, observed_reason = state, reason
                if finished >= row["lease_until"] or finished >= row["deadline"]:
                    state, reason = "unresolved", "read_expired"
                # Terminal means provider-defined status at the observation time,
                # not immutable finality or permission to execute another write.
                done = state in {"confirmed", "failed"}
                if not done and (finished >= row["deadline"] or row["attempts"] >= policy.max_attempts):
                    state, reason, done = "unresolved", "deadline_elapsed" if finished >= row["deadline"] else "attempt_limit", True
                self._event(db, operation_id, "external_observation",
                            {"source": policy.source, "status": state, "reason": reason,
                             "observedClassification": observed_state, "observedReason": observed_reason,
                             "value": evidence}, finished)
                db.execute("""UPDATE reconciliation_operations SET status=?,reason=?,observed_at=?,done=?,
                              next_check=?,lease_token=NULL,lease_until=NULL WHERE id=?""",
                           (state, reason, finished, int(done), finished+policy.interval_s, operation_id))
        return self.report(operation_id)

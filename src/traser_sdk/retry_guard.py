# SPDX-License-Identifier: Apache-2.0
"""Opt-in, in-process retry gate. Application policy and approval are trusted inputs."""

from __future__ import annotations

import hashlib
import inspect
import json
import math
import re
import time
from dataclasses import dataclass
from typing import Any, Callable

_PATH = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)*$")
_UNKNOWN = object()


def _scalar(value: Any) -> bool:
    return (type(value) in (str, int, float, bool, type(None))
            and (type(value) is not float or math.isfinite(value))
            and (type(value) is not str or value != "[REDACTED]"))


def _field(state: Any, path: str) -> Any:
    for key in path.split("."):
        if not isinstance(state, dict) or key not in state:
            return _UNKNOWN
        state = state[key]
    return state if _scalar(state) else _UNKNOWN


def _same(left: Any, right: Any) -> bool:
    return type(left) is type(right) and left == right


def _signature(args: tuple, kwargs: dict, limit: int) -> str:
    # Preserve tuple/list identity, scalar types and dict iteration order.
    # Never use custom serializers, repr(), or user-defined equality.
    def encode(value, depth=0):
        if depth > 30:
            raise ValueError("argument depth limit")
        kind = type(value)
        if value is None or kind in (str, bool, int):
            return [kind.__name__, value]
        if kind is float and math.isfinite(value):
            return ["float", value.hex()]
        if kind in (list, tuple):
            return [kind.__name__, [encode(item, depth + 1) for item in value]]
        if kind is dict and all(type(k) is str for k in value):
            return ["dict", [[key, encode(item, depth + 1)] for key, item in value.items()]]
        raise ValueError("guarded writes require JSON-native arguments")
    data = json.dumps([encode(args), encode(kwargs)], allow_nan=False,
                      separators=(",", ":")).encode()
    if len(data) > limit:
        raise ValueError("guarded argument comparison exceeds capture bound")
    # The fingerprint is private in-memory state, never exported.
    return hashlib.sha256(data).hexdigest()


@dataclass(frozen=True)
class RetryCheck:
    path: str
    expected: Any
    baseline: Any
    current: Any
    comparison: str
    matches: bool


@dataclass(frozen=True)
class RetryReview:
    """Evidence-backed eligibility, not a guarantee of provider safety."""

    operation_id: str
    attempt: int
    preceding_write_step_id: str
    baseline_observation_id: str
    current_observation_id: str
    verdict: str
    reason: str
    checks: tuple[RetryCheck, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "operationId": self.operation_id, "attempt": self.attempt,
            "precedingWriteStepId": self.preceding_write_step_id,
            "baselineObservationId": self.baseline_observation_id,
            "currentObservationId": self.current_observation_id,
            "verdict": self.verdict, "reason": self.reason,
            "basis": "application_configured_conditions",
            "checks": [
                {"path": c.path, "expected": c.expected,
                 "baseline": c.baseline, "current": c.current,
                 "comparison": c.comparison, "matches": c.matches}
                for c in self.checks
            ],
        }


@dataclass(frozen=True)
class RetryPolicy:
    """Trusted application configuration for one logical operation.

    read_state is an authorized zero-argument read-only callable.
    approve receives an immutable RetryReview and must return exactly True to
    authorize that attempt. The host owns approver identity/authentication.
    Conditions are explicit provider-specific scalar values, never inferred.
    """

    read_state: Callable[..., Any]
    approve: Callable[[RetryReview], Any]
    source_kind: str
    locator: str
    required_state: tuple[tuple[str, Any], ...]
    max_state_age_s: float = 5.0

    def __post_init__(self):
        if not callable(self.read_state) or not callable(self.approve):
            raise ValueError("read_state and approve must be callable")
        if self.source_kind not in {"api", "database"}:
            raise ValueError("retry policy needs an API or database source")
        if not isinstance(self.locator, str) or not self.locator.strip() or len(self.locator) > 1024:
            raise ValueError("invalid retry policy locator")
        if type(self.max_state_age_s) not in (int, float) or not math.isfinite(self.max_state_age_s) or not 0 < self.max_state_age_s <= 300:
            raise ValueError("max_state_age_s must be in (0, 300]")
        if not isinstance(self.required_state, (tuple, list)) or not 1 <= len(self.required_state) <= 20:
            raise ValueError("provide 1 to 20 required scalar conditions")
        fields = []
        for condition in self.required_state:
            if not isinstance(condition, (tuple, list)) or len(condition) != 2:
                raise ValueError("each condition is a (path, expected value) pair")
            path, expected = condition
            if (not isinstance(path, str) or len(path) > 256 or not _PATH.fullmatch(path)
                    or any(k in {"__proto__", "prototype", "constructor"} for k in path.split("."))
                    or not _scalar(expected) or isinstance(expected, str) and len(expected) > 256):
                raise ValueError("invalid retry policy condition")
            fields.append((path, expected))
        if len({path for path, _ in fields}) != len(fields):
            raise ValueError("duplicate retry policy paths")
        object.__setattr__(self, "required_state", tuple(fields))


class RetryBlocked(RuntimeError):
    """The guarded write was not invoked. This does not prove provider failure."""

    def __init__(self, reason: str, *, review: RetryReview | None = None):
        super().__init__(reason)
        self.review = review


class _RetryGuard:
    def __init__(self, policy: RetryPolicy):
        self.policy = policy
        self.busy = False
        self.baseline_id = None
        self.function = None
        self.signature = None
        self.last_attempt = 0
        self.hold_write = None
        self.hold_decision = None
        self.gate_step = None

    def _record(self, op, output, status):
        step = op.run._begin_step("retry_gate:" + op.name, "validation", operation=op)
        op.run._end_step(step, status=status, output=output)
        op.last_step_id = step["id"]
        if "output" not in step:
            raise RetryBlocked("retry audit could not be recorded")
        return step["id"]

    def _block(self, op, reason, *, review=None, review_id=None, error_type=None):
        data = {"verdict": "hold", "reason": reason, "writeInvoked": False,
                "precedingWriteStepId": op.last_write_step_id}
        if review_id is not None:
            data["reviewStepId"] = review_id
        if self.hold_decision is not None:
            data["holdDecisionStepId"] = self.hold_decision
        if review is not None:
            data["review"] = review.to_dict()
        if error_type is not None:
            data["errorType"] = error_type
        self._record(op, data, "skipped")
        raise RetryBlocked(reason, review=review)

    def enter(self, op):
        with op.run._lock:
            if self.busy:
                self._block(op, "another guarded call is in progress")
            self.busy = True

    def leave(self, op):
        with op.run._lock:
            self.busy = False

    def _value(self, op, observation_id):
        with op.run._lock:
            return next(o["value"] for o in op.run._observations if o["id"] == observation_id)

    def _review(self, op, current_id, attempt):
        baseline = self._value(op, self.baseline_id)
        current = self._value(op, current_id)
        checks = []
        unknown = False
        for path, expected in self.policy.required_state:
            before, after = _field(baseline, path), _field(current, path)
            missing = before is _UNKNOWN or after is _UNKNOWN
            unknown |= missing
            checks.append(RetryCheck(path, expected,
                None if before is _UNKNOWN else before,
                None if after is _UNKNOWN else after,
                "unknown" if missing else "unchanged" if _same(before, after) else "changed",
                not missing and _same(after, expected)))
        if unknown:
            verdict, reason = "unknown", "required evidence is missing, redacted or non-scalar"
        elif not all(c.matches for c in checks):
            verdict, reason = "hold", "external state does not satisfy the configured retry conditions"
        else:
            verdict, reason = "eligible_for_approval", "configured conditions match; provider safety is not guaranteed"
        return RetryReview(op.operation_id, attempt, op.last_write_step_id, self.baseline_id,
                           current_id, verdict, reason, tuple(checks))

    def _plan(self, op, function, args, kwargs, attempt):
        # A single plan drives both sync and async execution; yielded actions
        # are executed only by the trusted policy callbacks.
        self.gate_step = None
        if op.run.ended_at is not None:
            self._block(op, "guarded run has ended")
        if type(attempt) is not int or attempt != self.last_attempt + 1:
            self._block(op, "guarded attempts must be sequential; attempt labels cannot bypass the gate")
        try:
            signature = _signature(args, kwargs, op.run.max_value_bytes)
        except (ValueError, TypeError, OverflowError, RecursionError):
            self._block(op, "guarded write arguments cannot be compared")
        if self.last_attempt == 0:
            if op.last_write_step_id is not None:
                self._block(op, "untracked prior write")
            started = time.monotonic()
            baseline_id = yield ("read", "baseline")
            if time.monotonic() - started > self.policy.max_state_age_s:
                self._block(op, "baseline read exceeded freshness bound")
            if any(_field(self._value(op, baseline_id), path) is _UNKNOWN
                   for path, _ in self.policy.required_state):
                self._block(op, "baseline lacks required evidence")
            if signature != _signature(args, kwargs, op.run.max_value_bytes):
                self._block(op, "write arguments changed during baseline read")
            self.baseline_id, self.function, self.signature = baseline_id, function, signature
            self.last_attempt = attempt
            return
        prior = op.last_write_step_id
        if prior is None or self.baseline_id is None:
            self._block(op, "missing preceding write or baseline")
        if self.hold_write == prior:
            self._block(op, "recorded hold or escalation forbids retry")
        if function is not self.function or signature != self.signature:
            self._block(op, "retry differs from the original callable or arguments")
        started = time.monotonic()
        current_id = yield ("read", "before_retry")
        review = self._review(op, current_id, attempt)
        review_id = self._record(op, {"review": review.to_dict()}, "success")
        if review.verdict != "eligible_for_approval":
            self._block(op, review.reason, review=review, review_id=review_id)
        if time.monotonic() - started > self.policy.max_state_age_s:
            self._block(op, "pre-approval read exceeded freshness bound", review=review, review_id=review_id)
        approved = yield ("approve", review)
        if approved is not True:
            self._block(op, "application approval denied or absent", review=review, review_id=review_id)
        # Approval may take time. Re-read and compare the actual checked
        # fields after approval, not just a cached approval or old snapshot.
        started = time.monotonic()
        latest_id = yield ("read", "before_retry")
        latest = self._review(op, latest_id, attempt)
        if (latest.verdict != "eligible_for_approval" or latest.checks != review.checks
                or any(not _same(a.current, b.current) for a, b in zip(latest.checks, review.checks))
                or prior != op.last_write_step_id or self.hold_write == prior
                or op.run.ended_at is not None or signature != _signature(args, kwargs, op.run.max_value_bytes)
                or time.monotonic() - started > self.policy.max_state_age_s):
            self._block(op, "state, hold, write identity or freshness changed after approval",
                        review=latest, review_id=review_id)
        self.gate_step = self._record(op, {
            "verdict": "approved_under_policy", "reason": "application returned explicit approval; fresh conditions still match",
            "reviewStepId": review_id, "review": latest.to_dict(),
            "applicationApproval": True, "providerSafetyGuaranteed": False,
        }, "success")
        if time.monotonic() - started > self.policy.max_state_age_s:
            self.gate_step = None
            self._block(op, "approval audit exceeded freshness bound", review=latest, review_id=review_id)
        self.last_attempt = attempt

    def before(self, op, function, args, kwargs, attempt):
        plan = self._plan(op, function, args, kwargs, attempt)
        result = None
        try:
            while True:
                action, value = plan.send(result)
                try:
                    if action == "read":
                        result = op.capture_retry_state(self.policy.read_state, phase=value,
                            source_kind=self.policy.source_kind, locator=self.policy.locator)
                    else:
                        result = self.policy.approve(value)
                        if inspect.isawaitable(result):
                            if inspect.iscoroutine(result):
                                result.close()
                            raise TypeError("async approval requires acall")
                except Exception as exc:
                    self._block(op, "trusted read or approval callback failed",
                                review=value if action == "approve" else None,
                                error_type=type(exc).__name__)
        except StopIteration:
            return
        except RetryBlocked:
            raise
        except Exception as exc:
            self._block(op, "retry gate could not establish authorization", error_type=type(exc).__name__)
        finally:
            plan.close()

    async def abefore(self, op, function, args, kwargs, attempt):
        plan = self._plan(op, function, args, kwargs, attempt)
        result = None
        try:
            while True:
                action, value = plan.send(result)
                try:
                    if action == "read":
                        async def read():
                            response = self.policy.read_state()
                            return await response if inspect.isawaitable(response) else response
                        result = await op.acapture_retry_state(read, phase=value,
                            source_kind=self.policy.source_kind, locator=self.policy.locator)
                    else:
                        result = self.policy.approve(value)
                        if inspect.isawaitable(result):
                            result = await result
                except Exception as exc:
                    self._block(op, "trusted read or approval callback failed",
                                review=value if action == "approve" else None,
                                error_type=type(exc).__name__)
        except StopIteration:
            return
        except RetryBlocked:
            raise
        except Exception as exc:
            self._block(op, "retry gate could not establish authorization", error_type=type(exc).__name__)
        finally:
            plan.close()

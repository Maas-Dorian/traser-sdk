# Traser Python SDK v0.2.0 (alpha)

An explicit, local-first Python recorder for **actual** agent/tool execution evidence. It records tool boundaries and retry identity; developers can attach external observations and postcondition requirements. It exports the canonical Traser `AgentRun` v0.1 and a separate MCP 0.3-compatible request. The separate TypeScript engine performs investigations. This package never asserts root cause or independently authenticates external state. Developers may opt into their own authorized API/database read callbacks through the new verification helpers; there is no SDK-managed network client, background polling or cloud dependency.

**Status:** Alpha. This README describes the v0.2.0 source; check [PyPI](https://pypi.org/project/traser-sdk/) for published versions. Verification, retry evidence and polling helpers are experimental. The Python SDK is **Apache-2.0 licensed**; see [LICENSE](LICENSE) and [NOTICE](NOTICE). This repository contains only the Python SDK; the separate Traser analysis engine and npm MCP package are not relicensed.



## Experimental durable reconciliation (unreleased development)

`OperationLedger` is a read-only reconciliation helper for an existing application.
Register an intent **before** the application's independently authorized write;
record the submission response (if available). After a timeout or restart,
query authoritative provider state using a stable, provider-correlated identity.
No payment, signing, approval or automatic retry functionality is supplied.

```python
from traser_sdk import OperationLedger, ReconciliationPolicy

ledger = OperationLedger("operations.sqlite")
policy = ReconciliationPolicy(
    source="mock/wallet", status_path="status",
    status_map=(("settled", "confirmed"), ("pending", "pending")),
    expected_fields=(("operation_id", "pay-42"), ("amount_minor", 2500)),
)
ledger.register("pay-42", intent={"amount_minor": 2500}, policy=policy)
# Optional: ledger.record_authorization("pay-42", reference="approval-42", outcome="approved")
# Existing authorized application submission happens outside the ledger.
# A timeout may be recorded with ledger.record_submission("pay-42", outcome="timeout").
def read_provider(operation_id):
    # Synthetic read. Real adapter must return actual correlated provider evidence.
    return {"operation_id": "pay-42", "amount_minor": 2500, "status": "settled"}
for operation_id in ledger.due():
    report = ledger.reconcile(operation_id, read_provider)
    print(report["status"], report["events"])
```

Use the same database after a restart. A scheduler you own calls `due()` and
`reconcile()`; the SDK starts no background jobs. Each read has a bounded
attempt count, deadline, interval and recoverable lease. The ledger persists
intent, optional application-reported authorization references, submission reports, read attempts and observed evidence. Concurrent
claims are serialized; late results from an expired/replaced lease are not
accepted as confirmation. Terminal observations reflect configured provider
semantics at the observation time, not guaranteed irreversible settlement.
An unknown/mismatched identity, unknown status, timeout or unavailable source
cannot establish confirmation. No outcome authorizes resubmission.

**Pilot scope:** SQLite on one trusted host; use a private directory and protect
the database and backups. Intent objects and policy paths with recognized secret keys are rejected. Common secret-key fields in observations are redacted, but metadata,
free text and provider evidence may still contain sensitive data. Do not supply
secrets or raw wallet credentials. The application controls authorization,
provider identity correlation (including amount, asset, recipient and network
where relevant), provider-specific finality and read client timeouts. An absent
record is not proof that a payment failed. The host must schedule checks and
choose an authoritative adapter; no wallet provider adapter is bundled. No
automatic webhook listener, transaction custody, distributed execution, team
approval UI, or MCP interpretation is included. For reorg-sensitive payments,
choose confirmation criteria appropriate to the provider; terminal records are
not automatically rechecked. SQLite is not an immutable compliance audit log.

Run [the synthetic restart example](examples/reconcile_payment.py) locally.
The published v0.2.0 package does not include this or the development retry gate.

## Experimental enforced retry gate (unreleased development)

Payment workflows expose a distinction between recording a hold and
enforcing one. A trusted application can now opt into a local retry gate:

```python
from traser_sdk import Traser, RetryPolicy, RetryBlocked

state = {"refund_count": 0, "status": "not_started"}

def read_state():
    return dict(state)  # Replace with an authorized, authoritative provider read.

def issue_refund():
    state.update(refund_count=1, status="pending")
    return {"status": "accepted"}

def approve(review):
    print(review.to_dict())
    return False  # Synthetic denial; wire to your authenticated approval workflow.

policy = RetryPolicy(
    read_state=read_state, approve=approve,
    source_kind="api", locator="mock/refund/42",
    required_state=(("refund_count", 0), ("status", "failed_no_effect")),
)
with Traser().run("payment") as run:
    with run.operation("refund", operation_id="refund-42", retry_policy=policy) as op:
        op.call(issue_refund, attempt=1)
        try:
            op.call(issue_refund, attempt=2)
        except RetryBlocked as exc:
            print(str(exc))
            assert state["refund_count"] == 1
```

The first guarded call records a baseline. Every subsequent call must use the
next attempt number, the same callable and matching JSON-native arguments
(including types and order, within the capture bound).
The gate reads external state again and checks explicit scalar conditions
against captured evidence. Missing/redacted evidence is unknown; mismatching
conditions hold. Matching conditions mean **eligible for approval**, not
guaranteed safe. The immutable review contains field comparisons and links to
the previous write and both observations. The application approval callback
must return exactly True; after approval the gate re-reads and checks the same
fields and freshness before invoking the write. A recorded hold/escalation
cannot be overridden by a later caller-declared retry in that operation.
Blocked attempts record validation steps without invoking the write. An
approved write links to its gate decision. Async calls support async callbacks.

Use the same guarded operation for every attempted write and stable callable
and argument values. Define policy and approval outside agent-controlled code.
The application must authenticate the approver, choose provider-specific
conditions and ensure the reader is authoritative, correlated to the exact
operation and appropriately consistent. The SDK cannot establish those facts
or prove idempotency. The gate is not a sandbox, distributed lock, persistent
approval queue, exactly-once system or payment authorization system. It cannot
prevent writes outside the instrumented operation, across processes or runs,
or provider state changing between a read and write. Use provider idempotency
and transactional safeguards where appropriate. Bound callback timeouts in
the application. Concurrent guarded calls on the same operation are blocked;
serialize external operations and do not mutate call arguments during a call.
A hold requires separate application reconciliation; no automatic override is
provided. Neither the SDK nor the gate automatically executes retries.

This is opt-in and does not change recording-only operations. The gate
evidence uses existing step fields; no MCP engine interpretation is claimed.
This feature is development source, not part of published v0.2.0. See
`examples/guarded_refund.py` for a synthetic protected payment path.

## Experimental retry decision evidence (development)

Capture an application-owned external read before the first write, then read the
same source again before deciding what to do after an ambiguous result:

```python
with Traser().run("refund") as run:
    with run.operation("refund", operation_id="refund-42") as op:
        before = op.capture_retry_state(read_state, phase="baseline",
            source_kind="api", locator="payments/42")
        op.call(issue_refund, attempt=1)
        current = op.capture_retry_state(read_state, phase="before_retry",
            source_kind="api", locator="payments/42")
        op.record_retry_decision(baseline_id=before, current_id=current,
            paths=["refund_count", "status"], decision="hold",
            reason="Outcome uncertain; review before retrying")
```

The caller supplies authorized, read-only callbacks and serializes reads and
writes. Use `await op.acapture_retry_state(...)` for async readers. The
comparison is limited to explicitly selected scalar paths: changed, unchanged,
or unknown (missing, redacted or non-scalar). An unchanged field does not prove
a retry is safe. A decision is caller-declared, not an SDK authorization or
automatic retry. In the optional development retry gate, a hold or escalation blocks subsequent guarded calls. If the caller subsequently executes another write in the
same operation, the step references the recorded decision, even if it was hold
or escalate. Use explicit attempt numbers. Do not put secrets in locators or
decision reasons.

`run.record_step(..., verification_step_id=op.last_step_id)` can link a later
action to a completed recorded verification check; after polling, use
`op.last_poll_step_id` to link to the aggregate result instead. This preserves
the action's own execution status separately from the verification comparison
or unconfirmed poll status. The links are exported in existing step attributes
and ordinary evidence/step fields; no MCP engine changes or new top-level
request schema fields are included. Engine interpretation is not implemented
or validated by this change. See `examples/refund.py` for both a deliberately
unsafe synthetic retry and a normal delayed-completion example.

## Local install and quickstart

```sh
python -m pip install -e .
python examples/refund.py
```

```python
from traser_sdk import Traser

traser = Traser()
with traser.run("customer-refund") as run:
    with run.operation("issue_refund", operation_id="refund-request-42") as op:
        response = op.call(lambda: {"refund_id": "r42", "status": "pending"}, attempt=1)
        op.observe(kind="write_receipt", source_kind="api", locator="refund-provider/r42",
                   value=response)
        op.require(kind="terminal_state", required_for="refund reaches completed state")
    run.record_step("Tell customer", kind="agent", status="success",
                    output={"message": "Your refund is complete"})
    run.context(expected_outcome="Refund completed", actual_outcome="Refund still pending")

run.export_run("refund-run.json")          # Canonical run for /investigate browser upload.
run.export_request("refund-request.json")  # Pass full object to MCP traser_investigate.
```

The SDK records **function returned** as step `success`, never **external operation completed**. A receipt or external read is evidence for an engineer to inspect, not authenticated proof the postcondition succeeded. Requirements are user-declared and MCP review keeps `postconditionVerified: false`.

## Verification integrity (new, opt-in)

A verification that reads back its own tool response is not an independent postcondition check. Explicitly annotate the actual verification step:

```python
with Traser().run("refund") as run:
    with run.operation("issue_refund") as op:
        receipt = op.call(lambda: {"refund_id": "r42", "status": "accepted"})
        claim = run.record_step("Verify refund", kind="evaluator", status="success",
                                input_value=receipt, output={"verified": True})
        op.mark_verification(claim, basis="tool_response")  # Not an external read!

        # This callback is supplied by YOUR application and must be read-only and authorized.
        def get_refund(refund_id):
            return {"status": "pending"}  # Synthetic API result for illustration.

        matches = op.verify_external(
            get_refund, "r42", source_kind="api", locator="provider/refunds/r42",
            expected_path="status", expected_value="completed")
        assert not matches
```

Use `await op.averify_external(async_reader, ...)` for async provider/database clients. The SDK calls the exact callback you supply once, records its response as a `post_write_state` observation, links it to the originating write step, and declares `evidence.verificationChecks`. It compares an explicit dot-separated JSON field against a scalar expected value. A `False` result means the supplied observation did not match or lacked the field; it does **not** establish permanent failure during an eventual-consistency window. It never retries, takes credentials, invents state, polls or executes a write by itself. Exceptions propagate and are recorded by **type only**.

The matching MCP investigation release will return `verificationReview` statuses, such as `self_report_only`, `external_state_mismatch` and `external_state_matches_expected_unverified`. An API/database source label is caller-supplied, not independently authenticated by Traser. The currently published MCP package `@maas-dorian/traser@0.3.1` does **not** accept these new `verificationChecks` fields; install a compatible MCP release before sending the new request format.

## Experimental bounded external-state polling (development code)

Inspired by engineering feedback about APIs returning HTTP 200 before the
external write is visible, the SDK now has an opt-in in-process polling helper.
It **repeats only the application's authorized read callback**, never the
write. Each check uses `verify_external()` internally, so each observed
state and verification basis is recorded in the exported MCP request.

```python
with Traser().run("update-customer") as run:
    with run.operation("update_address") as op:
        op.call(lambda: {"http_status": 200, "accepted": True})  # Synthetic write

        # Application-supplied, authorized, read-only callback.
        def read_customer():
            return {"status": "completed"}  # Replace with your real GET/query.

        result = op.poll_external(
            read_customer, source_kind="api", locator="customers/42",
            expected_path="status", expected_value="completed",
            timeout_s=30, interval_s=2, max_attempts=10)
        print(result.status, result.attempts, result.elapsed_ms)
```

Use `await op.apoll_external(async_reader, ...)` for asynchronous clients.
Run `python examples/external_polling.py` for a local, network-free example.

Possible statuses are `observed_match`, `unconfirmed_timeout`, and
`unconfirmed_attempt_limit`. `observed_match` means the caller-supplied read
reported the expected value; Traser does not independently authenticate
that source. **Unconfirmed does not mean the original write failed.** Read
exceptions are re-raised and recorded by exception type, with no fabricated
success claim. The SDK does not retry read errors in this first version.

This first version uses fixed intervals and a maximum of 50 attempts, bounded
by the SDK's existing per-run evidence limits. It does not include background
polling, persistent jobs, backoff/jitter, provider-specific retry logic,
rate-limit management, or automatic provider credentials. Slow or hung reads
must be bounded by the application's own client timeout; the wall-clock
polling deadline cannot interrupt an in-flight blocking read. Sensitive data
still requires deliberate minimization and redaction before export.

**Version note:** these helpers require the v0.2.0 source or corresponding package release. Use an editable checkout for evaluation if the version is not yet available on PyPI.

## Investigation workflow

- Browser: upload the `export_run()` canonical JSON to [Traser browser investigator](https://traser.dev/investigate).
- MCP: call `traser_investigate` with the JSON object from `export_request()`, including `execution`, `evidence`, and optional `context`, only with a server version that supports its evidence fields. The published `@maas-dorian/traser@0.3.1` does not accept `verificationChecks`; use local SDK exports for the new examples until a compatible engine is available. The file is an MCP **argument object**, not a complete browser trace; `tracePath` expects `export_run()` instead. The SDK does not call MCP on your behalf.
- No comparison run is required. A reference run can be supplied separately, but is not ground truth.

## API and guarantees

- `with Traser().run(name, run_id=...) as run:` captures a bounded in-memory run. Without an exception, run `status=success` means local control flow completed, **not** that the agent achieved the requested real-world result. Use `run.set_status(...)` to label partial/unknown states.
- `with run.operation(name, operation_id=..., idempotency_key=..., side_effect_target=...) as operation:` groups logical retries. If omitted, operation ID is SDK-generated and cannot prove cross-process identity.
- `operation.call(func, *args, attempt=1, **kwargs)` and `await operation.acall(async_func, ...)` record actual called inputs, observed return values, exception **type** (not message), start/end timestamps, stable logical operation ID and unique attempt ID. Exceptions are re-raised. Instrumentation is opt-in; it is not an automatic framework integration.
- `run.record_step(...)` records an explicitly supplied agent/LLM/other execution step; never invent recorded steps from source code.
- `operation.observe(kind=..., value=..., source_kind=..., locator=..., observed_at=...)` adds a separately attributed observation linked to the latest recorded step; `operation.require(kind=..., required_for=..., consistency_deadline=...)` declares a question or postcondition. Neither changes historical tool outputs. External reads cannot establish what the agent saw earlier.
- `operation.mark_verification(claim_step_id, basis=...)` labels a recorded check as `tool_response`, `agent_output`, `external_state` or `unknown`. `operation.verify_external(...)` / `await operation.averify_external(...)` invoke your authorized read callback, record its state and explicitly compare one scalar field; they are not general-purpose provider integrations.
- `run.export_run(path)` writes canonical run JSON; `run.export_request(path)` includes provenance and evidence as separate fields. Exports write **only when called** and will not overwrite a file without `overwrite=True`. On POSIX, new exports use mode 0600.

## Boundaries, privacy, and limitations

- No global instrumentation, analytics, background threads, cloud uploads, database dependencies, SDK-managed API credentials, automatic state reads or recovery actions. The optional external verification callback can make a real network request *only when your code explicitly calls it*.
- Capture is opt-in and **may record private data**. Common secret-looking object keys (e.g. `authorization`, `password`, `api_key`, `access_token`, `cookie`) are replaced with `[REDACTED]`; this is not a comprehensive PII/secret scrubber. Do not record credentials or customer data without explicit authorization. Audit the export **before** sharing it with a coding agent or third-party model provider. Avoid credentials in `locator`, `idempotency_key`, `side_effect_target`, context text and free-form strings; the SDK does not sanitize those.
- Only JSON-native values (and tuples represented as arrays) can be captured. Unsupported/oversize tool values are **omitted and marked with capture warnings**, never converted into guessed `repr()` strings. `Traser(max_value_bytes=...)` defaults to 128 KiB per value. Oversize or unsupported *observations* raise, since silently discarding explicit evidence would be misleading.
- Evidence `coverage=partial` by default because opt-in recording cannot establish full trace coverage. `origin=recorded` is a **caller assertion**, not source authentication. Source locators link relevant recorded steps but are not independently verified. No observation changes candidate ranking in the current MCP release.
- Maximum 5,000 steps/run, 100 sources, 100 observations, 50 requirements and 10 MiB/run export. The outer MCP request has its own combined request limit; keep captures small and scoped.
- No automatic thread/async context propagation. Concurrent steps are ordered by **call entry**, which is not necessarily causal order. Custom integration and full async framework coverage need separate validation.

## Developer tests

From a local checkout, run the following after installing the SDK with `python -m pip install -e .`:


```sh
python -m unittest discover -s tests -v
python -m pip wheel . --no-deps -w /tmp/traser-wheels
```

Before publishing v0.2.0, run the cross-repository MCP integration test with the matching MCP release, validate real authorized read-only integrations, check package metadata and approve the release. The npm MCP package is separate and not covered by the SDK license.

## Open-source license and contributions

All code, tests, examples and documentation in this repository are licensed under Apache-2.0, with the license and attribution included in published archives. You may use, modify, and redistribute this SDK under those terms. The Traser analysis engine, website, and npm MCP package are separate projects and are not included here.

Please use synthetic reproductions for issues and pull requests. Never submit credentials, customer traces, or sensitive production logs.

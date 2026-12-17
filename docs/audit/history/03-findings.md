# Findings

Audit date: **2026-12-15**
Baseline: `01-environment-and-baseline.md`
Inventory: `02-repository-inventory.md`
Verification: `04-verification.md`

## 0. Method and severity rubric

The audit read every tracked file (44 files / 6,369 lines pre-patch), executed
the schema smoke test, the five invariants, the full pytest suite, targeted SQL
probes, an idempotency race, a DLQ end-to-end probe and a reaper SQL probe.
Findings below are only raised when there is either a failing execution, a
direct contradiction between code and `docs/DESIGN.md`, or a concrete failure
scenario with a violated invariant. Static observations without a reproducible
failure are labelled **Potential risk** or **Design limitation**, not defects.

| Severity | Meaning |
| --- | --- |
| **Critical** | Confirmed loss of funds, double spend, or unrecoverable corruption; none found |
| **High** | Confirmed invariant violation or production-blocking security/availability issue |
| **Medium** | Confirmed defect with bounded impact, or a realistic liveness/consistency hazard |
| **Low** | Data-quality, operability, or coverage gap with a workaround |

Classification: **Confirmed defect** (executed failure), **Potential risk**
(concrete scenario, not reproduced end-to-end), **Design limitation**
(documented/architectural trade-off), **Missing coverage** (no test/check),
**Accepted risk** (decision recorded, not changed in Phase 1).

## 1. Summary

| ID | Severity | Class | Status | Title |
| --- | --- | --- | --- | --- |
| F-01 | **High** | Confirmed defect | **Patched + tested** | DLQ links dead letters to the outbox id, never parks the transaction |
| F-02 | Medium | Confirmed defect | **Patched + tested** | "Structured" logs are plain text; no correlation/trace context |
| F-03 | Medium | Confirmed defect | **Patched** | CI lint gate is red (6 × I001) |
| F-04 | Medium | Potential risk | **Patched + tested** | Sweeper can block forever on a publish while holding outbox locks |
| F-05 | Medium | Potential risk | **Patched + tested** | Unbounded DB lock waits can stop heartbeats and wedge a lease |
| F-06 | Low | Potential risk | **Patched + tested** | `HEARTBEAT_SECONDS >= LEASE_SECONDS` is accepted |
| F-07 | **High** (production) | Design limitation | **Open — not patched** | No authentication/tenant isolation; internal fields exposed |
| F-08 | Medium | Design limitation | **Open — not patched** | `payment.events` has no consumer and grows without bound |
| F-09 | Medium | Design limitation | **Open — not patched** | Provider is called before any funds check/reservation |
| F-10 | Medium | Potential risk | **Open — not patched** | DLQ handler can requeue forever (no delivery limit on `payment.dlq`) |
| F-11 | Low | Potential risk | **Patched + tested (Phase 2)** | Duplicate `dead_letter_messages` rows on crash between commit and ACK |
| F-12 | Low | Confirmed defect | **Open — not patched** | `source_queue` is hardcoded to `payment.process` |
| F-13 | Medium | Missing coverage | **Partially patched** | 41 tests now cover reconciler/metrics; no reaper test and CI never exercises real RabbitMQ |
| F-14 | Medium | Potential risk | **Open — not patched** | `make test` runs against the live `payment` DB and truncates it |
| F-15 | **High** | Confirmed defect | **Patched + tested** | Deeply nested JSON raises `RecursionError` and escapes the permanent-error gate (poison message never rejected) |
| F-16 | **High** | Confirmed defect | **Patched + tested** | Reconciler marks a provider-confirmed charge `FAILED` when the wallet is short, hiding a real liability |
| F-17 | Medium | Confirmed defect | **Patched + tested** | `mandatory=True` publishes are accepted when unroutable; the sweeper marks dropped events `published_at` |
| F-18 | Low | Potential risk | **Partially patched** | DLQ de-duplication is atomic only for a single consumer (residual race at >1 replica) |
| F-19 | Medium | Design limitation | **Open — bounded** | Sweeper holds `FOR UPDATE` outbox locks across broker I/O (up to 100 × publish timeout) |
| F-20 | Medium | Potential risk | **Open — documented** | `DB_POOL_MAX_SIZE=5` is below the consumer prefetch of 10; heartbeats can queue behind handlers |
| F-21 | Low | Missing coverage | **Open — not patched** | worker/sweeper/reaper/reconciler/dlq-handler have no container healthchecks |

**No Critical finding was confirmed.** The most serious *confirmed* defect is
F-01 (High); the most serious *production* risk is F-07 (High, design-level).
Phase 2 adds F-15 and F-16 as **High, confirmed and patched**: a permanent poison
message and a reconciler path that could hide a provider-charged/ledger-missing
payment.

---

## F-01 — DLQ handler resolves the outbox id as the transaction id

- **Severity:** High
- **Classification:** Confirmed defect
- **Status:** Patched, regression-tested
- **Location (pre-patch):** `services/payment-core/app/dlq_handler.py:85-109`
  (`_extract_transaction_id`), `:149` (`stored_tx_id`), `:166-178` (status update)
- **Also affected:** every rejection path that routes to `payment.dlq`:
  `worker.py:384-395` (oversized/schema-invalid), `:413-416` (missing
  transaction), `:185-189` (retry budget exhausted), and broker
  `x-delivery-limit=3` dead-lettering.

### Root cause

`_extract_transaction_id` built its candidate list in this order:

1. headers (`transaction_id`, `transaction-id`, `x-transaction-id`),
2. `message.message_id`,
3. **then** the JSON body.

The sweeper publishes with `message_id = str(outbox_events.id)`
(`sweeper.py:71`), not `transactions.id`. For a real worker-rejected message
there is no transaction header, so candidate 2 (the outbox UUID) wins before
the body is ever parsed. The handler then runs:

```sql
SELECT ... FROM transactions WHERE id = <outbox_uuid>   -- no row
```

`tx_row` is `None`, so `stored_tx_id = None`; the `dead_letter_messages` row is
written with `transaction_id = NULL` and the `UPDATE transactions ... SET
status = 'DEAD_LETTERED'` is skipped entirely. The message is still ACKed.

### Reproduction (executed)

Direct helper probe (exact sweeper shape):

```
body transaction_id : e1bddd95-d7b4-4856-831a-d913ec6311ef
outbox message_id   : 412a6af8-12ff-427e-8188-d38a43937efc
resolved to         : 412a6af8-12ff-427e-8188-d38a43937efc
VERDICT: BUG: resolved to outbox id, not transaction id
```

Real handler probe (isolated `payment_audit` DB, temporary transaction
`9db92dee-...`, `message_id` set to a fresh outbox UUID):

```
acked: True
transaction status after DLQ: PENDING None
dead_letter_messages.transaction_id: None
VERDICT: BUG: transaction not parked / not linked
```

Chaos scenario 04 did **not** catch this: it injects poison messages with
random/non-transaction ids and only asserts that two `OPEN` rows exist. It
never creates a real transaction that should become `DEAD_LETTERED`.

### Violated invariant

- DESIGN.md §4.4: the DLQ handler must persist evidence **and** move the
  transaction to `DEAD_LETTERED` (bumping the fencing token) once no worker
  holds a live lease.
- DESIGN.md §8 invariant #4: no transaction may remain stuck (`PENDING`) past
  the threshold. The transaction remains `PENDING`; the reaper re-emits it
  forever, while the dead letter cannot be redriven to it.

### Impact

- The DLQ is silently lossy from an operational perspective: evidence exists,
  but it is detached from the payment it belongs to.
- The transaction never terminates; the reaper keeps producing
  `payment.requested` events (bounded by its 5-minute `NOT EXISTS` window), so
  load and alert noise continue indefinitely.
- Redrive procedures cannot find the transaction from the dead letter; SRE must
  manually parse raw payloads.
- The message is ACKed, so RabbitMQ cannot retry the linking step.

### Fix (applied)

- Parse the **body first**, then headers, then `message_id` as a last resort
  (`_transaction_id_candidates`).
- Try every candidate against `transactions` and use the first one that exists,
  so a stale/nonexistent body id cannot hide a valid header id.
- If no candidate resolves but `message_id` is a UUID, look it up in
  `outbox_events` and use `aggregate_id` (this also links poison messages whose
  body is unparseable).
- Only then apply the live-lease check and the atomic
  `dead_letter_messages` + `DEAD_LETTERED` transaction.
- Log `transaction_id` explicitly for the structured logger.

### Regression tests

`services/payment-core/tests/test_dlq_handler.py`:

| Test | What it proves |
| --- | --- |
| `test_dlq_parks_transaction_using_body_not_outbox_message_id` | Exact sweeper shape (`message_id` = outbox UUID); ACK, `DEAD_LETTERED`, DLM linked |
| `test_extract_transaction_id_prefers_body_over_message_id` | Unit guard on candidate order |
| `test_dlq_resolves_outbox_message_id_for_unparseable_body` | Poison body + outbox PK still links to the transaction |
| `test_dlq_never_parks_a_live_lease` | NACK/requeue, no DLM row while a live lease exists |

### Verification

| Phase | Result |
| --- | --- |
| Baseline | **FAIL** (reproduced twice, helper + real handler) |
| Post-patch pytest | **PASS** (4/4 tests; see `04-verification.md`) |
| Chaos 04 | **BLOCKED** (destructive; not run) |

---

## F-02 — Logs are not structured and carry no request/trace identity

- **Severity:** Medium
- **Classification:** Confirmed defect (implementation contradicts its own contract and the audit requirement)
- **Status:** Patched, regression-tested
- **Location (pre-patch):**
  `services/payment-core/app/common/log_setup.py:1-14` (docstring claims a
  stable structured shape), `:31-34` (space-separated text formatter),
  `:66-78` (`logging.Formatter`, no JSON);
  `api.py:148-219` (no request identity captured);
  `sweeper.py:67-73` (only `event_type` header);
  `worker.py:377-476` (never reads a correlation header);
  `mq.py:163-195` (no context headers).

### Root cause

The formatter is a plain `logging.Formatter` writing
`<time> <level> <service> <instance> <tx|-> <logger> <message>`. There is no
`correlation_id`, `trace_id`, `span_id`, `environment`, `event` or `error_code`
field, and no ContextVar/API/AMQP propagation. A log line from the worker
cannot be joined to the API request that created the payment, nor to the
outbox row or the sweep that published it. The module docstring's
"structured" claim is therefore false in practice.

### Reproduction

- `docker logs` (or the logging unit probe) shows only the text line.
- The outbox payload is `{"transaction_id": ..., "v": 1}`; no request id.
- AMQP headers are `{"event_type": ...}` only.
- A grep for `correlation`, `traceparent`, `trace_id`, `span_id` in the
  pre-patch app returns no matches.

### Violated invariant

Operational observability contract: one request must be traceable across the
asynchronous pipeline (API → outbox → AMQP → worker → completed event), and
log aggregation must be able to filter on stable fields. This is also required
by the audit's observability dimension.

### Impact

- Incident diagnosis requires manual timestamp/transaction-id correlation.
- Cannot measure end-to-end latency per request or join worker retries to the
  originating client request.
- No W3C trace continuity even if an upstream gateway/OpenTelemetry collector
  is added later.
- Log ingestion/parsing is fragile (space-separated message text is not a
  schema).

### Fix (applied)

- New `app/common/context.py`: `correlation_id` + W3C `traceparent` /
  `tracestate` in `contextvars`, with strict sanitisation (prevents log/header
  injection), generated fallback id, and automatic reset.
- `log_setup.py` rewritten: one JSON object per line, stable allow-listed
  fields (`timestamp`, `level`, `service`, `environment`, `event`,
  `correlation_id`, `trace_id`, `span_id`, `transaction_id`, `worker_id`,
  `error_code`, `logger`, `instance_id`, optional `exception`). No arbitrary
  `extra` values are copied; known-sensitive keys are redacted defensively.
- API middleware accepts `X-Correlation-ID` / `X-Request-ID` (validated) plus
  `traceparent` / `tracestate`, binds them for the request, echoes
  `X-Correlation-ID`, and stores the values in
  `outbox_events.payload.metadata` (contract unchanged; metadata already allows
  extra string properties).
- Sweeper copies the stored context into AMQP headers
  (`x-correlation-id`, `traceparent`, `tracestate`) and validates it before
  publishing. Legacy rows without metadata fall back to the transaction id.
- Worker/DLQ handler bind the incoming AMQP context; the worker's
  `payment.completed` outbox payload carries the same context; retry messages
  preserve/add the header.
- Reaper/reconciler add `correlation_id = transaction_id` as a continuity
  fallback.

### Regression tests

`tests/test_observability.py` (5 tests) and `tests/test_sweeper.py` (3 tests):

- JSON line schema and every required field (including trace/span parsing).
- Invalid correlation id is replaced; context is restored afterwards.
- API echoes the id and stores it in the outbox payload.
- Unsafe header is replaced, not trusted.
- Worker completed event carries the incoming correlation/trace.
- Sweeper copies headers; legacy rows fall back to the transaction id;
  publish timeout is recorded.

### Verification

| Phase | Result |
| --- | --- |
| Baseline | **FAIL** (text logs, no context) |
| Post-patch pytest | **PASS** (8/8 relevant tests) |
| Runtime log sample | **PASS** (JSON object per line after container rebuild) |

---

## F-03 — CI lint gate is red

- **Severity:** Medium (blocks the required CI job before tests run)
- **Classification:** Confirmed defect
- **Status:** Patched
- **Location (pre-patch):** `.github/workflows/ci.yml:146`
  (`ruff check services/payment-core`); `tests/conftest.py:18-20` and
  `:140-141`; the same unsorted `app`/`conftest` grouping in
  `test_db_guards.py`, `test_idempotency.py`, `test_insufficient_funds.py`,
  `test_worker_fencing.py`.

### Root cause

`ruff` (with the installed version's default rule set) classifies `app` as
first-party and `conftest` as a separate import group; the tests interleaved
them without the required blank line, and `conftest.py` put `app` imports
directly after `pytest`. Baseline output: **6 × I001**, exit non-zero, so CI
Step 2 stops before pytest.

### Reproduction

```bash
docker run --rm -v "$PWD/services/payment-core:/source" -w /source \
  python:3.12-slim sh -c "pip install -q ruff && ruff check ."
# Found 6 errors (all I001), exit 1
```

### Violated invariant

CI must be green on the audited revision; a red lint gate means the documented
test/scan pipeline never runs.

### Impact

Every push/PR fails at Step 2; the image scan and pytest results are never
reached. Developers are incentivised to bypass the gate.

### Fix (applied)

Reordered imports in all affected test modules (and kept the new modules
consistent). Also fixed the two pyupgrade findings introduced by the new code
(`UP031` percent-format in `context.py`, `UP017` `datetime.UTC` in
`log_setup.py`) so the latest ruff is clean.

### Regression test / verification

`ruff check .` in `services/payment-core` → **PASS (0 findings)** post-patch.
CI remains the authoritative gate; see `04-verification.md` for the exact
command and output.

---

## F-04 — Sweeper publish can block forever while holding outbox row locks

- **Severity:** Medium
- **Classification:** Potential risk (concrete liveness hazard)
- **Status:** Patched, regression-tested
- **Location (pre-patch):** `services/payment-core/app/sweeper.py:61-98`
  (`FOR UPDATE SKIP LOCKED` rows selected inside one transaction, then
  `await publish_message(...)` with no timeout); `config.py:47-57` had no
  publish timeout.

### Root cause

The sweeper holds a PostgreSQL transaction (and `FOR UPDATE` locks on up to
100 outbox rows) while awaiting the RabbitMQ publisher confirm. aio-pika's
robust connection can detect a dead TCP connection eventually, but a half-open
connection / unresponsive broker can leave the await pending indefinitely. No
`asyncio.wait_for` or socket timeout bounds it, so:
`outbox_events` rows stay locked, other sweepers skip them (`SKIP LOCKED`), and
invariant #5 (no unpublished outbox older than 5 minutes) eventually fires for
the whole batch.

### Scenario

1. Broker TCP path blackholes (no RST) while the sweeper is publishing.
2. `exchange.publish` awaits the confirm forever.
3. The DB transaction holds row locks; the batch is never marked published or
   failed.
4. Every other sweeper skips those rows; the outbox stops draining.

### Violated invariant

DESIGN.md §8 #5 (no outbox row unpublished for >5 minutes) and the liveness
property that a single broker stall must not wedge the outbox.

### Impact

Outbox backlog, delayed payments, held row locks, alert storms; recovery
requires restarting the sweeper.

### Fix (applied)

- New `RABBITMQ_PUBLISH_TIMEOUT_SECONDS` (default 10 s).
- `publish_message(..., timeout=...)` wraps the confirm in
  `asyncio.wait_for`.
- On timeout the row is treated as a normal publish failure: attempts
  increment, `last_error` records `TimeoutError`, exponential backoff applies,
  and the transaction commits. The same `message_id` makes a later retry safe.
- Empty exception strings are replaced by the class name so `last_error` is
  actionable.

### Regression test

`tests/test_sweeper.py::test_publish_timeout_fails_the_row_instead_of_wedging`
uses a fake exchange that sleeps 1 s with a 50 ms timeout; asserts
`published_at IS NULL`, `publish_attempts = 1`, and `last_error` contains
`TimeoutError`.

### Verification

Baseline: hazard present by inspection (no timeout). Post-patch: **PASS**.

---

## F-05 — Unbounded DB lock wait can stop the heartbeat and wedge a lease

- **Severity:** Medium
- **Classification:** Potential risk (liveness/consistency hazard)
- **Status:** Patched, regression-tested
- **Location (pre-patch):** `services/payment-core/app/common/db.py:83-95`
  (no `lock_timeout`); `worker.py:244-305` (locks the transaction row, then both
  accounts); `worker.py:126-136` (heartbeat updates the same transaction row).

### Root cause

`_commit_ledger` runs `SELECT ... FOR UPDATE` on the transaction row and then
`SELECT ... FOR UPDATE` on both accounts. The heartbeat task runs in a separate
connection but updates the **same transaction row**. If another transaction
holds an account lock, the worker waits indefinitely; its heartbeat then waits
on the transaction row held by the worker itself. The lease cannot be extended,
but no other worker can claim it either (the claim `UPDATE` blocks on the same
row). The payment is stuck until the external blocker ends or the process is
killed.

### Scenario

1. A long-running transaction (manual SRE query, reconciliation, another
   payment) holds `accounts.id = X` `FOR UPDATE`.
2. Worker claims tx T and enters `_commit_ledger`; locks T, then blocks on X.
3. Heartbeat for T blocks on T's row lock.
4. Lease expires, but the reaper/another worker cannot claim T because the
   claim `UPDATE` also blocks on T.
5. The pipeline stalls for T and consumes a pool connection.

### Violated invariant

Lease liveness (heartbeat must be able to run while processing) and bounded
processing time; downstream, invariants #4/#5 can fire.

### Impact

One hot account can freeze multiple workers and connections; recovery needs
manual cancellation/restart. PostgreSQL's default `lock_timeout = 0` means
"wait forever".

### Fix (applied)

- New `DB_LOCK_TIMEOUT_MS` (default 10 s, 0 disables).
- `Database.transaction()` and `Database.connection()` execute
  `set_config('lock_timeout', '<n>ms', true)` immediately after `app.actor`.
- On timeout PostgreSQL aborts the statement/transaction; the worker's
  existing exception path treats it as transient and republishes to
  `payment.retry`, releasing the lease via rollback.

### Regression test

`tests/test_db_guards.py::test_transaction_sets_lock_timeout` opens a
transaction with `db_lock_timeout_ms=1234` and asserts
`current_setting('lock_timeout') = '1234ms'`.

### Verification

Baseline: hazard present by inspection. Post-patch: **PASS**.

---

## F-06 — Heartbeat interval is not validated against the lease

- **Severity:** Low
- **Classification:** Potential risk
- **Status:** Patched, regression-tested
- **Location (pre-patch):** `config.py:40-41` (independent fields),
  `:76-83` (validator only checks pool sizes).

### Root cause

`HEARTBEAT_SECONDS=30` with `LEASE_SECONDS=30` is accepted, even though
DESIGN.md §9 requires heartbeat = lease / 3 and explicitly relies on losing
1–2 beats before a lease is stolen. At equality, a single slow tick loses the
lease while the worker is healthy, causing unnecessary retries and duplicate
work.

### Impact

Misconfiguration in a deployment causes lease churn and retry storms; no
startup error points at the cause.

### Fix

`Settings._pool_sizes_consistent` now also rejects
`heartbeat_seconds >= lease_seconds` with a message referencing DESIGN §9.

### Regression test

`tests/test_config.py::test_heartbeat_must_be_shorter_than_lease` expects a
`ValidationError`; the default pair is asserted valid.

---

## F-07 — No authentication, authorization, or tenant isolation

- **Severity:** High for any shared/production deployment (Phase 1 local lab: accepted risk)
- **Classification:** Design limitation / accepted risk
- **Status:** **Open — not patched** (would change the API contract)
- **Location:** `api.py:79-84` (`client_id` is a caller-supplied body field),
  `:148-219` (no auth dependency/header check), `:222-246` (GET by id returns
  the full row), `:140-145` (`_payment_view` passes through every column,
  including `request_hash`, `lease_owner`, `lease_expires_at`,
  `fencing_token`).

### Root cause

The API assumes a trusted network. There is no authentication middleware,
token validation, tenant claim, rate limit, or per-object authorization.
`client_id` is whatever the caller sends, so idempotency keys and payment
ownership are not bound to an authenticated principal. Read endpoints accept
any UUID and return the whole row.

### Reproduction

```bash
curl -X POST localhost:8000/payments -H 'Idempotency-Key: any-key-123' \
  -H 'Content-Type: application/json' \
  -d '{"client_id":"anyone","source_account_id":"...a1",...}'
curl localhost:8000/payments/<any-id>   # full row, no credential
```

### Violated invariant

Least privilege and tenant isolation: a caller must not be able to act as
another client or read another client's payment/account. This is a security
invariant, not one of DESIGN §8's accounting invariants.

### Impact

In a shared environment: horizontal privilege escalation, payment creation
from arbitrary accounts, disclosure of balances, internal lease/fencing state
and request hashes. In the local single-user lab the exposure is bounded by
the host/network, hence "accepted risk" for Phase 1 only.

### Proposed fix (not applied)

- Authenticate at the edge (mTLS/JWT/API key via ingress); derive `client_id`
  from the principal and reject body/principal mismatch.
- Add object-level authorization on both GET endpoints.
- Return a field allow-list (`transaction_id`, status, amount, currency,
  timestamps) instead of `SELECT *`/full row.
- Add rate limiting and request size limits.
- Document the contract change/migration before enabling in production.

### Verification

Static: no `Depends`, auth middleware, or credential check exists (grep over
`api.py`). Runtime probe not performed because it would only confirm the
obvious lack of a check.

---

## F-08 — `payment.events` has no consumer and grows without bound

- **Severity:** Medium
- **Classification:** Design limitation
- **Status:** **Open — not patched**
- **Location:** `infra/local/rabbitmq/definitions.json:65-72` (queue declared),
  `:107-110` (binding); `infra/local/docker-compose.yml:86-145` (no service
  consumes `payment.events`).

### Root cause

The worker/reconciler publish `payment.completed` to `payment.events`, but the
only consumers in the repository are `payment.process` (workers) and
`payment.dlq` (DLQ handler). No archive/webhook/notification consumer exists.
Quorum queues persist messages until a consumer or policy removes them.

### Reproduction / observation

`rabbitmqctl list_queues` at baseline and after the audit:

```
payment.events  quorum  1 message  1 ready  0 consumers
```

The message was published by the seed/previous run and is still there.

### Violated invariant

Bounded resource usage and delivery of completed-payment events to downstream
systems. DESIGN.md §4.3 publishes the event; no §8 invariant covers queue
growth, which is why it went unnoticed.

### Impact

Unbounded disk/memory growth on the broker; eventually page/disk alerts and
publisher flow control; downstream consumers never receive completed events.
The stuck message is also an operational signal with no owner.

### Proposed fix (not applied)

- Add a real consumer (webhook/notification/archive) with manual ack and DLQ.
- Or apply an explicit retention policy (`x-max-length`,
  `x-max-length-bytes`, `x-overflow=reject-publish`, TTL) and document that
  `payment.events` is a transient bus, not a ledger.
- Alert on `messages_ready > 0` for this queue until a consumer exists.
- Topology changes require redeclaring/recreating the quorum queue; not done
  during the audit.

---

## F-09 — Provider is called before any funds check or reservation

- **Severity:** Medium
- **Classification:** Design limitation / code-vs-design divergence
- **Status:** **Open — not patched** (requires a reservation design)
- **Location:** `worker.py:198-235` (`_provider_timeout_path`: `INSERT
  provider_attempts SENT` → sleep → `TIMEOUT`/`UNKNOWN`), versus
  `docs/DESIGN.md:482` ("check balance and lock accounts **before** calling
  the provider"), and `reconciler.py:110-155` (debit at reconciliation; if it
  fails, transaction becomes `FAILED`).

### Root cause

The mock provider path does not lock accounts or check available balance
before recording `SENT`. The internal debit happens later, either in
`_commit_ledger` (success path) or in the reconciler (UNKNOWN path). If the
provider actually charged but the source account is now short/inactive, the
reconciler marks the payment `FAILED` while the external charge exists; the
internal ledger never records the corresponding debit.

### Scenario

1. `CHAOS_PROVIDER_TIMEOUT=true`; worker records `SENT`, sleeps, sets `UNKNOWN`.
2. The provider (mock) records the charge under `provider_request_id = tx id`.
3. Before reconciliation, the source balance drops below the amount (another
   payment or an SRE adjustment).
4. Reconciler sees `SUCCEEDED`/`TIMEOUT`, attempts the debit, gets 0 rows, and
   marks `FAILED` with `INSUFFICIENT_FUNDS`.
5. Customer was charged externally; internal payment is `FAILED`.

### Violated invariant

Provider side effect ⇔ internal ledger settlement (DESIGN §6). The provider
idempotency key (`transaction_id`) prevents duplicate charges but not an
unmatched charge.

### Impact

Financial reconciliation break; customer funds held without a completed
internal payment; manual refund/compensation required.

### Proposed fix (not applied)

- Reserve/hold the amount before the provider call (e.g. a `reservations` table
  or a debit-to-suspense entry), then capture on success / release on failure.
- Or perform a conditional debit first and compensate (void/refund) if the
  provider declines, with provider idempotency.
- Keep the existing `provider_request_id = transaction_id`; it is correct.
- This is a design change, not a minimal patch; defer to Phase 2.

---

## F-10 — DLQ handler can requeue the same message forever

- **Severity:** Medium
- **Classification:** Potential risk
- **Status:** **Open — not patched** (topology change)
- **Location:** `dlq_handler.py:132-146` (`nack(requeue=True)` after a 2 s wait
  while `PROCESSING` with a live lease); `definitions.json:55-62`
  (`payment.dlq` is a quorum queue with **no** `x-delivery-limit`).

### Root cause

If a transaction remains `PROCESSING` with `lease_expires_at >= now()`
indefinitely (zombie worker still heartbeating, clock skew, or a lease renewed
by a stuck process), the handler never parks it and requeues forever. The 2 s
wait bounds the rate but not the number of attempts. `payment.dlq` has no
delivery limit because it is the terminal queue.

### Scenario

A worker process is paused (SIGSTOP) while its heartbeat task still runs, or a
clock/DB issue keeps extending the lease. Poison messages for that transaction
cycle between the DLQ handler and `payment.dlq` every 2 s indefinitely.

### Violated invariant

DLQ must terminate (park or escalate) and must not spin forever; bounded retry
is a liveness/operability invariant.

### Impact

Persistent CPU/log noise, a permanently unacked/redelivered message, and no
terminal evidence for the poison message. The transaction's true state may be
unrecoverable without SRE action.

### Proposed fix (not applied)

- Add `x-delivery-limit` to `payment.dlq` (requires redeclare/recreate) or
  track an `x-dlq-attempts` header and, after N attempts, persist the dead
  letter without parking the transaction + raise an alert.
- Alternatively, cap the wait and force `DEAD_LETTERED` once the lease is
  provably stale (but never override a live owner).
- Current 2 s delay is a mitigation, not a bound.

---

## F-11 — Duplicate dead-letter rows on crash between commit and ACK

- **Severity:** Low
- **Classification:** Potential risk
- **Status:** **Patched + tested (Phase 2)** — application-level idempotency;
  schema unchanged. Residual multi-consumer race is F-18.
- **Location:** `db/migrations/001_init.sql:320-335` (`message_id text` with no
  uniqueness), `dlq_handler.py:228-286` (idempotent `INSERT … WHERE NOT EXISTS`),
  `:286` (ACK after commit).

### Root cause

The handler commits the `dead_letter_messages` row and the status update, then
ACKs. A crash in that window causes broker redelivery; a plain `INSERT` created a
second row because `message_id` is not unique (and may be `NULL` for broken
headers).

### Impact

Duplicate dead letters, inflated DLQ metrics, ambiguous redrive (which row is
canonical?). No financial impact.

### Fix (applied, Phase 2)

The evidence insert is now `INSERT … SELECT … WHERE message_id IS NULL OR NOT
EXISTS (SELECT 1 FROM dead_letter_messages WHERE message_id = …)` in the same
transaction as the transaction/link update; `DLQ_MESSAGES_TOTAL` is incremented
only when a row was actually inserted, and the log distinguishes
`stored`/`already stored`. Verified: two deliveries → one row
(`04-verification.md` §6, `probe.py dlq`; `test_dlq_redelivery_stores_the_
evidence_row_once`).

### Residual

The `NOT EXISTS` check is race-free only for one consumer. A partial unique index
(`uq_dead_letter_message_id … WHERE message_id IS NOT NULL`) is the definitive
fix but is a schema change; see F-18.

---

## F-12 — `source_queue` is hardcoded to `payment.process`

- **Severity:** Low
- **Classification:** Confirmed defect (data quality)
- **Status:** **Open — not patched**
- **Location:** `dlq_handler.py:153-165`, literal `'payment.process'` in the
  `INSERT INTO dead_letter_messages` column list.

### Root cause

Messages can reach `payment.dlq` from `payment.process` (delivery limit) or
from `payment.retry` (TTL/DLX), and may carry `x-death[].queue`. The handler
ignores it and always records `payment.process`. (Direct injections into
`payment.dlx` have no source queue, so a fallback is still needed.)

### Impact

Investigations misattribute where the poison message came from; dashboards
that group by `source_queue` are wrong.

### Proposed fix

Derive `source_queue` from `x-death[0].queue` when present, else
`payment.process`; add a unit test for both. Low risk, not applied to keep the
patch focused on the High/Medium findings.

---

## F-13 — Test and CI coverage gaps

- **Severity:** Medium
- **Classification:** Missing coverage
- **Status:** Partially patched
- **Location:** `services/payment-core/tests/` (pre-patch: no tests for
  `reaper.py`, `reconciler.py`, `dlq_handler.py`, `sweeper.py`, `metrics.py`,
  `log_setup.py`, API auth); `.github/workflows/ci.yml:117-156` (RabbitMQ
  service is started but `definitions.json` is not loaded; tests use fake
  channels; Trivy only `CRITICAL`).

### Root cause / impact

The high-risk paths (DLQ linkage, sweeper publish, reaper SQL, reconciliation,
metrics collector) had no regression tests. CI never exercises a real broker
topology, so queue/header/serialization regressions are invisible until
runtime. Trivy's `CRITICAL`-only gate lets `HIGH` CVEs ship. Baseline suite was
7 tests / 4 modules.

### What was added

- `test_dlq_handler.py` (4), `test_sweeper.py` (3), `test_observability.py`
  (5), `test_config.py` (2), plus two lock-timeout tests. Post-patch suite:
  **23 tests / 9 modules**.
- **Phase 2:** `test_reconciler.py` (5: charged→COMPLETED, declined→FAILED,
  no-evidence→PENDING, short-wallet→UNKNOWN, idempotent rerun),
  `test_payload_guards.py` (poison/size/schema matrix), a DLQ-redelivery test and
  a publisher-return test. Suite: **41 tests / 11 modules**.
- Reaper SQL is still only probe-tested (not in pytest); the metrics collector is
  probe-tested only.

### Remaining recommendation

- Add a pytest integration test for the reaper (it can run against the isolated
  DB by ageing a `PROCESSING` row).
- Add a CI job that loads `infra/local/rabbitmq/definitions.json` into the
  RabbitMQ service and runs a real publish/consume smoke test.
- Raise Trivy to `HIGH,CRITICAL` after triaging base-image findings; add a
  coverage threshold and a concurrency stress test for the API.
- Add an auth contract test once F-07 is addressed.

---

## F-14 — `make test` runs against the live `payment` database and truncates it

- **Severity:** Medium (data-loss potential in the local/lab environment)
- **Classification:** Potential risk (destructive command, deliberately not executed)
- **Status:** **Open — not patched** (developer-workflow change)
- **Location:** `Makefile:56-63` (`DATABASE_URL=.../payment`), `tests/conftest.py:114-135`
  (`reset_database` + autouse `_reset_state` fixture).

### Root cause

The `test` target starts only PostgreSQL and RabbitMQ, then runs pytest with
`DATABASE_URL=postgresql://payment:payment@postgres:5432/payment` — the same
database the API/workers use. `_reset_state` is `autouse=True` and calls
`reset_database()` before **every** test, which truncates all business tables
and re-seeds 4 accounts. A developer who runs `make test` while the lab stack
holds real data loses every transaction, ledger entry, outbox row and dead
letter without a confirmation prompt.

### Scenario / reproduction

1. `make up` and create payments through the API (the current lab has
   completed transactions).
2. Run `make test`.
3. `reset_database()` truncates `transactions`, `ledger_entries`,
   `outbox_events`, `provider_attempts`, `dead_letter_messages`,
   `transaction_events`, and `accounts`, then re-seeds only the fixture
   accounts. The running services immediately see an empty ledger.

This was **not executed** against the live DB; the audit used `payment_audit`
precisely to avoid it (see `01-environment-and-baseline.md` §2).

### Violated invariant

Test execution must not destroy the data of the environment under test; tests
must run against an isolated database.

### Impact

Irrecoverable loss of lab data, confusing invariant/queue state, and a false
sense that `make test` is safe to run at any time. In a shared staging
environment the impact is much larger.

### Proposed fix (not applied)

Give the target a dedicated database and create/migrate it explicitly, e.g.:

```make
TEST_DB ?= payment_test
test:
	$(COMPOSE) up -d postgres rabbitmq --wait
	$(COMPOSE) exec -T postgres psql -U $(POSTGRES_USER) -d postgres \
	  -c "DROP DATABASE IF EXISTS $(TEST_DB);" \
	  -c "CREATE DATABASE $(TEST_DB);"
	$(COMPOSE) exec -T postgres psql -U $(POSTGRES_USER) -d $(TEST_DB) \
	  -f /docker-entrypoint-initdb.d/001_init.sql
	docker run ... -e DATABASE_URL=.../$(TEST_DB) ...
```

Alternatively require an explicit `TEST_DATABASE_URL` with no default and
refuse to run when it matches `DATABASE_URL`. The patch was deferred because
it changes the documented developer workflow and needs a schema-bootstrap
step; the safe isolated run is recorded in `04-verification.md`.

---

## Phase 2 — distributed-systems findings (F-15 … F-21)

Phase 2 re-read every runtime path (worker, sweeper, reaper, reconciler, DLQ
handler, MQ/DB/metrics helpers, schema, topology, Compose) and executed a probe
harness (`probe.py`, 13 probes) against an isolated `payment_p2` database with
the patched package on `PYTHONPATH`. The probes and results are logged in
`04-verification.md` §6. Only defects that reproduced are labelled **Confirmed**.

---

## F-15 — Deeply nested JSON escapes the permanent-error gate (poison message)

- **Severity / class:** **High** / Confirmed defect — **patched + tested**
- **File:** `services/payment-core/app/common/mq.py:118-130` (`validate_payload`),
  consumed at `app/worker.py:436-444`.

### Root cause

`validate_payload` catches `UnicodeDecodeError` and `json.JSONDecodeError` but not
`RecursionError`. A body **under** the 64 KiB size gate can still nest tens of
thousands of arrays/objects; CPython's C JSON scanner then raises
`RecursionError` (a `RuntimeError` subclass, not a `ValueError`). The exception
escapes the worker's permanent-error `try/except ValueError`, so `reject()` is
never called and the delivery is left **unacked** (`prefetch_count=10`, manual
ack). The broker redelivers it forever.

### Reproduction (executed)

`python /probes/probe.py poison` (40,068-byte body, 20,000-deep array):

```
before patch: exception=RecursionError  acked=false rejected=false nacked=false
              stays_unacked=true
after patch : exception=null           acked=false rejected=true  nacked=false
              stays_unacked=false
```

### Violated invariant

Every permanent malformed payload must be rejected to the DLQ before any DB
work (DESIGN.md §4.4); a consumer must never leave a permanently invalid
delivery unacked.

### Impact

One poison message consumes one prefetch slot; ten such messages wedge a worker
(no further deliveries), and the condition survives reconnects/restarts. It is
reachable by any producer that can publish to `payment.exchange`.

### Fix (applied)

Catch `RecursionError` and re-raise as `ValueError("payload nesting is too
deep: …")`, so the existing worker gate rejects it. Also bounded the DLQ
handler's header walk (`_MAX_JSON_DEPTH = 32`, `dlq_handler.py:37-48`) and added
`RecursionError` to the DLQ body parser (`dlq_handler.py:111`) so a hostile
`x-death`/header table cannot crash the DLQ consumer either.

### Regression tests

`tests/test_payload_guards.py`:
`test_deep_nesting_is_a_value_error_not_a_recursion_error`,
`test_worker_rejects_deeply_nested_poison_message` (asserts `rejected`,
`requeue is False`, no ack/nack), plus the 6-case malformed matrix.

### Verification

PASS — poison probe before/after above; `pytest` 41/41; `ruff` clean.

---

## F-16 — Reconciler turns a provider-confirmed charge into `FAILED`

- **Severity / class:** **High** / Confirmed defect — **patched + tested**
- **File:** `services/payment-core/app/reconciler.py:148-165` (debit-miss branch)

### Root cause

When `_provider_verdict` is `completed` (`provider_attempts.status` is
`SUCCEEDED` or `TIMEOUT`), the provider **has recorded the charge**. If the
three-way debit (`UPDATE … AND balance_minor >= amount`) then finds the source
wallet short, the original code wrote `status='FAILED',
failure_code='INSUFFICIENT_FUNDS'`. That records the payment as never having
happened although the customer was charged: the money is real, the ledger entry
is absent, and `v_stuck_transactions` no longer lists it.

### Reproduction (executed)

`python /probes/probe.py reconcile_funds` — provider attempt `TIMEOUT`, source
balance 5,000,000, amount 9,000,000:

```
before patch: final_status=FAILED   failure_code=INSUFFICIENT_FUNDS ledger_entries=0
after patch : reconcile_outcome=needs_funds final_status=UNKNOWN
              failure_code=null ledger_entries=0 mismatch_rows=0 orphan_rows=0
```

### Violated invariant

DESIGN.md §6/§8: a provider-confirmed charge must be represented by a balanced
ledger pair; an unreconcilable charge must remain visible (UNKNOWN/stuck), never
silently `FAILED`.

### Impact

Understated liability and a payment that can never be settled because it is
terminal. Financial-integrity defect.

### Fix (applied)

Leave the row `UNKNOWN` (no `failure_code`), log an actionable error, and return
the distinct outcome `needs_funds`; the row stays in the reconciler's
`status='UNKNOWN'` candidate set, so it is retried after a top-up and remains in
`v_stuck_transactions` for operators. The root cause (provider called before a
funds reservation, F-09) is unchanged.

### Regression tests

`tests/test_reconciler.py`: `test_provider_charge_with_insufficient_funds_stays_unknown`
(plus charged→COMPLETED, declined→FAILED, no-evidence→PENDING, idempotent rerun).

### Verification

PASS — probe above; `pytest` 41/41.

---

## F-17 — Unroutable `mandatory=True` publishes are silently accepted

- **Severity / class:** Medium / Confirmed defect — **patched + tested**
- **File:** `services/payment-core/app/common/mq.py:145-168` (`get_channel`)

### Root cause

`publish_message` sets `mandatory=True`, but the channel was created with
aio-pika's default `on_return_raises=False`. A mandatory message that matches no
binding is returned by the broker, and `Exchange.publish()` **resolves** with the
returned message instead of raising. The sweeper therefore treats the publish as
confirmed and sets `published_at`, although the broker routed the event nowhere
— silent loss if a binding/queue is missing or misspelled.

### Reproduction (executed)

`python /probes/probe_broker.py` — publish to `payment.exchange` with routing key
`no.such.routing.key`:

```
before patch: unroutable_publish = "accepted (routing not enforced!)"
after patch : unroutable_publish = "PublishError"
```

### Violated invariant

A message may be marked `published_at` only after the broker has durably routed
it (publisher-confirm + mandatory semantics, DESIGN.md §4.2/§9).

### Impact

Silent loss of `payment.requested` / `payment.completed` events under a topology
mistake; the outbox says "published" and never retries.

### Fix (applied)

Create channels with `on_return_raises=True`. Unroutable publishes now raise
`aiormq.PublishError`; `publish_batch` already catches per-row exceptions and
schedules the row for backoff retry with the same `message_id`, and the worker's
`_republish_to_retry` falls back to `nack(requeue=True)`.

### Regression tests

`tests/test_sweeper.py::test_publisher_channels_raise_on_unroutable_messages`
(asserts `publisher_confirms is True` and `on_return_raises is True`).

### Verification

PASS — broker probe before/after; `pytest` 41/41.

---

## F-18 — DLQ de-duplication is atomic only for a single consumer

- **Severity / class:** Low / Potential risk — **partially patched**
- **File:** `services/payment-core/app/dlq_handler.py:228-286`

### Root cause

F-11 (Phase 1) identified duplicate evidence rows on a crash between the DLQ
`INSERT` and the `ACK`. Phase 2 adds an atomic `INSERT … SELECT … WHERE
message_id IS NULL OR NOT EXISTS (SELECT 1 … message_id = …)` in the same
transaction as the row/link update, and only increments `DLQ_MESSAGES_TOTAL`
when a row was actually inserted. With the deployed **single** DLQ consumer this
is race-free: the broker delivers one copy at a time.

If the handler is scaled to more than one replica, two concurrent deliveries of
the same `message_id` can both pass `NOT EXISTS` (READ COMMITTED visibility) and
insert duplicates.

### Reproduction (executed)

`python /probes/probe.py dlq` — same `message_id` delivered twice:

```
after_first_delivery=1  after_redelivery=1  tx_status=DEAD_LETTERED (both)
rows[0] = message_id=885d…, reason=rejected, status=OPEN
```

The concurrent-replica race was **not** executed (single-handler topology);
this is why the finding is a potential risk, not a confirmed defect.

### Violated invariant

Exactly one evidence row per dead letter; the investigation trail must be
idempotent across redelivery.

### Impact

Low in the deployed topology. At >1 replica: duplicated DLQ evidence, inflated
`payment_dlq_messages_total`, and ambiguous operator tooling.

### Residual fix (not applied)

A partial unique index is the definitive fix, but it is a schema change (the
audit preserves the schema):

```sql
CREATE UNIQUE INDEX uq_dead_letter_message_id
  ON dead_letter_messages (message_id) WHERE message_id IS NOT NULL;
```

Until then, keep the DLQ handler at one replica (as `docker-compose.yml` does).

### Verification

PASS for the deployed single-consumer topology (probe above); residual race
recorded.

---

## F-19 — Sweeper holds outbox row locks across broker I/O

- **Severity / class:** Medium / Design limitation — **open, bounded by F-04**
- **File:** `services/payment-core/app/sweeper.py:86-153`

### Root cause

`publish_batch` opens one DB transaction, `SELECT … FOR UPDATE SKIP LOCKED LIMIT
100`, then `await publish_message(...)` for each row **inside** that transaction,
and only marks `published_at` after the loop. Row locks and one pooled connection
are therefore held for the duration of the broker round-trips. F-04 (Phase 1)
added a per-publish timeout, so the exposure is bounded but not removed:
`100 × RABBITMQ_PUBLISH_TIMEOUT_SECONDS` (default 10 s) ≈ **up to 1000 s** of
row locks per batch if the broker is half-open.

### Reproduction (executed)

`sweeper` (100 rows, injected failure on publish #41): `rows_selected=100
published=99 unpublished=1`, failed row `publish_attempts=1`,
`next_attempt_at > now()`; one batch, per-message isolation. `sweeper_ambiguity`:
a publish that the broker confirmed then "lost" is retried with the **same**
`message_id` (`same_id_reused=true`). `sweeper_concurrent`: two sweepers select
disjoint rows (`batch1=30`, `batch2=0`, `duplicates=[]`).

### Violated invariant

Network I/O should not be performed while holding DB row locks; lock hold time
must be bounded by statement/lock timeouts.

### Impact

A slow broker can pin outbox locks and a pool connection for minutes. There is
**no data loss** (uncommitted confirms are republished idempotently with the same
`message_id`; the worker dedupes by transaction state), but throughput and
shutdown latency degrade, and a crash replays the whole batch.

### Why not patched

The lock is what gives single-publisher semantics within a batch; releasing it
before publish would require a `claimed_at`/`claimed_by` outbox state (schema
change) or a per-row advisory-lock protocol. Both are architecture changes
outside the "fix only confirmed defects with minimal patches" rule. Recommended
follow-up: smaller batch size (e.g. 10) or a claim column.

### Verification

PASS for correctness; exposure documented.

---

## F-20 — DB pool max (5) is below consumer prefetch (10)

- **Severity / class:** Medium / Potential risk — **open, documented**
- **Files:** `app/common/config.py:86` (`db_pool_max_size` default 5),
  `app/worker.py:539,553` (`prefetch_count=10`).

### Root cause

Each worker holds up to 10 unacked deliveries but shares a 5-connection pool with
its heartbeat tasks. Handlers release the connection between claim/heartbeat and
commit, so this is not a deadlock, but under sustained lock contention the
heartbeat `UPDATE` can queue behind handlers. If it waits past the lease, the
lease expires and the reaper re-emits the event (fenced, so no double ledger).

### Reproduction (executed)

`probe_pool.py` — 10 concurrent transactions on a **2**-connection pool:
`ten_tasks_pool_size_2_elapsed_s=1.56`, `errors=[]`, `requests_queued=10`,
`requests_wait_ms=6296`; `db.close()` returns while a query is in flight
(psycopg_pool contract: in-use connections close when returned), which is why
the worker drains `in_flight` **before** `db.close()`.

### Impact

Reduced throughput and avoidable lease expiry/duplicate (fenced) work under
contention. No correctness loss.

### Proposed fix (not applied)

Set `DB_POOL_MAX_SIZE >= prefetch_count` (10) in `docker-compose.yml`/`.env`, or
lower `prefetch_count`; add a startup validation warning when
`db_pool_max_size < 10`. Not changed here because it is deployment tuning, not
an invariant violation.

### Verification

PASS — pool probe above; no errors/deadlock.

---

## F-21 — Background services have no container healthchecks

- **Severity / class:** Low / Missing coverage — **open**
- **Files:** `infra/local/docker-compose.yml` (healthchecks only on `api`,
  `postgres`, `rabbitmq`); `services/payment-core/Dockerfile` (no `HEALTHCHECK`).

### Root cause

`worker-1`, `worker-2`, `sweeper`, `reaper`, `reconciler` and `dlq-handler` expose
Prometheus on `:9090` but declare no healthcheck. `docker compose up --wait`
therefore returns before they are consuming, and a crash-looping background
service is only visible in `docker compose ps` as "Up".

### Impact

Local-operability gap: slow/failed startup is not surfaced, and orchestration
cannot gate on readiness. Kubernetes probes (the production target) are
deployment manifests, not in this repo.

### Proposed fix (not applied)

Add a `python -c` TCP/HTTP probe against `127.0.0.1:9090` (the image is non-root
and has no `curl`), and `depends_on: {condition: service_healthy}` where useful.
Left open because it is operability coverage, not a correctness invariant.

---

## 2. Verified non-findings (checks that could have failed but did not)

These are recorded to distinguish "audited and sound" from "not examined".

| ID | Check | Evidence | Verdict |
| --- | --- | --- | --- |
| V-01 | Reaper `INSERT ... SELECT ... FOR UPDATE OF t SKIP LOCKED` is valid PostgreSQL | exact SQL executed against an aged `PENDING` row → `INSERT 0 1` | **PASS** |
| V-02 | Idempotency CTE is race-safe | 20 concurrent same-key/same-body calls → `created=1 replayed=19`, 1 tx / 1 outbox row | **PASS** |
| V-03 | `app.actor` does not leak across pooled connections | `probe-alpha` inside, `probe-beta` in the next transaction | **PASS** (transaction-local) |
| V-04 | Every emitted payload shape satisfies the contract | API/reaper/reconciler/worker/sweeper bodies validated (fallback schema baseline; real schema post-patch) | **PASS** |
| V-05 | `_provider_timeout_path` ACK on a 0-row status update is safe | any state change means another owner/reconciler owns the transaction; ACK is the correct stale-delivery action | **PASS** (no defect) |
| V-06 | ACK-after-commit ordering | `worker.py:473-476` only ACKs after `_commit_ledger` returns; exception path retries/rejects | **PASS** |
| V-07 | Fencing prevents double spend | `test_worker_fencing.py` zombie A / owner B → exactly one DEBIT/CREDIT pair, token 2 | **PASS** |
| V-08 | Container runs as non-root | `Dockerfile` `USER 10001:10001`, no `latest` runtime tag for app | **PASS** |
| V-09 | SQL injection surface | all user values are psycopg parameters; dynamic SQL is fixed strings only | **PASS** |
| V-10 | Outbox publish confirms/mandatory/persistent | `mq.publish_message` uses confirms, `mandatory=True`, `DeliveryMode.PERSISTENT` | **PASS** |
| V-11 | Quorum queue delivery limit for `payment.process` | `definitions.json` `x-delivery-limit=3` | **PASS** |
| V-12 | Illegal state transitions / immutable fields / ledger guards | schema smoke test + `test_db_guards.py` | **PASS** |
| V-13 | A→B/B→A deadlock freedom with ordered row locks | 80 concurrent opposite-direction transfers: `completed=80`, `deadlocks=0`, `lock_timeouts=0`, `balanced_pairs=80`, total balance 0 | **PASS** |
| V-14 | Fencing: zombie resume cannot double-spend | token 1 zombie → `lost_lease`; token 2 commits; exactly 2 ledger rows; balance 9,999,000 + 1,000 | **PASS** |
| V-15 | ACK/NACK matrix (success, duplicate, missing, malformed, oversized, busy lease, exhausted retry, commit error, republish failure) | every branch asserted; only commit-error path ACKs **after** republishing to `payment.retry`; republish failure `nack(requeue=True)` | **PASS** |
| V-16 | Destination unavailable rolls back the debit | `FAILED/DESTINATION_UNAVAILABLE`, `ledger_entries=0`, source unchanged | **PASS** |
| V-17 | Sweeper partial failure (100 rows, #41 fails) | `published=99`, `unpublished=1`, one backoff, batch continues | **PASS** |
| V-18 | Commit ambiguity: confirmed publish + lost DB mark | retry reuses the same `message_id` (`same_id_reused=true`); no duplicate ledger | **PASS** |
| V-19 | Two concurrent sweepers | disjoint selections (`30`/`0`), `duplicates=[]` | **PASS** |
| V-20 | DLQ redelivery after crash-between-INSERT-and-ACK | 2 deliveries → 1 evidence row; transaction `DEAD_LETTERED` | **PASS** |
| V-21 | 64 KiB raw-byte gate + schema matrix | oversized/non-UTF-8/invalid JSON/missing or wrong `v`/extra prop/array/deep nesting all `ValueError`; valid accepted | **PASS** |
| V-22 | Poison message is rejected, not left unacked | F-15 probe: `rejected=true`, `stays_unacked=false` | **PASS** (after patch) |
| V-23 | Reconciler evidence rules | charged(TIMEOUT)→COMPLETED+ledger; DECLINED→FAILED; no evidence→PENDING+event; short wallet→UNKNOWN (`needs_funds`); rerun idempotent | **PASS** |
| V-24 | Reaper idempotency | expired lease reaped once (`cycle1=1`), `cycle2=0`, `cycle3=0`, one event | **PASS** |
| V-25 | Retry-header robustness | missing/int/str/bytes/negative/garbage/None/float-string map to 0 or the parsed value; huge≥5 is rejected | **PASS** |
| V-26 | Broker unroutable publish | `on_return_raises=True` → `PublishError` (was "accepted") | **PASS** (after patch) |
| V-27 | Pool lifecycle under oversubscription | 10 tasks / 2 connections: no errors, bounded wait; `close()` semantics understood (workers drain in-flight first) | **PASS** |
| V-28 | Metrics collector stops before the pool closes | all six entrypoints call `stop_metrics_task` before `db.close()` | **PASS** |
| V-29 | Worker graceful shutdown (SIGTERM) | consumer cancelled, in-flight drained ≤10 s, then MQ/DB close; container `Exited (0)` | **PASS** |
| V-30 | Full suite and schema gates on patched code | `pytest` 41/41; `ruff` clean; `compileall` clean; `make smoke-test` PASS; `make invariants` PASS | **PASS** |
| V-31 | Worker holds no row lock across provider I/O | `_provider_timeout_path` commits the `SENT` attempt, sleeps outside any transaction, then re-opens; `_commit_ledger` performs no external call | **PASS** |

## 3. Accepted design limitations (documented, not defects)

- At-least-once delivery, no exactly-once (DESIGN §10). Duplicates are expected
  and absorbed by DB state/fencing.
- Idempotency keys have no TTL (key lives on `transactions`).
- Single PostgreSQL for the ledger; no sharding/2PC.
- Hot accounts serialize on `FOR UPDATE` (DESIGN §10); F-05 bounds the wait.
- Reaper may emit duplicates under extreme backlog; worker idempotency absorbs
  them.
- No Kubernetes manifests in Phase 1.
- `payment.retry` is a classic queue (design permits it; TTL/DLX semantics are
  the important part).
- No real provider adapter; the mock lives inside the worker.
- **Phase 2:** the sweeper holds `FOR UPDATE` outbox locks across broker I/O
  (F-19); bounded per message by F-04's publish timeout, exposure ≈ batch ×
  timeout. Single-publisher semantics within a batch are the reason.
- **Phase 2:** the DLQ evidence table has no unique constraint; de-duplication is
  application-level and race-free only with one DLQ consumer (F-18).
- **Phase 2:** pool size (5) is below consumer prefetch (10); throughput/liveness
  tuning, not a correctness invariant (F-20).
- **Phase 2:** background services rely on process liveness, not container
  healthchecks (F-21); Kubernetes probes are deployment config, not repo code.
- **Phase 2:** `on_return_raises=True` makes unroutable publishes fail fast; the
  sweeper's retry path (same `message_id`) is what preserves at-least-once.

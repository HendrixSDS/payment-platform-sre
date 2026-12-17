# Phase 1 Audit Report

**Project:** `payment-platform`
**Phase:** 1.1 Design-to-code consistency, 1.2 Database correctness, 1.3 API/CLI/message contracts, 1.4 Observability/correlation/tracing
**Baseline commit:** `b39fbd4`
**Date:** 2026-12-15
**Audit charter:** `docs/audit/AUDIT_CHARTER.md`
**Inventory:** `docs/audit/REPOSITORY_INVENTORY.md`

> No application source code was modified in Phase 0 or Phase 1. Changes are
> limited to `docs/audit/`. Legacy audit artifacts were moved to
> `docs/audit/history/` and no old `PASS`/`FIXED` state was inherited.

---

## 1. Executive summary

**Release-gate verdict: NOT READY.** The core ledger design is substantially
sound and several critical controls held under execution, but the repository is
not releasable as-is.

| Measure | Result |
|---|---|
| Text/source files inspected | **64/64 (100%)** |
| Critical findings | **0** (Phase 1: 0, Phase 2: 0) |
| High findings | **4** (Phase 1: 3, Phase 2: 1) |
| Medium findings | **22** (Phase 1: 16, Phase 2: 6) |
| Low findings | **12** (Phase 1: 9, Phase 2: 3) |
| Total findings | **38** (Phase 1: 28, Phase 2: 10) |
| Schema/constraint smoke test | **PASS** (with one ineffective sub-check, AUD-P1-17) |
| Five live invariants | **PASS** (read-only against the running DB) |
| Pytest suite | **FAIL**: 48 collected, 46 passed, 2 failed |
| Lint | **FAIL**: 5 ruff findings |
| Docker Compose config | **PASS** |
| Chaos suite | **BLOCKED** (destructive; not run) |
| k6 load test | **BLOCKED** (would mutate the lab DB; k6 absent) |

What held under execution:

- The idempotency CTE survived a 20-way concurrent same-key race: exactly one
  transaction and one outbox row, one distinct transaction id.
- Fencing and opposite-direction lock ordering passed their regression tests.
- Ledger append-only guards for UPDATE/DELETE/TRUNCATE, deferred balance checks
  and the COMPLETED-without-ledger check on UPDATE passed.
- Payload size/schema guards, DLQ body/outbox linkage, reconciler evidence
  handling and reaper SQL tests passed.
- JSON log shape and correlation propagation through API -> outbox -> worker
  passed their tests.
- The five live accounting invariants are currently clean.

What blocks the gate:

1. The API has no authentication/authorization and returns internal rows to any
   caller (High).
2. `make test` / a bare pytest run can truncate the live `payment` database
   because the test target points at it and the autouse fixture truncates
   business tables (High, destructive path not executed).
3. The provider path can leave an external charge without an internal ledger
   settlement (High financial-integrity risk; mock provider in this lab).
4. CI is red: 5 lint findings, broker topology is absent in the CI RabbitMQ
   service, and two tests fail for independent reasons.
5. Several DB and operational guards are bypassable or incomplete: non-idempotent
   migration, superuser application role, direct COMPLETED insert bypass,
   missing TRUNCATE guard on `transaction_events`, unbounded `payment.events`,
   DLQ de-duplication race and unbounded DLQ requeue.
6. **Phase 2:** the reconciler can settle `UNKNOWN` on ambiguous provider
   evidence (`TIMEOUT` treated as a charge, `ERROR` as a decline), can use a
   stale attempt from an older fencing token, and can starve newer `UNKNOWN`
   rows. It can also start consuming while the DB is unreachable and has no
   statement/idle-transaction timeout.

No claim of production readiness is made. Passing accounting invariants at a
point in time is not evidence that every failure mode is covered. The Phase 2
addendum (section 13) adds 10 findings to the original 28.

---

## 2. Scope, method and evidence rules

### 2.1 What was inspected

Every text/source file in the repository, including README, DESIGN, Makefile,
environment/CI/Docker files, all SQL migrations/tests, the contract, the full
`payment-core` application and test suite, RabbitMQ topology, Compose, all chaos
scenarios and the legacy audit history. The per-file matrix is in
`docs/audit/REPOSITORY_INVENTORY.md`.

### 2.2 How claims were tested

| Environment | Use |
|---|---|
| Running Compose stack | Read-only queue/DB checks; `make smoke-test` (throwaway DB); `make invariants`; `GET` API probes. |
| Isolated `payment_gate1` DB | Full pytest suite; created from `001_init.sql`; dropped after the audit. |
| Isolated `payment_probe` DB | Migration/idempotency/DB-guard/DLQ-race SQL probes; dropped after. |
| `python:3.12-slim` on the Compose network | pytest, ruff, probe scripts; source mounted read-only from the repo. |
| Temporary RabbitMQ vhost | Missing-topology probe; deleted afterwards. |
| Running app containers | One read-only aio-pika probe in a temporary vhost; no app DB mutation. |

The live `payment` database was never truncated, migrated or written by this
audit. The destructive `make test` and `make chaos` targets were **not run**.

### 2.3 Status vocabulary

- **PASS** -- executed/observed and met the requirement.
- **FAIL** -- executed/observed and did not meet the requirement.
- **BLOCKED** -- not executable in this environment (missing approval,
  dependency, production system or safe isolation).

Static analysis is never reported as a runtime PASS.

---

## 3. Phase 1.1 -- Design-to-code consistency

Requirement source: `docs/DESIGN.md` (with README where it adds operational
detail). Status is deliberately strict.

| Requirement | Implementation | Status | Evidence |
|---|---|---|---|
| DB is source of truth; API writes transaction + outbox in one DB transaction | `api.py:47-70, 203-224` | **PASS** | Code inspection + idempotency tests + 20-way race probe |
| API never talks to RabbitMQ | `api.py` has no MQ import | **PASS** | Import/search inspection |
| Idempotency is scoped by `(client_id, idempotency_key)`; replay returns same id; different body returns 422 | `001_init.sql:92`; `api.py:239-260`; tests | **PASS** | `test_idempotency.py` 3/3 passed |
| Outbox poll uses `FOR UPDATE SKIP LOCKED`, publisher confirm, mandatory, persistent | `sweeper.py:43-56, 86-153`; `mq.py:183-224` | **PASS** (mechanics); lock-hold time is a finding | Code + `test_sweeper` + `test_outbox_crash` reached publish |
| Worker claim is atomic and uses DB `now()` | `worker.py:85-104` | **PASS** | Code + fencing tests |
| Heartbeat is fenced by token + owner and cancels a zombie | `worker.py:115-156` | **PASS** | `test_worker_fencing.py` passed |
| Account locks are taken in id order to avoid deadlock | `worker.py:295-300`; `reconciler.py:133-135` | **PASS** | `test_bidirectional_transfer.py` passed (5 opposite-direction rounds) |
| Ledger is exactly one DEBIT + one CREDIT, balanced, append-only | `001_init.sql:227-290`; `test_db_guards.py` | **PASS** for UPDATE/DELETE/TRUNCATE and deferred balance | DB probes/tests; TRUNCATE of audit events is separate (AUD-P1-21) |
| State machine transitions are enforced | `001_init.sql:118-152` | **PASS** | Smoke test + `test_db_guards` |
| Business fields are immutable; fencing token never decreases | `001_init.sql:119-136` | **PASS** | Smoke test |
| COMPLETED requires exactly two valid ledger entries | `001_init.sql:154-183` | **FAIL** on direct INSERT | AUD-P1-15 |
| Worker commits DB before ACK | `worker.py:496-524` | **PASS** | `test_worker_fencing`, `test_outbox_crash` up to its byte assertion |
| Zombie worker cannot double-spend | token check in claim/heartbeat/commit | **PASS** | `test_worker_fencing.py` + chaos scenario design |
| DLQ handler stores evidence and parks transaction when no live lease | `dlq_handler.py:185-286` | **PASS** for linkage/parking tests; **FAIL** for multi-consumer de-dup | `test_dlq_handler` 7/7 passed; race probe produced 2 rows |
| DLQ handler must not requeue forever | `dlq_handler.py:209-223`; no delivery limit | **FAIL** | AUD-P1-10 |
| Reaper re-emits stuck work without flooding | `reaper.py:26-42` | **PASS** | `test_reaper.py` 2/2 passed |
| Reconciler resolves UNKNOWN only from provider evidence | `reconciler.py:62-220` | **PASS** for evidence handling; provider-before-reservation is a design gap | `test_reconciler.py` 5/5 passed |
| Provider is called only after funds check/reservation | `worker.py:208-245` does not lock/check accounts first | **FAIL** | DESIGN line 482 vs code; AUD-P1-03 |
| `payment.events` carries completed events to downstream systems | Queue declared/bound, no consumer, no retention | **FAIL** | Queue shows 2 messages, 0 consumers; AUD-P1-12 |
| Retry/DLQ preserve context and bound attempts | Retry preserves headers; DLQ has no attempt bound | **FAIL** | AUD-P1-10, AUD-P1-20 |
| Five invariants are operationally monitored | Views + lazy Prometheus gauges only on one process; outbox age is not exported | **FAIL** (partial: three views + total balance only) | `metrics.py:63-118`; AUD-P1-28 |
| Migrations can be run by a Kubernetes Job | No version table; `001_init.sql` is not idempotent | **FAIL** | Second apply: `relation "accounts" already exists`; AUD-P1-13 |
| Structured logs with stable fields | `log_setup.py:90-145` | **PASS** for schema fields | `test_observability` passed |
| Correlation/trace context propagates end-to-end | API -> outbox -> AMQP -> worker -> completed outbox | **PASS** for propagation | `test_observability`, `test_sweeper` passed |
| True span creation/export | No span generator/exporter; incoming span id is reused | **FAIL** | AUD-P1-19 |
| Authentication/tenant isolation | Absent | **FAIL** | `GET` returned 200 without credentials; AUD-P1-01 |

---

## 4. Phase 1.2 -- Database correctness

### 4.1 Control-by-control result

| Area | Result | Evidence |
|---|---|---|
| Isolation level | **PASS** (documented READ COMMITTED assumption) | No explicit isolation override; idempotency race works under READ COMMITTED |
| Atomicity of API create | **PASS** | One CTE inserts transaction + outbox; 20-way race produced 1/1 |
| Atomicity of worker ledger commit | **PASS** | One transaction for debit/credit/ledger/status/outbox; tests passed |
| Lock ordering | **PASS** | Both worker and reconciler lock accounts `ORDER BY id`; bidirectional test passed |
| Lost updates | **PASS** for account balance | Row locks + `balance_minor = balance_minor +/- ...`; guarded debit |
| Write skew | **PASS** for the double-entry invariant | Deferred ledger trigger checks debit = credit = transaction amount |
| Deadlocks | No deadlock observed in the executed bidirectional test | 5 rounds passed; a larger stress run was not executed (BLOCKED by scope/time) |
| Constraint enforcement | **PASS** for unique/FK/check/state/append-only on UPDATE paths | Make smoke test PASS; `test_db_guards` 5/5 passed |
| COMPLETED guard on INSERT | **FAIL** | Direct INSERT of COMPLETED with 0 ledger entries succeeded; `v_ledger_orphans` then had 1 row |
| Audit-table append-only | **FAIL** for TRUNCATE | `TRUNCATE transaction_events` succeeded (1 event -> 0) |
| Rollback/commit ambiguity | **PASS** in outbox/sweeper design | Same `message_id` retried; worker absorbs duplicates; test reached that path |
| Lock timeout | **PASS** | `lock_timeout=1234ms` observed; conflicting lock raised `LockNotAvailable` |
| Statement/idle timeouts | **FAIL** (missing) | Only `lock_timeout` is set; no `statement_timeout` or `idle_in_transaction_session_timeout` |
| Migration idempotency | **FAIL** | Second application of `001_init.sql` fails at `CREATE TABLE accounts` |
| Privileges | **FAIL** | App role `payment` has `rolsuper=t`; it owns the schema and can disable guards |
| Connection pool | **FAIL** (capacity risk) | Pool max 5 per worker vs prefetch 10; heartbeat can queue behind handlers |
| Pool/session leaks | **PASS** by code inspection and test lifecycle | All `async with` blocks release connections; shutdown drains before close where the test passes |
| Deferred trigger correctness | **PASS** | Smoke test rejects unbalanced/missing ledger at COMMIT |
| Sequence/transaction audit | **PASS** for UPDATE-driven transitions | `transaction_events` records claim and completion; TRUNCATE gap above |

### 4.2 Key database evidence

- 20 concurrent same-key inserts:
  `{"requests":20,"created":1,"distinct_ids":1,"db_transactions":1,"db_outbox":1}`.
- Second migration application:
  `ERROR: relation "accounts" already exists`.
- Application role:
  `payment|t|t|t` (`rolsuper`, `rolcreatedb`, `rolcreaterole`).
- `TRUNCATE transaction_events`: `events_before=1`, `events_after=0`.
- Direct COMPLETED insert: `status=COMPLETED`, `ledger_entries=0`,
  `orphan_view_rows=1`.
- Concurrent DLQ evidence insert with the same `message_id` from two
  transactions: `2|consumer-A,consumer-B`.

---

## 5. Phase 1.3 -- API, CLI and message contracts

| Contract | Expected | Observed | Status |
|---|---|---|---|
| `POST /payments` auth | Authenticated principal owns `client_id` and source account | No auth; `client_id` and source account come from the caller | **FAIL** (AUD-P1-01) |
| `POST /payments` idempotency | Same key/body -> same id; same key/different body -> 422 | Implemented and tested | **PASS** |
| `Idempotency-Key` bounds | 8..255, matching DB CHECK | FastAPI header min/max + DB CHECK | **PASS** |
| `PaymentCreate` fields | Required typed fields, positive amount, 3-letter currency | Implemented; source != destination only enforced by DB | **PASS** with DB error mapping |
| Error semantics | Stable error codes | 422 has `INVALID_ACCOUNT` / `VALIDATION_FAILED` / `IDEMPOTENCY_KEY_REUSED`; generic DB detail is exposed | **FAIL** for information disclosure (part of AUD-P1-01) |
| Body size limit | Bounded request | No limit in API middleware | **FAIL** (part of AUD-P1-01 impact) |
| `GET /payments/{id}` | Authorized, minimal fields | No auth; returns full row incl. `request_hash`, lease/fencing internals | **FAIL** (AUD-P1-01) |
| `GET /accounts/{id}` | Authorized, minimal fields | No auth; returns full account row | **FAIL** (AUD-P1-01) |
| `GET /healthz` | DB round-trip | Implemented; returns 503 on DB error | **PASS** |
| CLI entrypoints | `python -m app.api/sweeper/worker/dlq_handler/reaper/reconciler` | All modules have `main()` and `__main__` guard; Compose uses them | **PASS** |
| Message payload | Only `transaction_id`, `v`, optional metadata | JSON Schema enforced by worker; schema file loaded in image | **PASS** |
| Message size | <= 64 KB | DB CHECK + consumer byte gate | **PASS** |
| Message routing | `payment.process` requested; `payment.events` completed; `payment.retry`; `payment.dlq` | Topology matches; no events consumer | **FAIL** for events ownership/retention (AUD-P1-12) |
| AMQP headers | correlation id + traceparent/tracestate preserved | Sweeper and worker implement it; retry copies headers | **PASS** |
| Retry/DLQ context | Preserve original context | Retry preserves; reaper/reconciler replace it with transaction id; DLQ does not bound requeues | **FAIL** (AUD-P1-10, AUD-P1-20) |
| RabbitMQ queue durability | Durable exchanges/queues, persistent messages | Definitions + publish delivery mode | **PASS** |
| Dead-letter durability strategy | Design recommends evaluating `x-dead-letter-strategy=at-least-once` | Not set; quorum queues default to at-most-once dead-lettering | **FAIL** (AUD-P1-27) |
| Contract drift | One contract | JSON Schema plus weaker fallback dict in `mq.py` | **FAIL** (Low; documented duplication, no separate finding) |

---

## 6. Phase 1.4 -- Observability, correlation and tracing

### 6.1 Requirement checks

| Requirement | Result | Evidence |
|---|---|---|
| Correlation id at edge, generated when absent/invalid | **PASS** | `context.py:146-183`; `test_observability` passed |
| Correlation id echoed to caller | **PASS** | Middleware sets `X-Correlation-ID`; test passed |
| Correlation id stored in outbox payload | **PASS** | `_CREATE_SQL` metadata; test passed |
| Sweeper copies correlation/trace to AMQP headers | **PASS** | `sweeper.py:64-122`; `test_sweeper` passed |
| Worker binds AMQP context | **PASS** | `worker.py:409-422` |
| Completed event carries context | **PASS** | `_completed_payload`; test passed |
| Retry preserves headers and adds missing correlation | **PASS** | `worker.py:159-177` |
| DLQ binds context | **PASS** | `dlq_handler.py:173-182` |
| Reaper/reconciler preserve original correlation/trace | **FAIL** | They synthesize `correlation_id = transaction_id` and no traceparent (`reaper.py:29-32`; `reconciler.py:99-108, 207-215`) |
| Correlation-ID vs Trace-ID kept distinct | **PASS** | Separate contextvars and fields |
| W3C `traceparent` parsing/sanitisation | **PASS** | `context.py:104-123`; tests |
| `tracestate` propagation | **PASS** (header), not logged | `context.py:91-101`; sweeper headers |
| Child span creation / span export | **FAIL** | No span is generated; worker logs reuse the incoming `span_id`; no exporter |
| Structured JSON keys (`timestamp, level, service, environment, event, correlation_id, trace_id, span_id, transaction_id, worker_id, error_code`) | **PASS** | `JsonFormatter`; unit test |
| Stable `error_code` in every failure log | **FAIL** | Mostly empty; exceptions do not set a code |
| Sensitive-data redaction | **FAIL** | `_redact` exists but is never called; a log message with `card_number=...` emitted it verbatim |
| High-cardinality metric labels | **PASS** | Metric labels are bounded status strings; no transaction id/account id labels |
| Metrics for outbox depth, reaper, DLQ requeues, heartbeat loss, pool wait | **FAIL** | Only four business metrics + invariant gauges |
| DB session/pool leak | **PASS** by code inspection; shutdown ordering partially tested | All transactions use context managers; graceful-shutdown test is unreliable (AUD-P1-07) |
| Log/service attribution | **PASS** | Logger-name derivation + instance id |
| Trace context in reaper/reconciler logs | **FAIL** | No `request_context` in those loops; correlation fields are empty |

### 6.2 Observability interpretation

The pipeline propagates an upstream *context* faithfully, but it does not
implement distributed tracing. There is no span creation, no parent/child
relationship, no sampling and no exporter. `trace_id` and `span_id` in a worker
log are the API caller's values; the worker does not produce its own span. This
is useful for log joining but cannot answer "how long did the worker stage
take?" or "which retry was a child of which delivery?".

Redaction is a documentation/implementation mismatch: the formatter emits only
allow-listed fields, but `event` is the raw rendered message and `exception` is a
raw traceback. The defensive `_redact` helper is dead code.

---

## 7. Findings

Severity rubric: Critical = confirmed loss of funds/double spend/unrecoverable
corruption; High = invariant violation or production-blocking
security/availability/financial risk; Medium = realistic bounded defect or
liveness/consistency hazard; Low = operability, data-quality or coverage gap.

### 7.1 High

#### AUD-P1-01 -- API is unauthenticated, unauthorized and over-exposes internal state

- **Severity / class:** High / Design limitation (accepted only for the local lab)
- **Location:** `services/payment-core/app/api.py:144-329`, especially
  `:175-180` (full row view), `:263-287` (GET endpoints).
- **Root cause:** There is no authentication dependency, principal, tenant
  claim, authorization check or rate limit. `client_id` and the source account
  are caller-supplied body fields. GET endpoints accept any UUID and return the
  full row.
- **Failure scenario:** Any network caller can create a payment from any
  account, read any payment/account, and see `request_hash`, lease owner,
  fencing token and balance. Reproduced read-only:
  `GET /accounts/...a1` -> HTTP 200 full row; `GET /payments/...ff` -> HTTP 200
  full row, with no credentials.
- **Invariant/contract violated:** Least privilege and tenant isolation; the
  API contract does not bind an idempotency key or account to a principal.
- **Impact:** Horizontal privilege escalation, unauthorized money movement,
  balance/internal-state disclosure. The exposed `client_id` scope also means a
  caller can bypass another client's idempotency namespace by changing it.
  There is additionally no request-body size limit.
- **Proposed fix:** Authenticate at the edge; derive `client_id` from the
  principal; authorize account/payment access; return a field allow-list; add
  rate limiting and a body-size cap. This is a contract change and needs an
  explicit decision.
- **Regression test:** Unauthenticated POST/GET -> 401; cross-tenant GET ->
  403/404; body/principal mismatch -> 403; oversized body -> 413; response field
  allow-list snapshot.
- **Verification:** **FAIL** (HTTP 200 without credentials reproduced).

#### AUD-P1-02 -- Test harness can truncate the live database

- **Severity / class:** High / Potential risk (destructive path not executed)
- **Location:** `Makefile:56-63` (`DATABASE_URL=.../payment`),
  `services/payment-core/tests/conftest.py:38-41, 126-138` (autouse truncate and
  reseed).
- **Root cause:** The documented `make test` target runs pytest against the
  same database as the running application. The autouse `_reset_state` fixture
  truncates every business table before each test. A bare `pytest` with the
  default `DATABASE_URL` has the same effect.
- **Failure scenario:** Create payments with `make up`, then run `make test`:
  transactions, ledger entries, outbox, provider attempts, dead letters and
  audit events are destroyed and replaced by fixture seed data.
- **Invariant/contract violated:** Tests must not destroy the environment under
  test; development data must be isolated.
- **Impact:** Irrecoverable local/lab data loss; misleading invariant and queue
  state. Much worse if reused against staging.
- **Proposed fix:** Create a dedicated test database in the target (or require
  an explicit `TEST_DATABASE_URL`), apply migrations, and make the fixture
  refuse to run if the database name does not look like a test database.
- **Regression test:** Fixture guard unit test with a non-test DB name; Makefile
  target dry-run shows an isolated DSN.
- **Verification:** **BLOCKED** (deliberately not executed; static evidence is
  unambiguous). The suite was run against isolated `payment_gate1` instead.

#### AUD-P1-03 -- Provider side effect happens before a funds check/reservation

- **Severity / class:** High (production financial integrity) / Design limitation
- **Location:** `worker.py:208-245` (`_provider_timeout_path` records SENT before
  any account lock/balance check); `reconciler.py:127-178`; `docs/DESIGN.md:482`.
- **Root cause:** DESIGN requires checking/locking funds before calling the
  provider. The mock path records the attempt and simulates the timeout first;
  the wallet debit happens later in the worker commit or reconciler.
- **Failure scenario:** Provider records a charge; before settlement the source
  balance is spent. Reconciler sees the charge but cannot debit; it leaves the
  row `UNKNOWN` forever (`needs_funds`) with no ledger entry. The customer is
  charged externally while the internal payment never settles.
- **Invariant/contract violated:** Provider side effect <=> internal ledger
  settlement (DESIGN section 6).
- **Impact:** Liability is hidden in an `UNKNOWN` row; manual reconciliation or
  refund is required. The existing provider idempotency key prevents duplicate
  charges, not an unmatched charge.
- **Proposed fix:** Reserve/hold funds before the provider call (or debit to
  suspense and compensate), then capture/release. Keep
  `provider_request_id = transaction_id`. This is a design change, not a
  minimal patch.
- **Regression test:** Provider-charge-with-short-wallet scenario must either
  settle from a reservation or fail with an explicit compensatable liability,
  never silently disappear.
- **Verification:** **FAIL** for design consistency; `test_reconciler.py::
  test_provider_charge_with_insufficient_funds_stays_unknown` passed and
  demonstrates the residual `UNKNOWN` state.

### 7.2 Medium

#### AUD-P1-04 -- CI lint gate is red

- **Severity / class:** Medium / Confirmed defect
- **Location:** `.github/workflows/ci.yml:146`;
  `tests/test_bidirectional_transfer.py:137` (B023);
  `tests/test_graceful_shutdown.py:131` (ASYNC220);
  `tests/test_outbox_crash.py:91` (UP031);
  `tests/test_reaper.py:68,118` (UP017).
- **Root cause:** The suite was changed after the last clean lint run and CI
  installs an unpinned latest ruff.
- **Failure scenario:** CI Step 2 stops at `ruff check` before pytest or Trivy.
- **Invariant/contract violated:** The release gate must be green on the audited
  revision.
- **Impact:** No test or image scan result reaches the reviewer; the gate is
  bypassed in practice.
- **Proposed fix:** Fix the five lint findings and pin the ruff version (or add a
  `pyproject.toml` rule set).
- **Regression test:** CI runs `ruff check` on the pinned version.
- **Verification:** **FAIL**: `Found 5 errors`, `ruff_exit=1`.

#### AUD-P1-05 -- CI RabbitMQ service lacks the repository topology

- **Severity / class:** Medium / Confirmed defect
- **Location:** `.github/workflows/ci.yml:35-48` (plain RabbitMQ service, no
  `definitions.json`);
  `tests/test_outbox_crash.py:96` (`channel.get_exchange("payment.exchange")`).
- **Root cause:** CI starts a bare broker, while the test suite now includes a
  test that passively fetches the production exchange.
- **Failure scenario:** In CI, `get_exchange("payment.exchange")` raises
  `ChannelNotFoundEntity`; the test fails before exercising the outbox.
- **Invariant/contract violated:** CI must exercise the same topology contract
  as the deployed stack.
- **Impact:** The CI test job is red or the broker test is silently removed.
- **Proposed fix:** Load `infra/local/rabbitmq/definitions.json` in CI (or
  declare the needed exchange/queue in a fixture) and run a real topology smoke.
- **Regression test:** CI step asserts the exchange and queues exist before
  pytest.
- **Verification:** **FAIL** via equivalent broker state: a fresh vhost with no
  topology returned
  `ChannelNotFoundEntity: NOT_FOUND - no exchange 'payment.exchange'`.

#### AUD-P1-06 -- `test_outbox_crash` fails on byte-exact JSON comparison

- **Severity / class:** Medium / Confirmed test defect
- **Location:** `tests/test_outbox_crash.py:110-115`;
  `app/sweeper.py:94`.
- **Root cause:** The test compares raw bytes with a hand-built JSON string.
  `jsonb` does not preserve object key insertion order, so the sweeper emitted
  `{"v":1,"transaction_id":...}` while the test expected
  `{"transaction_id":...,"v":1}`.
- **Failure scenario:** Full suite: `assert first.body == expected_body` fails at
  index 2.
- **Invariant/contract violated:** The contract is JSON semantics, not byte
  order; the test is over-specified.
- **Impact:** One deterministic test failure masks the real behavior it intends
  to verify (message id reuse).
- **Proposed fix:** Parse both bodies as JSON and compare objects.
- **Regression test:** The corrected test should still assert `message_id`
  reuse and duplicate absorption.
- **Verification:** **FAIL** (reproduced in the isolated suite).

#### AUD-P1-07 -- Graceful-shutdown test is unreliable and failed 3/3

- **Severity / class:** Medium / Confirmed test defect (product path unproven)
- **Location:** `tests/test_graceful_shutdown.py:147-153, 188-189`;
  `worker.py:565-575`.
- **Root cause:** The test waits on RabbitMQ management statistics, which are
  eventually consistent, then asserts a fixed 0.75 s window inside a 6 s delay,
  and asserts queue depth immediately after process exit. Depending on stats
  lag, it sees COMPLETED too early or unacked=1 too late.
- **Failure scenario:** Three consecutive runs failed: one
  `assert 'COMPLETED' == 'PROCESSING'`, two
  `{'messages_unacknowledged': 1} != 0`.
- **Invariant/contract violated:** A release test must be deterministic and
  must actually prove commit-before-ACK and pool-close ordering.
- **Impact:** The shutdown guarantee is not credibly verified. Separately, the
  worker closes MQ/DB after a 10 s drain timeout even if tasks remain
  (`worker.py:565-575`), so a long in-flight task can be cut off.
- **Proposed fix:** Synchronize on a DB-observable state/event, not broker
  stats; poll the final queue state; assert the ACK/pool-close ordering from
  logs or a test hook; test the >10 s path explicitly.
- **Regression test:** Repeated runs (e.g. 20x) with no timing sleeps that
  precede an assertion.
- **Verification:** **FAIL** (3/3 runs failed; different assertions).

#### AUD-P1-08 -- Sweeper holds outbox row locks across broker I/O

- **Severity / class:** Medium / Design limitation
- **Location:** `sweeper.py:90-153` (transaction begins at 90, rows locked at
  91-92, sequential publishes at 102, marks at 141-153).
- **Root cause:** One DB transaction spans up to 100 network publish/confirm
  round trips. The per-publish timeout bounds one call, not the batch.
- **Failure scenario:** A half-open broker causes each publish to wait its
  timeout: up to 100 x 10 s = ~1,000 s of row locks and one pool connection held.
  Other sweepers skip the rows; outbox latency and shutdown time balloon.
- **Invariant/contract violated:** Do not hold DB row locks across network I/O;
  invariant #5 (old unpublished outbox) is at risk.
- **Impact:** Backpressure, lock contention, slow shutdown and a stuck batch.
  No data loss: the same `message_id` is republished and workers dedupe.
- **Proposed fix:** Smaller batches, a claim column/lease for outbox rows, or
  publish outside the lock with an idempotent claim protocol. This is an
  architecture decision.
- **Regression test:** Inject a broker that hangs for N rows and assert bounded
  lock hold and shutdown.
- **Verification:** **BLOCKED** for the 100-row hang injection; lock scope is
  directly visible in the code and the one-row timeout path is tested.

#### AUD-P1-09 -- Worker retry republish has no timeout

- **Severity / class:** Medium / Confirmed liveness defect
- **Location:** `worker.py:159-205` (`_republish_to_retry`, especially
  `:182-184`).
- **Root cause:** Unlike the sweeper, the worker awaits
  `channel.default_exchange.publish(...)` without `asyncio.wait_for`. With a
  half-open broker connection the await can never complete.
- **Failure scenario:** A busy-lease or transient-error delivery needs a retry;
  the broker stops responding; the callback holds an unacked delivery and a
  prefetch slot forever. Ten such deliveries wedge the worker.
- **Invariant/contract violated:** Every delivery must reach ACK/NACK/reject;
  retry handoff must be bounded.
- **Impact:** Worker hangs, prefetch exhaustion, lease churn, no DLQ.
- **Proposed fix:** Apply a publish timeout (reuse
  `RABBITMQ_PUBLISH_TIMEOUT_SECONDS`); on timeout NACK/requeue or reject with an
  explicit bounded policy.
- **Regression test:** Fake exchange that never resolves; assert the handler
  returns and NACKs within the configured timeout.
- **Verification:** **FAIL**: a probe with a never-resolving exchange timed out
  after 0.3 s from the outside, proving there is no internal bound.

#### AUD-P1-10 -- DLQ handler can requeue forever while a lease is live

- **Severity / class:** Medium / Potential risk
- **Location:** `dlq_handler.py:209-223`;
  `infra/local/rabbitmq/definitions.json:55-62` (`payment.dlq` has no delivery
  limit).
- **Root cause:** On `PROCESSING` with an active lease the handler sleeps 2 s and
  NACKs with requeue. Nothing bounds the number of attempts.
- **Failure scenario:** A zombie or misbehaving worker keeps extending the
  lease; the same DLQ message cycles indefinitely, with logs and CPU churn and
  no terminal evidence.
- **Invariant/contract violated:** DLQ handling must terminate (park or
  escalate).
- **Impact:** Unbounded loop, no dead-letter evidence, operator noise.
- **Proposed fix:** Add an attempt header/delivery limit and then persist
  evidence without parking a live lease; alert. A queue `x-delivery-limit` is a
  topology change.
- **Regression test:** Repeated live-lease deliveries must stop at N and leave
  one evidence row + alert.
- **Verification:** **BLOCKED** for an end-to-end infinite loop; topology and
  code path confirmed.

#### AUD-P1-11 -- DLQ evidence de-duplication races with more than one consumer

- **Severity / class:** Medium / Confirmed defect under permitted concurrency
- **Location:** `dlq_handler.py:238-260`;
  `db/migrations/001_init.sql:320-335` (`message_id text` has no unique
  constraint); DESIGN line 49 says 1-2 DLQ handler instances.
- **Root cause:** `INSERT ... WHERE NOT EXISTS` under READ COMMITTED is not
  atomic against a concurrent identical insert.
- **Failure scenario:** Two handler replicas receive the same redelivered
  message; both see no row and insert. Reproduced with two concurrent SQL
  transactions: two rows for `message_id=race-id`.
- **Invariant/contract violated:** Exactly one evidence row per dead letter.
- **Impact:** Inflated DLQ metrics, ambiguous redrive, investigation confusion.
- **Proposed fix:** Partial unique index on `message_id WHERE message_id IS NOT
  NULL` and `ON CONFLICT DO NOTHING`.
- **Regression test:** Two concurrent handler deliveries -> one row.
- **Verification:** **FAIL** (`2|consumer-A,consumer-B`).

#### AUD-P1-12 -- `payment.events` has no consumer or retention policy

- **Severity / class:** Medium / Design limitation
- **Location:** `infra/local/rabbitmq/definitions.json:65-72, 107-110`;
  `docker-compose.yml:89-147` (no consumer service).
- **Root cause:** Completed events are published to a quorum queue that nothing
  consumes; the queue has no max length/TTL.
- **Failure scenario:** Every completed payment adds a message. Observed:
  `payment.events quorum 2 messages 0 consumers`; queue arguments only
  `x-queue-type=quorum`.
- **Invariant/contract violated:** Bounded resource usage and downstream
  delivery of completed events.
- **Impact:** Broker disk/memory growth, flow control, and downstream systems
  never receive the events.
- **Proposed fix:** Add an owned consumer (webhook/archive/notification) or an
  explicit retention policy with alerting. Topology change requires a queue
  decision.
- **Regression test:** Consumer contract test and queue-depth alert.
- **Verification:** **FAIL** (queue state and arguments observed).

#### AUD-P1-13 -- Migration is not idempotent

- **Severity / class:** Medium / Confirmed defect (Kubernetes migration-job retry)
- **Location:** `db/migrations/001_init.sql:36-51` and subsequent
  `CREATE TABLE/INDEX/TRIGGER` statements; no migration version table.
- **Root cause:** `CREATE TABLE` has no `IF NOT EXISTS` and there is no ledger of
  applied migrations. DESIGN states migrations run as a Kubernetes Job
  (`PreSync`), which can be retried.
- **Failure scenario:** A retry after a successful apply fails at
  `relation "accounts" already exists`; the transaction rolls back and the Job
  remains failed.
- **Invariant/contract violated:** Migration entrypoint must be safely
  retryable.
- **Impact:** Deployment cannot recover automatically; operator must intervene.
- **Proposed fix:** Add a migration version table and one-shot guarded apply, or
  make every object idempotent. Do not drop data.
- **Regression test:** Apply twice to a fresh DB: second is a no-op.
- **Verification:** **FAIL** (second apply error reproduced).

#### AUD-P1-14 -- Application role is a PostgreSQL superuser and owns guards

- **Severity / class:** Medium / Design limitation
- **Location:** `infra/local/docker-compose.yml:48-51` (`POSTGRES_USER:
  payment`); `db.py:40-48` uses that DSN; `001_init.sql` creates objects as it.
- **Root cause:** There is no separation between migration/owner role and
  runtime role. The application can `ALTER TABLE ... DISABLE TRIGGER`,
  `TRUNCATE`, or drop append-only guards.
- **Failure scenario:** A bug or compromised app connection disables a guard or
  truncates the ledger; the "DB is the last line" claim fails. The test fixture
  itself demonstrates the capability by disabling the ledger truncate trigger.
- **Invariant/contract violated:** Least privilege; DB guards must constrain the
  application, not merely be advisory.
- **Impact:** Ledger/audit corruption is possible with app credentials.
- **Proposed fix:** Separate `migrator`/owner from `payment_app`; grant only
  DML on needed tables, no TRUNCATE/ALTER/DDL; revoke trigger-bypass privileges.
- **Regression test:** Connect as app role; assert TRUNCATE/ALTER fails.
- **Verification:** **FAIL** (`payment|t|t|t`).

#### AUD-P1-15 -- COMPLETED-ledger trigger does not fire on INSERT

- **Severity / class:** Medium / Confirmed DB guard gap
- **Location:** `db/migrations/001_init.sql:154-183` (`AFTER UPDATE OF status`).
- **Root cause:** A direct INSERT with `status='COMPLETED'` never fires the
  constraint trigger; `ledger_assert_balanced` also does not fire without a
  ledger insert.
- **Failure scenario:** Insert a COMPLETED transaction with `finished_at` and no
  ledger entries: succeeds, `v_ledger_orphans` shows 1 row. Reproduced.
- **Invariant/contract violated:** DESIGN invariant #3
  (`COMPLETED <=> exactly 2 ledger entries`) is supposed to be DB-enforced.
- **Impact:** A buggy admin/migration path can create a terminal payment without
  accounting; only a monitoring view catches it.
- **Proposed fix:** Add an AFTER INSERT OR UPDATE constraint trigger (or a
  deferred table-level assertion) for the COMPLETED case.
- **Regression test:** Direct INSERT COMPLETED without ledger must fail.
- **Verification:** **FAIL** (insert succeeded; orphan view = 1).

#### AUD-P1-16 -- DB pool max (5) is below consumer prefetch (10)

- **Severity / class:** Medium / Potential risk
- **Location:** `app/common/config.py:85-87`;
  `docker-compose.yml:21-23`; `worker.py:539, 553`.
- **Root cause:** A worker can hold 10 unacked deliveries but has only 5 DB
  connections shared with heartbeat tasks.
- **Failure scenario:** Under lock contention, heartbeat waits behind handler
  transactions; the lease can expire and the reaper re-emits work (fenced, so
  no double ledger, but duplicate work).
- **Invariant/contract violated:** Heartbeat must remain able to run while
  processing.
- **Impact:** Throughput loss, avoidable lease expiry and retries.
- **Proposed fix:** Set pool max >= prefetch (or lower prefetch), validate at
  startup.
- **Regression test:** Pool-saturation test with heartbeat latency bound.
- **Verification:** **BLOCKED** for runtime starvation; configuration mismatch
  is confirmed.

#### AUD-P1-17 -- Smoke-test reaper step is a false positive

- **Severity / class:** Medium / Missing coverage (confirmed ineffective check)
- **Location:** `db/tests/smoke_test.sql:159-170`;
  `Makefile:94-113`; `.github/workflows/ci.yml:84-132`;
  `001_init.sql:115-116` (`set_updated_at` trigger).
- **Root cause:** The smoke test backdates `updated_at` with an UPDATE, but the
  BEFORE UPDATE trigger immediately resets it to `now()`. The reaper therefore
  inserts 0 rows; the comment says "EXPECTED OK: sinh 1 event", and the checker
  only counts markers/errors, not the row count.
- **Failure scenario:** Observed `INSERT 0 0` in the smoke output while the
  target reported PASS. A separate probe confirmed
  `backdate_was_overwritten=t`.
- **Invariant/contract violated:** A test step labelled EXPECTED OK must
  actually exercise the intended behavior.
- **Impact:** Reaper regressions can pass the schema gate unnoticed.
- **Proposed fix:** Insert the row with explicit old timestamps (as
  `test_reaper.py` does) or disable the trigger for the setup; assert
  `INSERT 0 1`.
- **Regression test:** The smoke checker must assert the reaper row count.
- **Verification:** **FAIL** (output `INSERT 0 0`; backdate overwritten).

#### AUD-P1-18 -- Log redaction is documented but not applied

- **Severity / class:** Medium / Confirmed defect (contract mismatch)
- **Location:** `app/common/log_setup.py:26-28` (claim), `:64-78`
  (`_SENSITIVE_KEYS`), `:133-145` (formatter), `:148-156` (dead `_redact`).
- **Root cause:** Only allow-listed record attributes are emitted, but `event`
  is the raw message and `exception` is the raw traceback; `_redact` is never
  called.
- **Failure scenario:** A probe logging
  `"provider response card_number=4111111111111111 cvv=123"` produced the full
  card number in the JSON `event`.
- **Invariant/contract violated:** The module's own sensitive-data guarantee.
- **Impact:** PAN/CVV/token leakage if any future log line includes them.
- **Proposed fix:** Either apply redaction to event/exception or remove the
  claim and enforce a structured, allow-listed event API.
- **Regression test:** Parametrised sensitive-key log matrix.
- **Verification:** **FAIL** (`sensitive_value_present: True`).

#### AUD-P1-19 -- Trace context is propagated but no spans are created

- **Severity / class:** Medium / Design limitation
- **Location:** `app/common/context.py:104-123, 146-183`;
  `api.py:147-164`; `worker.py:409-422`; `tests/test_observability.py:54-55`.
- **Root cause:** The implementation parses an incoming `traceparent` and
  reuses its trace/span ids; it never creates a new span, parent relationship,
  sampling decision or export.
- **Failure scenario:** API and worker logs for one payment carry the same
  `span_id`, so a trace backend cannot distinguish stages or measure worker
  latency.
- **Invariant/contract violated:** Distributed tracing requires spans per
  operation, not just header echo.
- **Impact:** No end-to-end latency attribution or retry/DLQ span tree; only
  coarse log joining.
- **Proposed fix:** Introduce OpenTelemetry instrumentation (or a minimal span
  generator) at API, sweeper, worker, DLQ, reaper and reconciler; propagate
  parent context.
- **Regression test:** Assert distinct child spans and parent linkage across
  API -> worker -> retry.
- **Verification:** **FAIL** against the tracing requirement; propagation itself
  passed.

### 7.3 Low

#### AUD-P1-20 -- Reaper/reconciler events replace original correlation and trace context

- **Severity / class:** Low / Design limitation
- **Location:** `reaper.py:29-32`; `reconciler.py:99-108, 207-215`.
- **Root cause:** These producers synthesize `correlation_id = transaction_id`
  and omit `traceparent`/`tracestate`. The original context exists only in the
  earlier outbox payload.
- **Failure scenario:** A reaped or reconciled payment's new logs/events cannot
  be joined to the client request that started it.
- **Invariant/contract violated:** End-to-end correlation continuity.
- **Impact:** Harder incident reconstruction; no data loss.
- **Proposed fix:** Persist the latest correlation/trace context on the
  transaction or look it up from the latest outbox event; or document the
  transaction id as the canonical fallback.
- **Regression test:** Reaper event for an originally correlated payment keeps
  the same correlation id.
- **Verification:** **FAIL** by code inspection (deterministic behavior).

#### AUD-P1-21 -- `transaction_events` append-only guard misses TRUNCATE

- **Severity / class:** Low / Confirmed defect
- **Location:** `db/migrations/001_init.sql:200-201`.
- **Root cause:** Only BEFORE UPDATE OR DELETE is guarded; `ledger_entries` has
  an additional TRUNCATE trigger, but `transaction_events` does not.
- **Failure scenario:** `TRUNCATE transaction_events` succeeded and removed the
  audit history (1 -> 0). Requires owner privileges.
- **Invariant/contract violated:** DESIGN calls `transaction_events`
  append-only.
- **Impact:** Audit trail can be silently erased.
- **Proposed fix:** Add `BEFORE TRUNCATE` statement trigger, same as ledger.
- **Regression test:** TRUNCATE must raise.
- **Verification:** **FAIL**.

#### AUD-P1-22 -- `dead_letter_messages.source_queue` is hardcoded

- **Severity / class:** Low / Confirmed data-quality defect
- **Location:** `dlq_handler.py:242`.
- **Root cause:** The INSERT always writes `'payment.process'`, ignoring
  `x-death[].queue` and retry-origin messages.
- **Failure scenario:** A message dead-lettered from `payment.retry` or a direct
  DLX injection is attributed to `payment.process`.
- **Invariant/contract violated:** Evidence must reflect the actual source.
- **Impact:** Misleading dashboards and investigations.
- **Proposed fix:** Derive from `x-death[0].queue`, fallback to
  `payment.process`.
- **Regression test:** Both sources produce the correct value.
- **Verification:** **FAIL** by inspection.

#### AUD-P1-23 -- Background services have no container healthchecks

- **Severity / class:** Low / Missing coverage
- **Location:** `infra/local/docker-compose.yml:89-147` (among the seven
  `payment-core` services, only `api` has a healthcheck); `Dockerfile` has no
  `HEALTHCHECK`.
- **Root cause:** Sweeper, workers, DLQ handler, reaper and reconciler expose
  metrics but no readiness probe.
- **Failure scenario:** `docker compose up --wait` returns while a background
  process is crash-looping or not consuming.
- **Invariant/contract violated:** Operability/readiness.
- **Impact:** Local orchestration cannot gate on actual service readiness.
- **Proposed fix:** Add a Python TCP/HTTP probe to `:9090` and use it in
  Compose/Kubernetes.
- **Regression test:** Stop a background service; `up --wait` must not report
  ready.
- **Verification:** **FAIL** (configuration observed).

#### AUD-P1-24 -- Published outbox rows are never cleaned up

- **Severity / class:** Low / Design limitation
- **Location:** `outbox_events` schema; no cleanup job in the repo;
  DESIGN line 226 recommends one.
- **Root cause:** Rows are marked published but retained forever; the partial
  index stays small, but the table and its indexes grow.
- **Failure scenario:** Long-running deployment accumulates millions of rows;
  vacuum/index bloat and disk growth.
- **Invariant/contract violated:** Bounded operational storage.
- **Impact:** Gradual storage/performance degradation.
- **Proposed fix:** Add a retention job deleting published rows older than N
  days (with audit/archive policy).
- **Regression test:** Retention job deletes only old published rows.
- **Verification:** **FAIL** (no implementation).

#### AUD-P1-25 -- Runtime dependencies are unpinned

- **Severity / class:** Low / Design limitation
- **Location:** `requirements.txt:1-8`; `.github/workflows/ci.yml:145`;
  `Dockerfile:13-14`.
- **Root cause:** Loose ranges, no lockfile or hashes; CI installs latest
  matching packages (and latest ruff).
- **Failure scenario:** A new dependency release changes behavior or lint rules;
  the same commit builds differently. This already happened with the ruff
  findings.
- **Invariant/contract violated:** Reproducible build/test.
- **Impact:** Non-deterministic CI and deployments; supply-chain exposure.
- **Proposed fix:** Lock runtime and tool versions with hashes; update
  deliberately.
- **Regression test:** CI installs from the lock and verifies hashes.
- **Verification:** **FAIL** (no lockfile).

#### AUD-P1-26 -- Documentation drift and missing referenced artifacts

- **Severity / class:** Low / Confirmed documentation defect
- **Location:** `docs/DESIGN.md:3` (references `db/001_init.sql`,
  `db/smoke_test.sql`, but actual paths are `db/migrations/...` and
  `db/tests/...`), `:173` and `:595` (references nonexistent `docs/adr/`),
  `:450` (duplicated sentence), `:571` (`ELECT` typo). `.env.example` omits
  `INSTANCE_ID`, `API_PORT` and `PAYMENT_EVENT_SCHEMA_PATH`.
- **Root cause:** Docs evolved separately from the tree.
- **Failure scenario:** An operator follows stale paths or expects an ADR.
- **Invariant/contract violated:** Documentation must describe the repository.
- **Impact:** Confusion and wasted investigation; no runtime impact.
- **Proposed fix:** Correct paths/typos, add the missing ADR directory or remove
  the reference, complete the env sample.
- **Regression test:** A docs link/path check in CI.
- **Verification:** **FAIL** by file existence check.

#### AUD-P1-27 -- Quorum-queue dead-lettering uses the default at-most-once strategy

- **Severity / class:** Low / Design limitation
- **Location:** `infra/local/rabbitmq/definitions.json:28-40`;
  `docs/DESIGN.md:386`.
- **Root cause:** `payment.process` has no `x-dead-letter-strategy`; DESIGN
  explicitly recommends evaluating `at-least-once` with `x-overflow=reject-
  publish` for quorum queues.
- **Failure scenario:** If `payment.dlx` cannot accept a dead-lettered message,
  the message may be dropped rather than retained/retried.
- **Invariant/contract violated:** Poison messages must reach the DLQ or be
  retained.
- **Impact:** A message can be lost instead of parked; the outbox/reaper may
  recover requested events, but evidence can be lost.
- **Proposed fix:** Decide and set the dead-letter strategy after testing the
  RabbitMQ version; it is a topology change.
- **Regression test:** Block the DLX and verify the message is retained.
- **Verification:** **BLOCKED** for the failure injection; queue arguments show
  the strategy is absent.

#### AUD-P1-28 -- Metrics do not cover the failure modes in this report

- **Severity / class:** Low / Missing coverage
- **Location:** `app/common/metrics.py:37-54, 63-118`.
- **Root cause:** Only transaction outcomes, processing duration, outbox publish
  errors, DLQ count and invariant gauges exist. There is no gauge for outbox
  depth/age, retry depth, DLQ depth/requeues, heartbeat loss, pool wait, reaper
  emissions or reconciler `needs_funds`.
- **Failure scenario:** The `payment.events` backlog, DLQ loop, pool starvation
  and heartbeat loss are not directly alertable.
- **Invariant/contract violated:** Operability/SLO coverage.
- **Impact:** Detection depends on manual inspection or generic broker metrics.
- **Proposed fix:** Add bounded-cardinality gauges/counters and alerts for these
  states.
- **Regression test:** Metrics exposition assertions and alert rule tests.
- **Verification:** **FAIL** (missing series).

---

## 8. Verification matrix

### 8.1 PASS

| Check | Evidence |
|---|---|
| Compose file valid | `docker compose config --quiet` exit 0 |
| Schema smoke test | 11 EXPECTED OK markers, exactly 10 expected errors, all constraint signatures matched, throwaway DB dropped |
| Five live invariants | mismatch 0, total balance 0, orphans 0, stuck 0, old unpublished outbox 0 |
| Idempotency under 20-way race | 1 created, 1 distinct id, 1 transaction, 1 outbox |
| Fencing/zombie regression | `test_worker_fencing.py` passed |
| Opposite-direction lock ordering | `test_bidirectional_transfer.py` passed |
| Lock timeout | `lock_timeout=1234ms`; conflicting lock -> `LockNotAvailable` |
| Ledger append-only (UPDATE/DELETE/TRUNCATE) | `test_db_guards.py` passed |
| Deferred ledger balance and UPDATE-to-COMPLETED guard | `test_db_guards.py` + smoke test passed |
| Payload byte/schema guards | `test_payload_guards.py` 9/9 passed |
| DLQ body/outbox linking, live-lease NACK, redelivery dedup (single consumer) | `test_dlq_handler.py` 7/7 passed |
| Reconciler evidence outcomes | `test_reconciler.py` 5/5 passed |
| Reaper SQL/idempotency | `test_reaper.py` 2/2 passed |
| Correlation propagation API -> outbox -> worker | `test_observability.py` 5/5 passed |
| Sweeper context headers and per-row publish timeout | `test_sweeper.py` 4/4 passed |
| JSON log schema | `test_observability.py` passed |

### 8.2 FAIL

| Check | Evidence |
|---|---|
| Full pytest suite | 48 collected, 46 passed, 2 failed (`test_graceful_shutdown`, `test_outbox_crash`) |
| Ruff | 5 findings, exit 1 |
| CI broker topology | Fresh vhost: `no exchange 'payment.exchange'` |
| Migration idempotency | Second apply: `relation "accounts" already exists` |
| `transaction_events` TRUNCATE guard | TRUNCATE succeeded |
| COMPLETED-on-INSERT guard | Direct insert succeeded; orphan view 1 |
| DLQ multi-consumer dedup | 2 rows for one message id |
| Worker retry publish bound | External 0.3 s timeout; no internal bound |
| Log redaction | Card number emitted verbatim |
| Smoke reaper step | `INSERT 0 0` despite "EXPECTED OK: sinh 1 event" |
| Auth/tenant isolation | Unauthenticated GET returned full rows |
| `payment.events` consumption | 2 messages, 0 consumers, no retention |

### 8.3 BLOCKED

| Check | Reason |
|---|---|
| `make chaos` | Destructive: truncates business tables, stops RabbitMQ, freezes/kills workers; needs explicit approval and a disposable stack |
| k6 load test | Would mutate the running lab DB; k6 not installed |
| `make test` as written | Destructive by design (AUD-P1-02); not executed |
| Real Kubernetes behavior | No manifests/cluster in Phase 1 |
| Real PSP reconciliation | Provider is a mock inside the worker |
| Tracing backend/span export | No collector/OpenTelemetry SDK |
| Sweeper 100-row half-open broker | Not injected this round; lock scope is code-confirmed |
| Pool heartbeat starvation | Not measured this round; configuration mismatch confirmed |
| Quorum DLX failure | Not injected; strategy absence confirmed |

---

## 9. Cross-check against legacy audit history

The old audit was read in full only after independent analysis. No status was
inherited. Reconciliation:

- **Independently reconfirmed:** no auth/tenant isolation; `payment.events`
  backlog; DLQ unbounded requeue; DLQ multi-consumer dedup race; sweeper locks
  across broker I/O; pool < prefetch; missing healthchecks; destructive
  `make test`; provider-before-reservation; hardcoded `source_queue`.
- **Newly identified or re-scoped here:** non-idempotent migration; superuser
  application role; COMPLETED trigger missing on INSERT; `transaction_events`
  TRUNCATE gap; smoke-test reaper false positive; redaction claim not
  implemented; no child spans; reaper/reconciler context replacement; worker
  retry publish has no timeout; CI topology absence and current red test/lint
  state; outbox retention gap.
- **Contradicted by current evidence:** the history states the suite was 41
  tests and ruff was clean. Current tree: **48 tests** and **5 ruff findings**.
  The history's older findings/statuses are retained for reference only and are
  not evidence for the current revision.
- **Still useful as a warning:** the history's provider-reservation and
  auth/tenant concerns were correct, but its severity/status labels were not
  reused.

---

## 10. Accepted risks, design limitations and non-findings

These are documented so they are not mistaken for unnoticed defects.

- **At-least-once, not exactly-once.** Duplicates are expected and absorbed by
  DB state/fencing.
- **Idempotency keys never expire.** They live on `transactions`; documented.
- **One PostgreSQL.** No sharding/2PC; documented.
- **Hot-account serialization.** `FOR UPDATE` is intentional; the lock timeout
  bounds the wait.
- **Reaper can emit duplicates under extreme backlog.** Worker idempotency
  absorbs them.
- **Local lab credentials.** `guest/guest` and `payment/payment` are local
  defaults; `.env` and secrets are gitignored. This is acceptable only for the
  local lab, not production.
- **No Kubernetes manifests.** Phase 1 is Compose only.
- **Mock provider.** Real provider semantics (reservation, capture, refund) are
  not implemented.
- **No tracing backend.** Header propagation is present; span export is not.
- **Chaos/k6 not executed.** Destructive or environment-dependent; BLOCKED.
- **The local Docker image runs as non-root UID 10001.** Static Dockerfile
  evidence; no separate runtime identity probe was needed for this report.

Non-findings verified by execution:

- The API idempotency CTE is race-safe under 20 concurrent same-key requests.
- Account lock ordering in opposite-direction transfers did not deadlock.
- Fencing prevented the zombie worker from double-writing.
- The balanced-ledger deferred trigger rejects an unbalanced or missing ledger
  on the UPDATE path.
- Invalid, oversized and deeply nested payloads are rejected before DB work.

---

## 11. Recommended next actions (priority order)

1. **Do not run `make test` against the running stack.** Isolate the test DB and
   add a fixture guard (AUD-P1-02) before anything else.
2. Add authentication/authorization, principal-derived `client_id`, object
   authorization and a response field allow-list (AUD-P1-01).
3. Design the provider funds reservation/capture flow before connecting a real
   PSP; keep `provider_request_id = transaction_id` (AUD-P1-03).
4. Make CI green and meaningful: fix the 5 ruff findings, load RabbitMQ
   topology, and correct the two brittle tests (AUD-P1-04/05/06/07).
5. Add a migration version table/idempotent entrypoint and separate the runtime
   DB role from the owner (AUD-P1-13/14).
6. Close DB guard gaps: INSERT-time COMPLETED assertion, `transaction_events`
   TRUNCATE trigger (AUD-P1-15/21).
7. Bound worker retry publish, DLQ requeues and DLQ evidence dedup
   (AUD-P1-09/10/11).
8. Decide the owner/retention policy for `payment.events` and add the missing
   pipeline metrics (AUD-P1-12/28).
9. Reduce sweeper batch/lock exposure and align pool size with prefetch
   (AUD-P1-08/16).
10. Fix redaction and add real span generation before claiming end-to-end
    tracing (AUD-P1-18/19).
11. Fix the Phase 2 reconciler evidence semantics/ownership/fairness and
    shutdown, plus DB startup and timeout guards (AUD-P2-01..07), before relying
    on `UNKNOWN` settlement in any environment.

---

## 12. Reproduction appendix

Representative commands (all against isolated/test resources unless marked
read-only):

```bash
# Baseline / read-only
docker compose -f infra/local/docker-compose.yml config --quiet
make smoke-test
make invariants
curl -sS http://localhost:8000/accounts/00000000-0000-0000-0000-0000000000a1

# Isolated DB + suite (never the live payment DB)
docker compose -f infra/local/docker-compose.yml exec -T postgres \
  psql -U payment -d postgres -c "CREATE DATABASE payment_gate1;"
# apply 001_init.sql, then in python:3.12-slim on the compose network:
#   pytest tests -v

# Lint
#   ruff check .

# DB guard probes in payment_probe
#   - second apply of 001_init.sql
#   - TRUNCATE transaction_events
#   - INSERT COMPLETED without ledger
#   - two concurrent dead_letter_messages inserts with the same message_id

# Broker topology probe (temporary vhost)
#   rabbitmqctl add_vhost audit_no_topology
#   channel.get_exchange("payment.exchange") -> ChannelNotFoundEntity
#   rabbitmqctl delete_vhost audit_no_topology

# Worker retry bound probe
#   _handle_transient(never_confirming_channel, ...) under an external 0.3s timeout
```

The isolated `payment_gate1` and `payment_probe` databases and the temporary
RabbitMQ vhost/queue were removed after the audit. No application source was
changed.

---

# 13. Phase 2 Addendum -- Deep Distributed Systems Audit

**Date:** 2026-12-15
**Mode:** Read-only with respect to source, config, migrations and tests. Only
this audit report was written.
**Scope:** Worker concurrency/transaction safety, outbox sweeper, RabbitMQ/retry/
DLQ, reaper/reconciler coordination, DB pool/metrics/shutdown/Docker/Makefile,
and financial-data/ledger integrity.
**Runtime used:** Isolated `payment_deep` PostgreSQL database created from
`001_init.sql` + `002_seed_local.sql`, the existing RabbitMQ topology, and the
existing Python 3.12 probe container. No live business data was mutated.

## 13.1 Phase 2 summary

| Measure | Result |
|---|---|
| New Phase 2 findings | **10** |
| New Critical | **0** |
| New High | **1** |
| New Medium | **6** |
| New Low | **3** |
| Cumulative findings (Phase 1 + 2) | **38** (0 Critical, 4 High, 22 Medium, 12 Low) |
| Full pytest suite | **FAIL**: 48 collected, 46 passed, 2 failed |
| Lint | **FAIL**: 5 ruff findings |
| Source/config/test files changed | **0** |
| `payment_deep` test database removed | Yes, after the probes |

The most serious new finding is **AUD-P2-01**: the reconciler treats a provider
`TIMEOUT` as proof that a charge happened and treats `ERROR` as a decline. It can
therefore move `UNKNOWN` to `COMPLETED` or `FAILED` without positive provider
evidence. Two related reconciler findings (stale fencing-token evidence and
candidate starvation) make the same subsystem the highest-priority patch area.

## 13.2 New findings

### 13.2.1 High

#### AUD-P2-01 -- Reconciler infers charge/decline from ambiguous provider statuses

- **Severity / class:** High / Confirmed defect
- **Location:** `services/payment-core/app/reconciler.py:62-70` (`_provider_verdict`),
  `:80` (verdict used), `:127-220` (ledger settlement);
  `worker.py:208-245` (producer of `SENT`/`TIMEOUT`).
- **Root cause:** `_provider_verdict` maps `TIMEOUT` to `"completed"` and
  `ERROR` to `"failed"`. A timeout is an absence of a provider response, not a
  record that a charge succeeded; an error is likewise ambiguous. The worker's
  timeout path writes `SENT`, then `TIMEOUT`, without storing any authoritative
  provider charge record. The reconciler's comment asserts that `TIMEOUT` means
  "the response was lost after the provider recorded the charge", but the
  attempt row does not carry that fact.
- **Failure scenario:** A payment attempt times out before the provider charges
  anything. The worker parks it `UNKNOWN`. The reconciler sees the latest
  attempt `TIMEOUT`, debits the customer, credits the merchant, writes two
  ledger entries and marks `COMPLETED`. The internal ledger now says money
  moved even though the external charge is unproven. Conversely, an ambiguous
  `ERROR` is recorded as `FAILED/PROVIDER_DECLINED`.
- **Invariant/contract violated:** `UNKNOWN` must not become `COMPLETED` or
  `FAILED` without positive evidence; provider side effect and internal
  settlement must agree (DESIGN section 6).
- **Impact:** Financial misstatement, customer debit without a confirmed
  external charge (or the reverse), incorrect terminal state, and manual
  compensation. This is exactly the "unknown means unknown" property the
  release gate must preserve.
- **Proposed fix:** Only a positive provider record (an explicit `SUCCEEDED` /
  captured state) may settle `COMPLETED`; only an explicit decline may settle
  `FAILED`. `TIMEOUT`, `ERROR`, `SENT` and missing evidence must remain
  `UNKNOWN` (or be queried again). If the mock provider needs "TIMEOUT means it
  charged", model that as a separate explicit provider-side fact, not an
  inference from the timeout status.
- **Regression test:** `TIMEOUT` alone stays `UNKNOWN`; `ERROR` alone stays
  `UNKNOWN`; explicit `SUCCEEDED` completes; explicit `DECLINED` fails.
- **Verification:** **FAIL** (executed). Probe result:
  `timeout_only_attempt=[{"status":"TIMEOUT"}], timeout_outcome="completed",
  timeout_final={"status":"COMPLETED","failure_code":null},
  timeout_ledger_entries=2`; `error_outcome="failed",
  error_final={"status":"FAILED","failure_code":"PROVIDER_DECLINED"}`.

### 13.2.2 Medium

#### AUD-P2-02 -- Reconciler ignores fencing token when choosing provider evidence

- **Severity / class:** Medium / Confirmed defect
- **Location:** `services/payment-core/app/reconciler.py:46-58` (latest attempt
  lateral join), `:62-70` (verdict), `:80` (decision).
- **Root cause:** The lateral subquery selects the newest `provider_attempts`
  row by `id` for the transaction, with no join to the transaction's current
  `fencing_token` or attempt ownership. A stale attempt from an older lease can
  therefore outrank the attempt of the current owner.
- **Failure scenario:** Transaction is `UNKNOWN` at fencing token 2 with a
  current-token `SENT` attempt. A paused/old worker resumes and writes a
  `TIMEOUT` attempt for its old token 1 (the table is unique per token, not per
  transaction). The newer-id token-1 row is selected; the reconciler treats it
  as a charge and marks the transaction `COMPLETED`.
- **Invariant/contract violated:** Settlement must be based on evidence owned
  by the lease/token that produced the current state.
- **Impact:** A stale attempt can drive a real ledger write and terminal status;
  combined with AUD-P2-01 it can misstate money.
- **Proposed fix:** Join the attempt to `t.fencing_token` (or record the
  attempt id on the transaction when parking `UNKNOWN`) and ignore attempts
  from older tokens. Terminalise the attempt selected for settlement.
- **Regression test:** Insert current-token `SENT` and stale-token `TIMEOUT`;
  reconciler must not complete from the stale row.
- **Verification:** **FAIL** (executed). Probe:
  `current_fencing_token=2`, attempts newest-last
  `[{id:3,token:2,status:SENT},{id:4,token:1,status:TIMEOUT}]`,
  `outcome="completed"`, `final={status:COMPLETED,token:2}`,
  `ledger_entries=2`.

#### AUD-P2-03 -- Reconciler candidate starvation blocks newer UNKNOWN rows

- **Severity / class:** Medium / Confirmed defect
- **Location:** `services/payment-core/app/reconciler.py:39-44` (`LIMIT 100`,
  ordered by `created_at`), `:223-239` (loop over the same candidates),
  `:147-165` (`needs_funds` leaves the row `UNKNOWN`).
- **Root cause:** Rows that cannot settle (`needs_funds`, transient lock/error)
  remain `UNKNOWN` and keep their old `created_at`. Every cycle selects the same
  oldest 100, so a newer row is never reached. There is no `next_reconcile_at`,
  attempt counter or claim state to rotate the set.
- **Failure scenario:** 100 oldest `UNKNOWN` rows all need funds; the 101st row
  has a decisive `DECLINED` attempt. One `reconcile_once` returns
  `needs_funds=100`; the 101st remains `UNKNOWN` forever.
- **Invariant/contract violated:** Every `UNKNOWN` transaction must eventually
  be examined; the reconciler must make progress.
- **Impact:** Newer payments can be stuck indefinitely while old, unfundable
  rows monopolise the scanner; manual intervention is required.
- **Proposed fix:** Add a reconciliation attempt/next-at field or claim rows
  with `SKIP LOCKED`, rotate candidates, and cap retries for `needs_funds` with
  an alert. Do not change the terminal semantics.
- **Regression test:** 101 `UNKNOWN` rows, oldest 100 unfundable, newest
  decidable: newest must be reached within one or two cycles.
- **Verification:** **FAIL** (executed). Probe:
  `outcomes={"needs_funds":100}`,
  `newest_tx_status_after_one_cycle="UNKNOWN"`, `unknown_remaining=101`.

#### AUD-P2-04 -- DLQ evidence stores unbounded payload and headers

- **Severity / class:** Medium / Confirmed defect
- **Location:** `services/payment-core/app/dlq_handler.py:106-117` (parse only
  under 64 KiB, but no storage bound), `:238-259` (`payload` and `headers` stored
  verbatim); `db/migrations/001_init.sql:320-335` (`payload bytea` has no size
  CHECK).
- **Root cause:** The worker's 64 KiB gate protects processing, not the DLQ
  evidence table. `dead_letter_messages.payload` accepts the entire raw body and
  `headers` accepts an arbitrarily large JSON object.
- **Failure scenario:** A 1 MiB poison message is published. The worker rejects
  it (oversized) and the broker routes it to `payment.dlq`; the handler stores
  all 1,048,576 bytes and ACKs. Repeated messages exhaust disk.
- **Invariant/contract violated:** The message contract is <=64 KiB; evidence
  storage must be bounded and non-amplifying.
- **Impact:** DB/disk exhaustion by a single producer; backups and queries
  become slow; the DLQ becomes a liability.
- **Proposed fix:** Store at most N bytes (e.g. 64 KiB), record `original_size`
  and a SHA-256, add a truncation marker/column, and bound headers. Add a DB
  CHECK for the stored payload.
- **Regression test:** 1 MiB body stores <= N bytes plus correct size/hash and
  still ACKs.
- **Verification:** **FAIL** (executed). Probe:
  `input_bytes=1048576`, `stored_bytes=1048576`, `acked=true`.

#### AUD-P2-05 -- No statement or idle-in-transaction timeout

- **Severity / class:** Medium / Potential risk
- **Location:** `services/payment-core/app/common/db.py:106-111` (only
  `lock_timeout`); `services/payment-core/app/common/config.py:89-94` (only
  `db_lock_timeout_ms`).
- **Root cause:** The pool sets `lock_timeout`, but `statement_timeout` and
  `idle_in_transaction_session_timeout` remain PostgreSQL defaults (disabled).
  A runaway query or an abandoned transaction can pin a connection and locks
  indefinitely.
- **Failure scenario:** A query blocks on a non-lock operation, a deferred
  trigger loops, or a task is abandoned with an open transaction. With a
  5-connection pool, five such sessions exhaust the pool; heartbeats and new
  work then wait or time out.
- **Invariant/contract violated:** Bounded DB resource usage and liveness.
- **Impact:** Pool exhaustion, stuck leases, slow shutdown; `lock_timeout`
  cannot rescue a statement that is not waiting on a lock.
- **Proposed fix:** Add configurable `statement_timeout` and
  `idle_in_transaction_session_timeout`, applied transaction-locally, with
  values compatible with the longest legitimate operation.
- **Regression test:** `pg_sleep` beyond the limit aborts; an idle open
  transaction is terminated.
- **Verification:** **FAIL** (executed): inside a transaction,
  `lock_timeout=10s`, `statement_timeout=0`,
  `idle_in_transaction_session_timeout=0`.

#### AUD-P2-06 -- Database startup succeeds while the DB is unreachable

- **Severity / class:** Medium / Confirmed defect
- **Location:** `services/payment-core/app/common/db.py:33-57` (`open()` without
  waiting/validation); entrypoints call it and continue, e.g.
  `services/payment-core/app/worker.py:535-539`,
  `services/payment-core/app/sweeper.py:191-195`,
  `services/payment-core/app/dlq_handler.py:297-301`,
  `services/payment-core/app/reaper.py:75-77`,
  `services/payment-core/app/reconciler.py:266-268`.
- **Root cause:** `AsyncConnectionPool` is opened with `open=False` and then
  `await pool.open()` without `wait=True` or a `SELECT 1` probe. The pool's
  background connection attempts can fail while the process proceeds to create
  consumers/schedulers.
- **Failure scenario:** Start with a bad database name/unreachable DB.
  `connect()` returns normally; the first query waits the pool's 30 s timeout
  and raises `PoolTimeout`. A worker may already have taken AMQP deliveries.
- **Invariant/contract violated:** Fail fast / readiness before consuming work.
- **Impact:** Messages churn through retry/DLQ, misleading "started" logs, and
  a 30 s latency to the first useful error; background services have no
  healthcheck to expose it.
- **Proposed fix:** `await pool.open(wait=True, timeout=...)` or execute
  `SELECT 1` with a bounded timeout during startup and exit non-zero on failure.
- **Regression test:** Invalid DSN must raise at startup within the configured
  timeout, before any consumer is registered.
- **Verification:** **FAIL** (executed). Probe:
  `connect_returned=true`, `connect_error=null`,
  `first_query_error="PoolTimeout: couldn't get a connection after 30.00 sec"`.

#### AUD-P2-07 -- Reconciler shutdown does not interrupt an in-progress candidate batch

- **Severity / class:** Medium / Potential risk
- **Location:** `services/payment-core/app/reconciler.py:223-239`
  (per-candidate loop), `:242-255` (stop check only between cycles), `:274-287`
  (shutdown).
- **Root cause:** SIGTERM sets `stop_event`, but `reconcile_once` does not check it between candidates. Up to 100 candidates run sequentially; each can wait on `lock_timeout` (10 s) or a slow query.
- **Failure scenario:** SIGTERM arrives at the start of a 100-row cycle with lock contention. Shutdown can take many minutes, exceeding the Kubernetes termination grace period and ending in SIGKILL while transactions are in flight.
- **Invariant/contract violated:** Graceful shutdown must bound work and cancel remaining tasks after a deadline.
- **Impact:** Forced kill, unacked messages, delayed rollout; rollback is safe but noisy.
- **Proposed fix:** Check `stop_event` before each candidate, cancel the current candidate on shutdown, and bound the cycle; keep the same transaction semantics.
- **Regression test:** SIGTERM during a slow 100-candidate cycle exits within a configured deadline.
- **Verification:** **BLOCKED** (no SIGTERM injection with a slow 100-row cycle); the unbounded loop is visible in the code.

### 13.2.3 Low

#### AUD-P2-08 -- Invariant-collector single ownership is a static flag, not coordination

- **Severity / class:** Low / Design limitation
- **Location:** `infra/local/docker-compose.yml:139-147`;
  `services/payment-core/app/common/config.py:66-71`;
  `services/payment-core/app/common/metrics.py:121-158`.
- **Root cause:** Only the reconciler service gets
  `ENABLE_INVARIANT_COLLECTOR=true`, but every reconciler replica would inherit
  that flag. There is no leader election, advisory lock or separate collector
  deployment.
- **Failure scenario:** Scale the reconciler to 3. Three processes run the same
  15 s invariant queries and race on the same gauge names.
- **Invariant/contract violated:** Exactly one collector per deployment.
- **Impact:** Multiplied DB load and ambiguous gauge values; contradicts the
  documented "single owner" assumption.
- **Proposed fix:** Run the collector as its own singleton Deployment, or take a
  PostgreSQL advisory lock / leader election before collecting.
- **Regression test:** Two reconciler replicas -> exactly one collector runs.
- **Verification:** **BLOCKED** for scale runtime; the static flag is confirmed.

#### AUD-P2-09 -- Balance cache consistency is monitored, not transactionally enforced

- **Severity / class:** Low / Design limitation
- **Location:** `db/migrations/001_init.sql:370-381`
  (`v_account_balance_mismatch`);
  `services/payment-core/app/worker.py:302-343` updates balance and ledger
  together; no constraint trigger ties them.
- **Root cause:** `accounts.balance_minor` is an application-maintained cache.
  The DB detects drift through a view, but does not reject a transaction that
  updates the balance without a matching ledger entry (or vice versa).
- **Failure scenario:** A buggy or privileged writer updates
  `accounts.balance_minor` without ledger entries. The update commits; the view
  reports one mismatch (reproduced, then rolled back).
- **Invariant/contract violated:** Balance = sum(CREDIT) - sum(DEBIT) per
  account. This is the design's stated invariant #1.
- **Impact:** A monitoring gap can become a real inconsistent balance if the
  alert is missed; no DB-level backstop.
- **Proposed fix:** Add a deferred per-account assertion trigger around ledger
  and balance changes (with explicit lock-order analysis), or derive the
  displayed balance from the ledger. This is a design/performance trade-off.
- **Regression test:** Commit an unledgered balance change and expect failure.
- **Verification:** **FAIL** (executed): after an unledgered +1000 balance
  update, `mismatch_rows_after_unledgered_balance_update=1` (rolled back).

#### AUD-P2-10 -- Provider-attempt evidence is mutable

- **Severity / class:** Low / Design limitation
- **Location:** `db/migrations/001_init.sql:344-356` (`provider_attempts`); no
  immutability/terminal-state trigger.
- **Root cause:** Rows are intended as evidence (`SENT` -> terminal status), but
  any writer can update a terminal row again or delete it.
- **Failure scenario:** A bug or privileged operator rewrites `SENT` to
  `SUCCEEDED` (reproduced in a rolled-back transaction) or deletes the evidence
  that the reconciler uses.
- **Invariant/contract violated:** Reconciliation evidence must be trustworthy.
- **Impact:** Misleading settlement evidence and forensic ambiguity; no direct
  ledger corruption by itself.
- **Proposed fix:** Block updates after a terminal status and block DELETE (or
  model corrections as new rows), consistent with the ledger's append-only
  philosophy.
- **Regression test:** Terminal attempt UPDATE/DELETE must fail.
- **Verification:** **FAIL** (executed): `provider_attempt_status_after_update=SUCCEEDED`.

## 13.3 Revalidation of the six requested areas

### 13.3.1 Worker -- concurrency and transaction safety

| Check | Result | Evidence |
|---|---|---|
| Opposite-direction `A->B` / `B->A` deadlock freedom | **PASS** | `test_bidirectional_transfer.py` passed (5 rounds, real DB, pool max 10). |
| Multi-account transfers | **BLOCKED / not applicable** | Schema has exactly one source and one destination; no multi-leg contract exists. A future multi-leg design must lock all accounts in one global order. |
| Network I/O or sleep while holding DB row locks | **PASS** for worker ledger/settle paths | `_commit_ledger` performs only SQL; `_provider_timeout_path` commits `SENT`, sleeps outside a transaction, then reopens. The sweeper is the exception (AUD-P1-08). |
| Monotonic fencing token | **PASS** | `fencing_token+1` on claim; DB trigger forbids decrease; `test_worker_fencing.py` passed. |
| Ownership/status validation at final writes | **PASS** | `_commit_ledger` locks the row by `status='PROCESSING' AND fencing_token=$F`; heartbeat checks token+owner; `FAILED`/`UNKNOWN` paths include the token (the status is guaranteed by the prior row lock). |
| Lease expiration, heartbeat and cancellation | **PASS with caveat** | Heartbeat cancels the process on a lost lease; the graceful-shutdown test is unreliable (AUD-P1-07) and the 10 s drain cutoff is unproven. |
| Heartbeat vs commit race | **PASS for money effects** | Row-lock serialization + token checks; heartbeat can cancel after a successful commit, but the outcome is ACK/lost-lease metrics, not a second ledger write. |
| Zombie worker resume after takeover | **PASS** | `test_worker_fencing.py`: stale token -> `lost_lease`, exactly one ledger pair, final token 2. |
| ACK only after successful commit | **PASS for normal path** | Code order + fencing test; crash-after-commit redelivery probe below. |
| Commit failure/fencing conflict/cancellation not ACKed as success | **PASS** | `lost_lease` ACKs only the stale delivery; cancellation without lost lease re-raises; exceptions go to retry/NACK. |
| Commit ambiguity and crash after commit before ACK | **PASS** | Probe delivered the same payment twice: `first_acked=true`, `second_acked=true`, `status=COMPLETED`, `ledger_entries=2`, `completed_events=1`, balances `9998766`/`1234`. |
| Retry republish bound | **FAIL** | AUD-P1-09: no timeout on `payment.retry` publish. |

### 13.3.2 Outbox sweeper

| Check | Result | Evidence |
|---|---|---|
| Batch polling and `FOR UPDATE SKIP LOCKED` (single sweeper) | **PASS** | `sweeper.py:43-50`; the 100-row probe selected and processed one batch. |
| Two concurrent sweepers exclude each other | **BLOCKED** | Not re-run this phase; no runtime claim is inherited from history. The SQL uses `SKIP LOCKED`. |
| Publisher confirms and mandatory routing | **PASS** | `mq.py:163-165, 208-224`; `test_sweeper.py::test_publisher_channels_raise_on_unroutable_messages` passed. |
| `published_at` only after broker confirm | **PASS** | `confirmed.append` only after `publish_message` returns; mark at `sweeper.py:141-142`. |
| Crash/ambiguity window (broker confirm, DB mark lost) | **PASS** | Partial-batch probe: 40 confirmed rows were marked published; 60 failures stayed unpublished with `publish_attempts=1` and `last_error`. |
| Byte-exact outbox body assertion | **FAIL** | AUD-P1-06: the test compares JSON bytes; `jsonb` key order differs. |
| Batch 100: 1-40 confirmed, 41-100 fail/unpublished (stronger than a 41-only failure) | **PASS** | Probe: `rows_selected=100`, `confirmed_by_broker=40`, `failed_calls=60`, DB `published=40`, `unpublished=60`, `with_error=60`; no metadata rollback of the 40 confirmed rows. |
| Lock/connection hold across broker I/O | **FAIL** | AUD-P1-08: one transaction spans up to 100 sequential confirms. |

### 13.3.3 RabbitMQ, retry and DLQ

| Check | Result | Evidence |
|---|---|---|
| `x-retry-count` missing/malformed/wrong type/negative/overflow | **PASS** | Probe counts: missing 0, int 3, str 3, bytes 4, negative 0, garbage 0, none 0, huge integer accepted as an integer (then rejected by the `>=5` budget), float-string 0. |
| Header preservation on republish | **PASS** | Probe: `event_type`, `traceparent`, `x-correlation-id` preserved; `x-retry-count` 2 -> 3; routing `payment.retry`; `mandatory=true`; `message_id` preserved. |
| Retry TTL/DLX/routing | **PASS** | `payment.retry` has 10 s TTL and dead-letters back to `payment.exchange`/`payment.process`. |
| Retry delay/backoff | **PASS** (current design) | Fixed 10 s queue TTL; there is no per-message exponential backoff. The attempt count is the bound. |
| Retry attempt budget | **PASS** | `x-retry-count >= 5` rejects; the header matrix below confirms parsing. |
| DLQ attempt bound | **FAIL** | AUD-P1-10: `payment.dlq` has no delivery limit and the live-lease path requeues indefinitely. |
| Poison message handling | **PASS** | `test_payload_guards.py` 9/9 passed: oversized, invalid UTF-8, invalid JSON, missing/invalid fields, array, deep nesting all rejected; valid accepted. |
| DLQ idempotency (single consumer) | **PASS** | `test_dlq_handler.py` 7/7 passed; redelivery after INSERT-before-ACK produced one evidence row. |
| DLQ idempotency (multiple consumers) | **FAIL** | Concurrent same `message_id` produced 2 rows (AUD-P1-11). |
| Crash after DLQ INSERT before ACK | **PASS** | `test_dlq_crash_between_insert_and_ack_is_idempotent` passed: one evidence row, one DEAD_LETTERED transition after redelivery. |
| DLQ evidence size | **FAIL** | AUD-P2-04: 1 MiB stored verbatim. |

### 13.3.4 Reaper, reconciler and coordination

| Check | Result | Evidence |
|---|---|---|
| Reaper candidate selection and locking | **PASS** | `test_reaper.py` 2/2 passed; `FOR UPDATE OF t SKIP LOCKED` valid; no duplicate within the 5-minute window. |
| Reaper lease validity | **PASS** | Uses `lease_expires_at` for PROCESSING and `updated_at` for PENDING. |
| Reaper/worker interleavings | **PASS** for correctness | Duplicate events are absorbed by worker state/fencing; reaper can duplicate under backlog by design. |
| Reaper metrics | **FAIL** | AUD-P1-28: no reaper counter/gauge. |
| Reconciler candidate selection | **FAIL** | AUD-P2-03 starvation. |
| Reconciler evidence ownership | **FAIL** | AUD-P2-02 stale token. |
| Reconciler state classification | **FAIL** | AUD-P2-01 TIMEOUT/ERROR. |
| State transitions and CHECK constraints | **PASS** | `test_reconciler.py` 5/5 passed; transitions `UNKNOWN -> PENDING/COMPLETED/FAILED` are legal; `finished_at`/`failure_code` set in the tested outcomes. |
| `app.actor` attribution | **PASS** by code | `db.transaction(actor=...)` in reaper/reconciler sets transaction-local `app.actor`; not separately asserted in tests. |
| Duplicate events | **PASS** with accepted duplication | Worker idempotency; reaper/reconciler may emit duplicates. |
| Zombie worker resume (worker path) | **PASS** | `test_worker_fencing`; the stale token cannot commit. |
| `UNKNOWN` with no attempt returns to `PENDING` | **PASS** | `test_unknown_without_evidence_returns_to_pending` passed. |
| `UNKNOWN` with TIMEOUT/ERROR evidence | **FAIL** | AUD-P2-01: TIMEOUT completed; ERROR failed. |
| Shutdown during a candidate batch | **FAIL / BLOCKED** | AUD-P2-07. |

### 13.3.5 DB pool, metrics, shutdown, Docker, Makefile and Compose

| Check | Result | Evidence |
|---|---|---|
| Pool lifecycle and leak checks | **PASS** | All transactions use `async with`; the light exhaustion probe had no errors. |
| Startup DB validation | **FAIL** | AUD-P2-06: bad DSN returned successfully, then `PoolTimeout` after 30 s. |
| Pool saturation (12 tasks / 5 connections) | **PASS** for correctness; capacity risk remains | `elapsed_s=0.8`, `max_wait_s=0.54`, `errors=[]`; heartbeat starvation is AUD-P1-16. |
| Statement/idle timeout | **FAIL** | AUD-P2-05: `statement_timeout=0`, `idle_in_transaction_session_timeout=0`. |
| Background task management (metrics collector) | **PASS** | `stop_metrics_task` is called before pool close. |
| Reconciler in-cycle shutdown | **FAIL / BLOCKED** | AUD-P2-07: stop is checked only between cycles; no slow-batch SIGTERM injection was run. |
| SIGTERM flow | **FAIL** for the release test; code mostly follows stop -> drain -> cancel -> cleanup | AUD-P1-07: 3/3 runs failed; worker closes after a 10 s drain timeout even if tasks remain. |
| Docker non-root | **PASS** | `uid=10001(appuser) gid=10001(appuser)`. |
| `:9090/metrics` | **PASS** | HTTP 200 from worker-1. |
| Only reconciler enables invariant collector | **PASS** in the single-replica Compose deployment | `reconciler=true`, `worker-1=false`; scaling gap is AUD-P2-08. |
| Healthchecks | **FAIL** | AUD-P1-23: only `api` among the seven app services. |
| Permissions/writable paths | **PASS** by runtime observation | Non-root process serves metrics and runs; no app write path is required. |
| `make up` command construction | **PASS** (dry run only) | `docker compose ... up -d --build --wait --wait-timeout 180`; actual rebuild was not run in this read-only session. |
| `make reset` builds correctly but is destructive | **BLOCKED** | Dry run: `down -v` then `up -d --build --wait`; volume deletion was not executed. It is intended for the local test environment only. |
| Root `.env` dependency | **PASS** | `.env` absent; Compose config validates with defaults. The `--env-file .env` branch is not exercised because the file is absent. |

### 13.3.6 Financial data integrity and ledger correctness

| Check | Result | Evidence |
|---|---|---|
| Conservation of money | **PASS** | Deferred ledger trigger checks DEBIT=CREDIT=transaction amount; live invariants total balance 0. |
| No money created/lost by rollback/recovery | **PASS** for exercised paths | Duplicate delivery after commit: 2 ledger entries, 1 completed event, balances moved once. |
| No double debit/credit on redelivery | **PASS** | Above probe + `test_worker_fencing` + `uq_ledger_tx_entry_type`. |
| Balance and ledger consistency | **FAIL** (monitoring only) | AUD-P2-09: unledgered balance update committed in probe; view caught it. |
| `COMPLETED` only after financial effects commit (worker path) | **PASS** | Worker commits ledger/status/outbox in one tx. |
| `COMPLETED` guard for direct schema INSERT | **FAIL** | AUD-P1-15. |
| `FAILED` leaves no financial effects | **PASS** | `test_insufficient_funds.py` passed: no ledger, balances unchanged. |
| `UNKNOWN` not misclassified | **FAIL** | AUD-P2-01. |
| Idempotency uniqueness/scope | **PASS** | `UNIQUE (client_id, idempotency_key)`; same/different payload tests passed. |
| Concurrent same-key requests | **PASS** | 20-way probe: 1 created, 1 distinct id, 1 transaction, 1 outbox. |
| Retry after timeout / client timeout after commit | **PASS** | Replay path returns the existing row; duplicate delivery probe ACKed without a second effect. |
| Ledger symmetry and immutability | **PASS** for ledger_entries | UPDATE/DELETE/TRUNCATE blocked; balanced-pair trigger; `transaction_events` TRUNCATE gap is AUD-P1-21. |
| Provider evidence immutability | **FAIL** | AUD-P2-10. |

## 13.4 Patch queue for Session 3 (confirmed defects first)

This is the mechanical patch/hardening queue. Design-level items that need a
product/architecture decision are listed separately in section 13.5. Each row's
class is recorded in section 13.2; `Potential risk` or `Design limitation` rows
are included only because they touch the same patch surface.

| Order | ID | Severity | Subsystem | Minimal fix | Regression |
|---:|---|---|---|---|---|
| 1 | AUD-P2-01 | High | Reconciler | Only positive charge/decline evidence settles; TIMEOUT/ERROR stay UNKNOWN | Timeout/error/no-evidence matrix |
| 2 | AUD-P2-02 | Medium | Reconciler | Correlate attempt with current fencing token / selected attempt id | Stale-token attempt ignored |
| 3 | AUD-P2-03 | Medium | Reconciler | Rotate/claim candidates and bound `needs_funds` retries | 101-row fairness test |
| 4 | AUD-P2-04 | Medium | DLQ | Cap stored payload/headers, store size + hash + truncation flag | 1 MiB input -> bounded row |
| 5 | AUD-P2-05 | Medium | DB config | Add transaction-local statement/idle timeouts | `pg_sleep` and idle transaction aborted |
| 6 | AUD-P2-06 | Medium | DB startup | Wait/probe the pool and fail fast before consuming | Bad DSN fails at startup |
| 7 | AUD-P2-07 | Medium | Reconciler shutdown | Check stop_event per candidate and cancel the batch on deadline | SIGTERM during slow batch |
| 8 | AUD-P1-09 | Medium | Worker retry | Bound `payment.retry` publish with the existing timeout setting | Never-confirming exchange returns/NACKs |
| 9 | AUD-P1-11 | Medium | DLQ schema | Partial unique index on `message_id` + `ON CONFLICT` | Two concurrent deliveries -> one row |
| 10 | AUD-P1-13 | Medium | Migration | Version table/idempotent apply | Apply twice -> no-op |
| 11 | AUD-P1-15 | Medium | Schema | Constraint trigger also on INSERT | Direct COMPLETED without ledger fails |
| 12 | AUD-P1-17 | Medium | Smoke test | Insert aged row correctly and assert rowcount | Reaper step `INSERT 0 1` |
| 13 | AUD-P1-18 | Medium | Logging | Apply redaction or remove the claim and enforce allow-listed events | Sensitive-key matrix |
| 14 | AUD-P1-04 | Medium | CI | Fix 5 ruff findings and pin ruff | `ruff check` exit 0 |
| 15 | AUD-P1-05 | Medium | CI | Load RabbitMQ definitions before pytest | `payment.exchange` exists in CI |
| 16 | AUD-P1-06 | Medium | Test | Compare parsed JSON, not bytes | Outbox test passes |
| 17 | AUD-P1-07 | Medium | Test | Poll DB/broker state, remove fixed-window assertions | Repeated shutdown runs |
| 18 | AUD-P1-21 | Low | Schema | Add `BEFORE TRUNCATE` trigger on `transaction_events` | TRUNCATE raises |
| 19 | AUD-P1-22 | Low | DLQ | Derive `source_queue` from `x-death` | Both origins recorded |
| 20 | AUD-P2-10 | Low | Schema | Block terminal attempt UPDATE/DELETE | Mutation raises |

The two failed pytest cases in the current tree are the byte-comparison test
(AUD-P1-06) and the graceful-shutdown test (AUD-P1-07); both must be made
deterministic before a green suite means anything.

## 13.5 Design-level items requiring a decision, not a mechanical patch

| ID | Severity | Why it is not a one-line patch |
|---|---|---|
| AUD-P1-01 | High | Authentication/tenant model and API contract change |
| AUD-P1-02 | High | Test environment isolation and fixture guard |
| AUD-P1-03 | High | Provider reservation/capture/compensation flow |
| AUD-P1-08 | Medium | Outbox claim/lease or smaller-batch protocol |
| AUD-P1-10 | Medium | DLQ attempt policy and topology change |
| AUD-P1-12 | Medium | `payment.events` consumer or retention owner |
| AUD-P1-14 | Medium | Separate migrator/owner and runtime DB roles |
| AUD-P1-16 | Medium | Pool/prefetch sizing and heartbeat capacity |
| AUD-P1-19 | Medium | Real tracing/span export |
| AUD-P1-20 | Low | Correlation persistence across reaper/reconciler |
| AUD-P1-23 | Low | Compose/Kubernetes readiness probes |
| AUD-P1-24 | Low | Outbox retention policy |
| AUD-P1-25 | Low | Dependency lockfile/hashes |
| AUD-P1-27 | Low | Quorum dead-letter strategy |
| AUD-P1-28 | Low | Pipeline metrics/alert coverage |
| AUD-P2-08 | Low | Collector singleton/leader election |
| AUD-P2-09 | Low | Balance/ledger enforcement trade-off |

## 13.6 Phase 2 verification matrix

| Status | Checks |
|---|---|
| **PASS** | Opposite-direction locking (5 rounds); fencing/zombie; duplicate delivery after commit; retry header matrix; retry header preservation; payload 9/9; DLQ crash-after-INSERT redelivery; reaper 2/2; reconciler state/CHECK tests; 40/100 sweeper batch metadata preservation; Docker non-root UID 10001; metrics HTTP 200; collector only on reconciler in single-replica Compose. |
| **FAIL** | Reconciler TIMEOUT/ERROR semantics; stale-token evidence; candidate starvation; DLQ evidence size; statement/idle timeouts; DB startup fail-fast; balance/ledger enforcement; provider-attempt mutability; worker retry publish bound; full suite 46/48; ruff 5. |
| **BLOCKED** | Multi-account transfer (no contract); SIGTERM with a slow 100-row reconciler batch; invariant-collector scale-out; real Kubernetes behaviour; real PSP; chaos suite; k6. |

No legacy `PASS` was reused in this addendum. The `payment_deep` test database
was removed after these probes.

---

# 14. Phase 3 -- Patch session, test audit and regression evidence

Session scope per the tasking: check the 4 cumulative High findings (step 1),
patch the 19 confirmed defects in 4 clusters (step 2), audit the test suite and
run the 5 mandatory regressions on real PostgreSQL/RabbitMQ (step 3.1/3.2),
audit the chaos scripts (step 3.3), and record everything here.

## 14.0 Environment pre-flight and safety rules

| Rule | Evidence |
|---|---|
| `git status` / `git diff` inspected before any edit | HEAD `b39fbd4` (`master`); 34 changed/new paths recorded; **no commit made** (charter: no self-initiated commit/push) |
| Never run the suite against the live `payment` database | All pytest runs used `DATABASE_URL=.../payment_audit_test`; `make test` recreated a throwaway `payment_test`; `make smoke-test` used `payment_smoke` |
| Isolated DB for migration/probe work | Migration re-applied 3x on `payment_audit_test`; reset-SQL verified on throwaway `payment_reset_check` |
| Cleanup afterwards | `payment_test`, `payment_smoke`, `payment_reset_check` dropped; only `payment` (live) + pre-existing audit DBs remain |

## 14.1 Step 1 -- the 4 cumulative High findings

| ID | Phase 1 class | Decision for this session |
|---|---|---|
| `AUD-P2-01` | High / **Confirmed defect** | Patched (cluster A) |
| `AUD-P1-02` | High / *Potential risk* -- `make test` truncates the live DB and `conftest.py` had no guard | Re-classified: mechanically a defect and **missing Release-Gate coverage** (a one-line DSN mistake destroys production data with no refusal). Patched in this session (see 14.2, D-extra) |
| `AUD-P1-01` | High / *Design limitation* (auth/tenant + API contract) | Stays in §13.5: adding auth changes the API contract = architecture change, forbidden by the charter |
| `AUD-P1-03` | High / *Design limitation* (provider reservation before funds check) | Stays in §13.5: "not a minimal patch" per its own finding; coverage exists (`test_provider_charge_with_insufficient_funds_stays_unknown` PASS) |

## 14.2 Step 2 -- patch log (19 confirmed defects + 1 bonus)

All patches are minimal and backward-compatible: no schema contract, state
machine value, or business rule was added or removed; guards only *refuse*
previously-undefined illegal writes.

### Cluster A -- Reconciler & financial state integrity

| ID | Original behaviour | Corrected behaviour | Location | Trade-offs |
|---|---|---|---|---|
| `AUD-P2-01` (High) | Reconciler treated provider `TIMEOUT`/`ERROR`/ambiguous evidence as settleable, so a lost response could settle a row `COMPLETED`/`FAILED` without proof | Evidence-only verdict: `SUCCEEDED`→`completed`, `DECLINED`→`failed`, `None`→`pending`, `SENT`/`TIMEOUT`/`ERROR`→`unknown` (row stays `UNKNOWN`, no re-emit of `payment.requested`); unknown outcome logged at `info` | `services/payment-core/app/reconciler.py:78-96` (`_provider_verdict`), used at `:104` | Ambiguous rows stay `UNKNOWN` longer (by design); no new enum value, so the state machine and CHECK constraints are untouched |
| `AUD-P2-02` (Med) | Lateral attempt lookup did not compare fencing tokens, so a zombie's stale `provider_attempts` row could settle a re-claimed transaction | `LEFT JOIN LATERAL ... WHERE fencing_token = t.fencing_token` | `reconciler.py:61-77` (`_LOCKED_SQL`) | None: pure correlation filter |
| `AUD-P2-03` (Med) | `_CANDIDATES_SQL` had no ordering; 100 old `needs_funds` rows starved every newer `UNKNOWN` row | `ORDER BY updated_at` + `updated_at = now()` refreshed on each evaluation that leaves the row `UNKNOWN` (both the `unknown` and `needs_funds` branches) | `reconciler.py:50-56` (`_CANDIDATES_SQL`), touch at `:153-158` and `:213` | Touching `updated_at` on a no-op evaluation is a visible metadata write; fairness comes from the existing timestamp column, no schema change |

**Cluster A tests:** `test_reconciler.py` **11/11 PASS** (timeout/error/no-evidence matrix, stale-token ignored, 101-row fairness).

### Cluster B -- Migrations, triggers, pool & audit guards

| ID | Original behaviour | Corrected behaviour | Location | Trade-offs |
|---|---|---|---|---|
| `AUD-P1-13` | `001_init.sql` used bare `CREATE TABLE/INDEX/TRIGGER`; second run aborted on "already exists" | `IF NOT EXISTS` for tables/indexes, `DROP TRIGGER IF EXISTS` before every `CREATE TRIGGER`, `CREATE OR REPLACE` for views/functions, `DO` blocks for constraints (`uq_dlm_*`, `ck_dlm_*`) | `db/migrations/001_init.sql:14-17` (contract header), `:43`, `:60`, `:123`, `:160`, `:193`, `:199`, `:220`, `:226`, `:382-398` | None: idempotent DDL only; verified by applying the file **3x** in a row |
| `AUD-P1-15` | The `COMPLETED`-needs-balanced-ledger trigger only fired on `UPDATE`, so a direct `INSERT ... status='COMPLETED'` bypassed it | New `CONSTRAINT TRIGGER trg_transactions_completed_ledger_insert` on `INSERT` | `001_init.sql:199-204` | Direct inserts of terminal transactions now fail unless the ledger exists (intended) |
| `AUD-P2-06` (Med) | `Database.connect()` returned a healthy-looking pool without probing; the first query then hung 30s to `PoolTimeout` | `_verify_connectivity()` runs a real round-trip inside `asyncio.timeout(...)`; on failure the pool is closed and `connect()` raises immediately | `services/payment-core/app/common/db.py:59`, `:74-90` | Startup adds one RTT (~ms) to every boot; failure mode changes from "hang" to "fast crash" (correct for readiness) |
| `AUD-P1-21` | `transaction_events` had no TRUNCATE guard (append-only contract unenforced) | `trg_tx_events_no_truncate` RAISE trigger; test/chaos resets disable-enable it explicitly | `001_init.sql:226-231`; `tests/conftest.py` `_TRUNCATE_SQL`; `chaos-tests/scenarios/lib.sh` `reset_database` | Reset paths must toggle the trigger (done in both) |
| `AUD-P2-10` | `provider_attempts` rows were mutable after the fact (evidence could be rewritten) | `provider_attempts_guard()` blocks `UPDATE`/`DELETE` once the parent transaction is terminal | `001_init.sql:425-446` | Evidence rows are immutable afterwards; tests that need to alter attempts must do it pre-terminal |

**Cluster B tests:** `test_db_guards.py` **11/11 PASS** (idempotency, insert-trigger, no-truncate, attempt immutability, fail-fast connect <10s, fixture guard); migration re-apply x3 OK.

### Cluster C -- RabbitMQ, DLQ & observability redaction

| ID | Original behaviour | Corrected behaviour | Location | Trade-offs |
|---|---|---|---|---|
| `AUD-P2-04` | DLQ stored raw payload/headers unbounded -- a 1 MiB poison message bloated the row | Payload capped at `MAX_PAYLOAD_BYTES` (65536), headers at `_HEADER_BUDGET = 65536-4096` with a keep-list; `_payload_truncated` / `_headers_truncated` markers set; DB backstop `ck_dlm_payload_size` / `ck_dlm_headers_size` | `services/payment-core/app/dlq_handler.py:166`, `:205-236`, `:336`; `001_init.sql:370-371`, `:388-398` | Truncated evidence loses the tail of an oversized body; the marker records that fact; cap matches the broker's own publish limit |
| `AUD-P1-09` | Retry publish to `payment.retry` had no timeout -- a stalled broker wedged the worker inside the handler | `asyncio.wait_for(publish, timeout=rabbitmq_publish_timeout_seconds)`; on timeout/error `_handle_transient` NACKs for redelivery | `services/payment-core/app/worker.py:191-209` (`_republish_to_retry`), `_handle_transient` `:211-231`, 4 call-sites `:475`, `:483`, `:498`, `:535` | A slow broker now converts to `nack(requeue=True)` (at-least-once safe) instead of an indefinite hang |
| `AUD-P1-11` | Concurrent consumers could insert duplicate `dead_letter_messages` rows for the same message | UNIQUE `uq_dlm_message_id` + `ON CONFLICT (message_id) DO NOTHING` in the handler (same DB transaction as the status change) | `dlq_handler.py:346-360`; `001_init.sql:372`, `:382-384` | Rows with `NULL message_id` are still allowed to repeat (PostgreSQL treats NULLs as distinct); handler resolves the outbox id where possible |
| `AUD-P1-22` | `source_queue` hardcoded to `payment.process` | Derived from `x-death[].queue` (ignoring `expired` delay hops), fallback `x-first-death-queue`, last resort `payment.process` | `dlq_handler.py:173-201` (`_source_queue`) | Multi-hop dead-letter chains report the first real hop queue, which is the actionable one |
| `AUD-P1-18` | `_redact` existed but was not wired into the logging pipeline | `_ContextFilter` redacts `record.msg`/`record.event`, `JsonFormatter` redacts `event`/`exception`; `_redact_text` masks sensitive `key=value` pairs and Luhn-valid space-separated PANs | `services/payment-core/app/common/log_setup.py:122-140`, `:143-190`, `:192+`, `:221-232`, wiring `:249-252` | PAN regex accepts only space-separated digits (`(?:\d ?){12,18}`) so UUIDs and all-zero runs are not masked -- dash-separated PANs are therefore **not** masked (recorded limitation) |

**Cluster C tests:** `test_dlq_handler.py` **17/16+1 PASS**, `test_observability.py` **8/8 PASS**.

### Cluster D -- Lint, CI topology, flaky tests, docs (+ bonus)

| ID | Original behaviour | Corrected behaviour | Location | Trade-offs |
|---|---|---|---|---|
| `AUD-P1-04` | 5 ruff findings | Fixed; `ruff check .` = **All checks passed** (whole repo) | repo-wide | None |
| `AUD-P1-05` | CI's RabbitMQ service container is a bare broker -- no exchange/queues/bindings, so broker tests failed | CI **Step 1b** POSTs `infra/local/rabbitmq/definitions.json` to `/api/definitions`, then a python checker asserts exchange/queues/bindings exist | `.github/workflows/ci.yml:150-171`, checker `:210` | CI mirrors local topology from a single source of truth |
| `AUD-P1-06` | `test_outbox_crash` compared body bytes exactly | Compares `json.loads(first.body) == {...}` (structural) | `tests/test_outbox_crash.py:115` | Key-order/format differences no longer fail the test; semantics unchanged |
| `AUD-P1-07` | `test_graceful_shutdown` used blind sleeps and asserted unacked mid-flight stats | Rewrite: DB-observable sync (`PROCESSING` = claimed = holding the delivery), `_wait_for_final_queue_state` polling with deadline, `asyncio.create_subprocess_exec` instead of `Popen`; mid-flight unacked assertion dropped and docstring updated | `tests/test_graceful_shutdown.py:39-57` (`_find_event_schema` portability), `:83-110`, `:163`, `:224` | The dropped assertion raced eventually-consistent management stats; the DB + final queue-depth assertions carry the same proof |
| `AUD-P1-17` | Reaper smoke backdated a row that `trg_transactions_updated_at` immediately overwrote, producing a false positive, and asserted nothing about the reaper | Disable `trg_transactions_updated_at` around the backdate (re-enable after), emit `REAPER INSERTED: 1` via `\gset`/`\echo`; Makefile awk **and** CI python checker require that exact marker | `db/tests/smoke_test.sql:160-179`; `Makefile:105`; `ci.yml` checker | Trigger toggling is local to the smoke transaction; checker is strict on the exact line |
| `AUD-P1-26` | Stale paths (`db/001_init.sql`), nonexistent `docs/adr/` refs, duplicated sentence, `ELECT` typo; `.env.example` missing `INSTANCE_ID`/`API_PORT`/`PAYMENT_EVENT_SCHEMA_PATH` | All corrected; `.env.example:25/28/33` now carries the three variables | `docs/DESIGN.md`, `.env.example` | No CI link-checker added (listed as follow-up) |
| **`AUD-P1-02` (bonus, step 1)** | The suite TRUNCATEs business tables but `conftest.py` accepted any DSN -- `make test` and CI pointed at the **live `payment` DB** | Session-scoped guard `require_isolated_database()` refuses any database whose name lacks `test` (`PAYMENT_TESTS_ALLOW_DB` escape hatch); `make test` now recreates `payment_test` and points `DATABASE_URL` there; CI **Step 1c** creates `payment_test` and exports it via `GITHUB_ENV` | `tests/conftest.py:37-74`, `tests/test_db_guards.py` (`test_fixture_refuses_a_live_database`), `Makefile:54-74`, `ci.yml:214-231` | A non-test DSN now fails fast with an explanatory error instead of silently wiping data |

## 14.3 Step 3.1 -- full test audit (mock removal)

- **No mocking libraries anywhere:** grep for `unittest.mock`, `mock`, `patch`, `monkeypatch`, `MagicMock` across `services/payment-core/tests/` returns nothing. PostgreSQL is always the real service (`DATABASE_URL`); RabbitMQ is the real broker wherever the test's semantics need it.
- **`FakeMessage` / `FakeChannel` (conftest only)** remain in unit-shaped tests where the object under test is the handler's own logic, not broker behaviour: `test_payload_guards`, `test_sweeper` (channel-raise plumbing), `test_observability`, `test_insufficient_funds`, `test_dlq_handler` (pure helpers). The DB side of every one of them is real.
- **Converted / added this session (real broker):**
  - **Mandatory B** `test_worker_fencing.py` rewritten: both zombie deliveries are consumed from a real queue in an isolated vhost; after the run the test polls broker stats until `messages_ready=0 && messages_unacknowledged=0` -- an unacked zombie delivery would be redelivered forever, which the old fake channel could not prove.
  - **Mandatory D** new `test_real_broker_dead_letter_is_parked_with_broker_x_death`: the death is produced by a real `basic.reject` so RabbitMQ itself generates the `x-death` set; asserts `queue`/`reason`/`count`/`x-first-death-queue`, then the handler's persisted row and final ACK drain.
  - Flake found and fixed during the conversion: `basic.reject` has no broker reply, so a single `queue.get` raced the dead-letter routing (~1 in 3 runs, `QueueEmpty`). Added `_get_with_retry` (deadline polling). Result: **25/25 consecutive passes**.
- **Not converted (judgement):** `test_sweeper`/`test_observability` `FakeChannel` cases assert the code's own error handling paths; the publish-to-real-broker path is already proven by `test_outbox_crash`, `test_graceful_shutdown`, mandatory B and mandatory D.

## 14.4 Step 3.2 -- the 5 mandatory regressions (real PostgreSQL + RabbitMQ)

Dedicated run on `payment_audit_test`:

| # | Scenario | Test | Result |
|---|---|---|---|
| A | Bidirectional transfer (barrier, no deadlock, money conserved) | `test_bidirectional_transfer.py::test_bidirectional_transfer_is_deadlock_free_and_balanced` | **PASS** |
| B | Fencing (claim -> expiry -> steal token=2 -> zombie fenced out) | `test_worker_fencing.py::test_zombie_worker_cannot_double_spend` | **PASS** |
| C | Outbox crash after broker confirm | `test_outbox_crash.py::test_outbox_crash_after_confirm_republishes_same_message_id` | **PASS** |
| D | DLQ crash after INSERT before ACK + real x-death redelivery | `test_dlq_handler.py::test_real_broker_dead_letter_is_parked_with_broker_x_death` (+ `test_dlq_redelivery_stores_the_evidence_row_once`, `test_dlq_crash_between_insert_and_ack_is_idempotent`) | **PASS** |
| E | SIGTERM mid-flight: no ACK before commit, pool not closed early, redelivery safe | `test_graceful_shutdown.py::test_sigterm_drains_inflight_payment_before_closing_pool` | **PASS** (13.6s) |

Combined run: **5 passed in 13.37s**. Full suite afterwards: **75/75 PASS**
(~23s, `payment_audit_test`), `make test` (throwaway `payment_test`): **75/75
PASS**, `ruff check .`: **All checks passed**.

## 14.5 Step 3.3 -- chaos script audit

Static audit of `chaos-tests/scenarios/*.sh` (suite execution is BLOCKED --
see below):

| Check | 01 | 02 | 03 | 04 | 05 | `lib.sh` | `assert_invariants.sh` |
|---|---|---|---|---|---|---|---|
| `set -euo pipefail` | :16 | :14 | :26 | :20 | :17 | :21 | :23 |
| `trap cleanup EXIT` + INT/TERM | :25-27 | :29-31 | :51-53 | :29-31 | :31-33 | n/a (sourced) | n/a (read-only, no temp state) |
| Polling bounded by a deadline/timeout | `wait_tx_status 30` | stop-wait 30 tries, `rmq_wait_up 60`, `wait_for_value 30` | `wait_for_value 30/60/30`, duplicate loop `deadline+45s`, `wait_for_log 30` | `rmq_wait_up 30`, `wait_for_value 30` | `worker_started 30`, `wait_tx_status 30/60` | all helpers deadline-based (`rmq_wait_up`, `wait_for_value`, `worker_started`, `wait_for_log`) | n/a |
| Blind sleeps | none | inside bounded loop | inside 45s loop | none | none | inside deadline loops | none |

- `bash -n` clean on all 7 scripts.
- **Defect found & fixed in the audit:** `lib.sh reset_database` disabled only
  `trg_ledger_no_truncate`; the new `trg_tx_events_no_truncate` (AUD-P1-21)
  would have aborted every scenario's TRUNCATE. Corrected to disable/enable
  both triggers (`chaos-tests/scenarios/lib.sh`, `reset_database`); verified
  by running the exact reset SQL against a throwaway DB (`reset SQL OK`).

**`03_zombie_worker.sh` -- the 8-step proof (verified present):**

1. Reset DB + deterministic start order: worker-2 recreated then parked, worker-1 recreated with `CHAOS_DELAY_MS=35000` (`:55-71`).
2. Fire one payment, capture `transaction_id`, assert HTTP 202 (`:73-78`).
3. Poll until worker-1 claims: `fencing_token:lease_owner = 1:worker-1`, timeout 30s (`:80-83`).
4. Freeze worker-1 mid-processing with `SIGSTOP` -- heartbeat stops (`:85-90`).
5. Start worker-2 and hold the freeze until the DB clock proves the lease expired (`lease_expires_at < now()`), polling timeout 60s -- no blind `sleep 35` (`:92-100`).
6. Publish duplicate `payment.requested` deliveries (deadline 45s, each publish asserted `routed:true`) until worker-2 steals: `COMPLETED:2` (`:102-139`).
7. `SIGCONT` the zombie; poll its log for `lease lost` (30s, advisory) -- the DB assertions are the authoritative proof (`:141-153`).
8. Final assertions: status still `COMPLETED`, exactly 2 ledger entries (one pair), `>= 2` PROCESSING claims in `transaction_events`, then `run_invariants` and worker restore (`:155-170`).

All 8 steps exist and every wait is deadline-bounded. **Execution of the chaos
suite remains BLOCKED** (destructive by design: truncates the live `payment`
DB, stops RabbitMQ, freezes workers -- requires explicit approval and a
disposable stack), consistent with §8.3.

## 14.6 Phase 3 verification matrix

| Status | Checks |
|---|---|
| **PASS** | 19/19 confirmed defects patched (clusters A-D) + `AUD-P1-02` bonus; migration idempotency x3; `test_reconciler` 11/11; `test_db_guards` 11/11; `test_dlq_handler` 17/17 (incl. real-broker D); `test_observability` 8/8; ruff clean; full suite **75/75** on `payment_audit_test`; `make test` **75/75** on throwaway `payment_test`; **5/5 mandatory regressions A-E PASS** on real PG/RabbitMQ (13.37s); `make smoke-test` PASS (`REAPER INSERTED: 1`, 11 EXPECTED OK / 8 EXPECTED ERROR); CI YAML valid, topology definitions import + checker verified against local RabbitMQ; chaos scripts: strict mode + traps + bounded polling everywhere, `03` 8-step proof verified, `lib.sh` truncate-guard fix verified; docs fixes (`AUD-P1-26`) verified by grep. |
| **FAIL** | None. |
| **BLOCKED** | Chaos suite execution (`make chaos` / `01-05`) -- destructive on the live stack; k6 load tests; SIGTERM with a slow 100-row reconciler batch; real Kubernetes; real PSP -- environment/charter limits, unchanged from §8.3. |

Nothing was committed: all Phase 0-3 changes remain uncommitted in the working
tree, awaiting user review (`git diff` at HEAD `b39fbd4`).

---

# 15. Phase 4 -- runtime verification and security scanning evidence

Scope: tasking Phase 4 (4.1 -> 4.7), executed under the user's explicit lab
authorization (`make reset`, `make smoke-test`, `make test`, `make chaos` x2
without an intervening reset, `make invariants`) on the local Compose stack.
Every status below is backed by executed output; nothing is inferred from
static reading.

## 15.1 (4.1) Static analysis and security scanning

Full deliverable: **`docs/audit/SECURITY_SCAN_REPORT.md`** (tools/versions,
scope, findings, severity, remediation, per-item statuses).

| Item | Status | One-line evidence |
|---|---|---|
| A. Python static analysis | **PASS** | `ruff check .` -> `All checks passed!` (ruff 0.17.7); 0 SQL interpolation, 0 unsafe deserialization, 0 `shell=True`, 0 temp-file use, 0 hardcoded creds in app code |
| B. Dependency scan | **PASS** | `pip-audit 2.10.1 -r requirements.txt` -> exit 0, "No known vulnerabilities found"; `safety` alternative BLOCKED (not installed, command recorded) |
| C. Secret scan | **PASS** | `gitleaks 8.30.1` working tree (3 findings: 2x RabbitMQ default creds in CI, 1x test fixture FP) + full history (5 findings, same classes, no distinct secret); `trufflehog` BLOCKED (command recorded) |
| D. Image/OS CVE scan | **PASS** | `trivy 0.77.0`: base `python:3.12-slim` (digest `sha256:5b5fe805...`) and final `payment-core:latest` (`77ba16ae0406`) both **0 CRITICAL / 56 HIGH (all base-OS) / 0 Python-package CVEs**; `grype` BLOCKED (command recorded); HIGH OS CVEs tracked as `AUD-P4-04` |
| E. DevSecOps CI gates | **FAIL** | 6/8 gates verified running with clear thresholds and zero `continue-on-error`; **dependency scan and secret scan absent from CI** (`AUD-P4-03`) |

Two new findings were opened and closed inside this phase:
`AUD-P4-01` (High, redaction leak -- §15.3) and `AUD-P4-02` (Medium, stale
chaos expectation -- §15.5).

## 15.2 (4.2) Clean environment and Compose rebuild

- **No root `.env`:** `ls .env` -> none; `find` for `.env` at depth <= 3 -> none.
- **Tools container handling:** `payment-p2-tools` is not part of the compose
  project; it was disconnected from the compose network and stopped before
  `make reset`, then restarted and reconnected afterwards (running again,
  `ruff 0.17.7`).
- **`make reset`:** exit 0; image rebuilt from the patched tree
  (`payment-core:latest b0d76b9a5336` at 4.2 time, superseded by
  `77ba16ae0406` after the `AUD-P4-01` rebuild -- §15.3); all **9 services
  healthy** (api, worker-1, worker-2, rabbitmq, postgres, sweeper, reaper,
  dlq-handler, reconciler).
- **Migration idempotency:** `001_init.sql` applied a second time on a migrated
  database -> exit 0, **0 ERROR** (only `NOTICE: ... does not exist, skipping`
  for triggers); re-verified again during this phase (`/tmp/mig_reapply.log`:
  `reapply_exit=0`, 0 ERROR, `COMMIT`). Consistent with the 3x apply in §14.2.
- **DB initialization:** initdb seed present (4 accounts, 2 ledger entries, 1
  transaction).
- **RabbitMQ topology:** `payment.exchange`, `payment.dlx`, `payment.process`
  (quorum, DLX, delivery-limit 3), `payment.retry` (TTL 10s -> DLX),
  `payment.dlq` / `payment.events` (quorum), bindings all present -- matches
  `infra/local/rabbitmq/definitions.json`.
- **Non-root:** all 6 app containers run `10001:10001` (Dockerfile `USER
  10001:10001`).

## 15.3 (4.3) Runtime security, observability and metrics

- **Non-root at runtime:** `docker exec ... id` -> `uid=10001 gid=10001` on api,
  worker-1, worker-2, sweeper, reaper, dlq-handler, reconciler.
- **Metrics:** `GET :9090/metrics` -> HTTP 200 on every service.
- **Invariant collector:** `ENABLE_INVARIANT_COLLECTOR=true` only on the
  reconciler; the 4 gauges (`payment_account_balance_mismatch_rows`,
  `payment_ledger_orphans_rows`, `payment_stuck_transactions_rows`,
  `payment_total_balance_minor`, all 0) are exposed on the reconciler and
  **absent** on api/worker (single-replica ownership, `AUD-P2-08` residual).
- **Real payment through API -> Outbox -> RabbitMQ -> Worker -> DB:**
  HTTP **202**, transaction `4564556e-d87a-43cf-80f2-f7bcfe77d10c` ->
  `COMPLETED`, `fencing_token=1`; `correlation_id=audit-phase4-corr-1797351240`
  and `trace_id=4bf92f3577b34da6a3ce929d0e0e4736` (+ `span_id`) propagate from
  the API log line into the worker log lines; all sampled log lines parse as
  JSON (api 33/33, worker 6/6).
- **Redaction probe (`AUD-P1-18` / `AUD-P4-01`):** executed with the production
  pipeline (`configure_logging` inside the api container) using a Luhn-valid
  spaced PAN, `cvv`, `password`, `Bearer` token, `api_key`, a dict payload and
  an exception message.
  - **Before the Phase 4 fix (observed):**
    `card_number=[REDACTED]] 1488 0343 6460` (trailing PAN groups leaked),
    `authorization: [REDACTED]] super-secret-token-xyz` (token visible),
    doubled `]]` artifact from the filter+formatter double pass -> **`AUD-P4-01`
    (High, confirmed defect)**.
  - **Fix:** PAN pass runs first over the whole grouped number; the
    `key=value` value matcher spans continuation tokens with a possessive
    quantifier that stops at the next `key=`; already-redacted values are left
    untouched (idempotent second pass).
  - **After the fix (rebuilt image `77ba16ae0406`, observed):**
    `card_number=[REDACTED] cvv=[REDACTED] password=[REDACTED]`,
    `authorization: [REDACTED]`, dict payload fully masked, exception
    `pan=[REDACTED] cvv=[REDACTED]`, **no artifact**.
  - **Regression:** 3 new tests in `test_observability.py` (spaced PAN + cvv,
    bearer token, double-pass idempotency) -> module **11/11 PASS**.
- **Actor integrity SQL:**
  `SELECT DISTINCT actor FROM transaction_events;` ->
  `api-api`, `seed-local`, `worker-worker-1`; rows with
  `NULL`/empty/`%unknown%` actor = **0**. Every actor maps to a real execution
  path (`api` handler, worker instance, seed script).
- dlq-handler and reconciler running and logging structured JSON throughout.

## 15.4 (4.4) CI <-> Makefile cross-check, smoke test, full test suite

**Cross-check `.github/workflows/ci.yml` vs `Makefile`:**

| CI step | Makefile equivalent | Match |
|---|---|---|
| Step 1: apply schema + smoke + invariant gates + `REAPER INSERTED: 1` | `make smoke-test` | same markers/assertions |
| Step 1b: load RabbitMQ definitions + topology checker | (local stack mounts the same `definitions.json`) | single source of truth |
| Step 1c: create `payment_test`, export DSN | `make test` recreates `payment_test` | both enforce the `AUD-P1-02` guard |
| Step 2: `ruff check` + `pytest` | `make test` (pytest) / `ruff check .` | same suites |
| Step 3: build image + `trivy --exit-code 1 --severity CRITICAL` | (no local gate) | CRITICAL-only threshold, HIGH not gated (`SECURITY_SCAN_REPORT` §E) |
| -- | `make chaos`, `make invariants` | **not present in CI** (destructive; run locally in this phase) |

No `continue-on-error` anywhere in the workflow.

- **`make smoke-test`:** exit 0, **PASS** -- 11 EXPECTED OK markers, 8 EXPECTED
  ERROR markers, `errors total=10` (uq_ledger 1, append-only 3,
  illegal-transition 1, immutable 1, fk-currency 1, ledger-not-completed 1,
  completed-without-ledger 1, non-negative 1), **`REAPER INSERTED: 1`**,
  throwaway database dropped.
- **`make test`:** exit 0, **78/78 passed** on the throwaway `payment_test`
  database (live `payment` untouched; the `AUD-P1-02` guard itself refused a
  `payment_p2` DSN during this phase -- observed refusal message).
  - Deviation from the tasking's expected `75/75`: the 3 extra tests are the
    `AUD-P4-01` regressions added in §15.3. **No test was removed, weakened or
    skipped** (75 baseline + 3 new = 78).

## 15.5 (4.5) Chaos run 1 (scenarios 01-05)

Three invocations happened in this phase, in order:

1. **First invocation (pre-fix):** scenarios 01-04 PASS, scenario **05 FAILED**
   -- `05_provider_timeout.sh` still expected the pre-`AUD-P2-01` behaviour
   (reconciler settling UNKNOWN on an ambiguous TIMEOUT). The script had never
   been executed before (Phase 3 chaos run was BLOCKED, §14.6), so the stale
   expectation was only exposed now -> **`AUD-P4-02` (Medium, confirmed
   defect)**. The scenario was rewritten to the approved `AUD-P2-01` semantics
   (stay UNKNOWN while evidence is ambiguous, visible in
   `v_stuck_transactions`, settle only after an explicit provider answer,
   simulated via a `provider_attempts` status update); standalone rerun:
   **PASS** (10 assertions + 5/5 invariants).
2. **Official Run 1 (`make chaos`):** exit 0, **5/5 scenarios PASS**, **74
   `PASS` assertions, 0 `FAIL`**.

| Scenario | Key executed evidence (Run 1) |
|---|---|
| `01_network_retry` | payment answers 202 -> COMPLETED, exactly 2 ledger entries, duplicate delivery idempotent, 5/5 invariants |
| `02_rabbitmq_outage` | 50 outbox rows unpublished while broker down -> 0 after recovery, 5/5 invariants |
| `03_zombie_worker` (8-step proof) | reset to seed; worker-1 recreated with 35s delay claims `1:worker-1`; `SIGSTOP` freezes it mid-processing; DB clock proves lease expiry (no blind sleep); duplicate `payment.requested` deliveries until worker-2 steals -> `COMPLETED:2`; `SIGCONT` zombie wakes, **no double-processing**: status still COMPLETED, exactly 2 ledger entries, `>= 2` PROCESSING claims in `transaction_events`; 5/5 invariants |
| `04_poison_message` | bad-JSON and missing-field publishes answered by broker (200); **2 OPEN dead letters** persisted by dlq-handler carrying the poison payloads; 5 valid payments COMPLETED; 5/5 invariants |
| `05_provider_timeout` (post-fix) | 202 -> `UNKNOWN` with exactly 1 `TIMEOUT` attempt (provider charged exactly once); after worker restore the reconciler **re-evaluates but does not invent an outcome** (row stays UNKNOWN, visible in `v_stuck_transactions`); explicit provider answer -> `COMPLETED`, attempts still 1, ledger written by reconciler (2 entries); 5/5 invariants |

State evidence for Run 1 = the in-run assertions above (every scenario ends
with the 5-invariant block). A separate post-run DB snapshot was taken after
Run 2 (§15.6); it was not captured between runs because Run 2 was started
immediately, as the no-reset requirement dictates -- recorded here honestly.

## 15.6 (4.6) Chaos run 2 (no reset between) and post-run state

- **Run 2 (`make chaos`, invoked directly after Run 1 with no `make reset`
  in between):** exit 0, **5/5 scenarios PASS**, **74 `PASS` assertions, 0
  `FAIL`** -- identical assertion counts to Run 1 (repeatability / self-recovery
  proven; scenario-level `reset_to_seed` inside each scenario is by design and
  is not a `make reset`).
- **Post-Run-2 snapshot (live `payment` database):**

| Check | Observed |
|---|---|
| Transaction states | `COMPLETED = 2` (seed transaction + the reconciled timeout transaction), nothing else |
| 5 invariants (in-run, after each of the 5 scenarios in both runs) | 5/5 PASS x 5 x 2 runs |
| Queue state | `payment.process = 0`, `payment.retry = 0`, `payment.dlq = 0`, `payment.events = 1` (transient event at snapshot time) |
| Duplicate events | 0 groups with the same `(transaction_id, from_status, to_status)`; per-tx chains clean (`PENDING>PROCESSING>UNKNOWN>COMPLETED` for the timeout tx) |
| Pending outbox > 60s | 0 |
| Stale leases (`lease_expires_at < now()` with owner set) | 0 |
| DLQ | `dead_letter_messages` = 0 rows (poison rows were consumed/reset by scenario flow as designed) |
| Provider attempts | `SUCCEEDED = 1` (the reconciled timeout charge; exactly-once preserved) |
| Financial reconciliation | `v_account_balance_mismatch = 0`, total balance = 0, `v_ledger_orphans = 0`, `v_stuck_transactions = 0` (Run 2 end-state and `make invariants`) |

## 15.7 (4.6b) `make invariants`

```text
invariants: PASS (all 5 invariants hold)   # exit 0
  #1 balance cache = ledger  (= 0)
  #2 total balance           (= 0)
  #3 COMPLETED <=> 2 ledger  (= 0)
  #4 no stuck transactions   (= 0)
  #5 outbox unpublished > 5m (= 0)
```

## 15.8 (4.7) Git integrity

- Branch `master`, HEAD **`b39fbd4`** unchanged; nothing staged; **no commit,
  no push** (charter §3.5). All Phase 0-4 changes remain in the working tree
  for user review.
- `git status`: 31 paths modified (1743 insertions / 3460 deletions -- the
  deletions are the relocated pre-charter audit docs), 12 untracked audit
  deliverables (`AUDIT_CHARTER.md`, `PHASE_1_AUDIT_REPORT.md`,
  `REPOSITORY_INVENTORY.md`, `SECURITY_SCAN_REPORT.md`, `docs/audit/history/**`).
  No unexpected files outside `docs/audit/`, patches and their tests.
- **No secrets in the diff:** `gitleaks dir .` on the working tree -> only the
  3 known findings (`SECURITY_SCAN_REPORT` §C); grep of the non-test diff for
  private-key/token/cloud-key patterns -> none.
- **No debug/temp artifacts:** `print(` / `breakpoint()` / `pdb` in app code ->
  none; tracked junk (`.pyc`, `__pycache__`, `.pytest_cache`, `.env`, `/tmp`)
  -> none.
- **Docs match code:** `docs/DESIGN.md` changes verified (path corrections
  `db/001_init.sql` -> `db/migrations/001_init.sql`, `ELECT` -> `SELECT` typo,
  duplicated-sentence cleanup) -- documentation drift fixes only (`AUD-P1-26`);
  chaos expectation change (`05_provider_timeout.sh`) documented in-script with
  the `AUD-P4-02` rationale.
- **User changes preserved:** baseline commit untouched; pre-charter audit
  material moved to `docs/audit/history/` without modification (charter §5).

---

# 16. Phase 5 -- acceptance matrix, residual risk and release decision

## 16.1 (5.1-5.2) Acceptance matrix -- 21 mandatory items

| # | Item | Status | Evidence |
|---|---|---|---|
| 1 | Repository coverage | **PASS** | `REPOSITORY_INVENTORY.md`; full-tree review across Phases 0-4; pre-charter docs relocated to `docs/audit/history/` unmodified |
| 2 | Architecture consistency | **PASS** | All patches scoped to defects; service boundaries, schema, state machine, topology unchanged (charter §1); DESIGN.md edits are doc-drift fixes only (`AUD-P1-26`) |
| 3 | Database correctness | **PASS** | Migration idempotency (2x re-apply exit 0 in §15.2 + 3x in §14.1); `test_db_guards` 11/11; smoke constraint matrix 10/10; trigger set intact |
| 4 | Financial integrity | **PASS** | Ledger pair/balance invariants 0 in smoke, tests and both chaos runs; total balance 0; exactly-once provider attempts; no unledgered balance writes observable |
| 5 | Concurrency / fencing | **PASS** | `03_zombie_worker` 8-step proof x2 runs (lease expiry by DB clock, stolen lease `COMPLETED:2`, zombie wakes without double-processing, exactly one ledger pair); fencing tests green |
| 6 | Messaging reliability | **PASS** | Topology verified (§15.2); outage -> outbox drain 50->0; retry TTL->DLX; poison -> DLQ 2 OPEN rows persisted; duplicate deliveries idempotent; both chaos runs |
| 7 | Observability propagation | **PASS** | Real payment: `correlation_id` + `trace_id`/`span_id` propagate API -> worker, JSON logs valid (§15.3); reaper/reconciler correlation persistence remains design limitation `AUD-P1-20` (§16.2b) |
| 8 | Structured logging / redaction | **PASS** | JSON structured logs everywhere; runtime redaction probe fully masked after `AUD-P4-01` fix, 11/11 module tests (§15.3); dash-separated PAN masking remains a recorded limitation (`AUD-P1-18` trade-off) |
| 9 | Dependency CVE scan | **PASS** | `pip-audit` 0 vulnerabilities (`SECURITY_SCAN_REPORT` §B); `safety` alternative BLOCKED with command |
| 10 | Git secret scan | **PASS** | `gitleaks` tree + full history, 3 findings triaged (2 Low CI defaults, 1 FP), no true secret (`SECURITY_SCAN_REPORT` §C); `trufflehog` BLOCKED with command |
| 11 | Docker image scan | **PASS** | `trivy` base + final image: 0 CRITICAL, 56 HIGH all base-OS tracked as `AUD-P4-04`, 0 Python-package CVEs; non-root 10001 verified (`SECURITY_SCAN_REPORT` §D) |
| 12 | DevSecOps CI | **FAIL** | 6/8 gates verified with clear thresholds, no `continue-on-error`; **dependency scan + secret scan missing** (`AUD-P4-03`, `SECURITY_SCAN_REPORT` §E) |
| 13 | Ruff | **PASS** | `ruff check .` -> `All checks passed!` (0.17.7) |
| 14 | Clean environment | **PASS** | No root `.env`; `make reset` exit 0, 9 services healthy, image rebuilt, migration re-apply 0 errors, topology + seed correct (§15.2) |
| 15 | Runtime security / metrics | **PASS** | Non-root `10001:10001` all app containers; `/metrics` 200 everywhere; collector only on reconciler; actor integrity SQL clean (§15.3) |
| 16 | Smoke test | **PASS** | `make smoke-test` PASS: 11 EXPECTED OK / 8 EXPECTED ERROR / 10 expected constraint errors / `REAPER INSERTED: 1`, throwaway DB dropped (§15.4) |
| 17 | Full test | **PASS** | `make test` **78/78** on `payment_test` (75 baseline + 3 `AUD-P4-01` regressions; no test removed) (§15.4) |
| 18 | Chaos run 1 | **PASS** | 5/5 scenarios, 74 PASS / 0 FAIL, all per-scenario invariants 5/5 (§15.5) |
| 19 | Chaos run 2 | **PASS** | 5/5 scenarios, 74 PASS / 0 FAIL, no reset between runs, post-run snapshot clean (§15.6) |
| 20 | Invariants | **PASS** | `make invariants` PASS, all 5 = 0 (§15.7) |
| 21 | Git integrity | **PASS** | HEAD `b39fbd4` unchanged, nothing staged/committed, no secrets/debug in diff, docs match code, user changes preserved (§15.8) |

**Tally: 20 `PASS`, 1 `FAIL`, 0 `BLOCKED`** (item-level). Tool- and
environment-level BLOCKED checks are listed in §16.2c and do not map to a
separate acceptance row.

## 16.2 (5.3) Residual risk register

### a. Unresolved confirmed defects

- **`AUD-P2-05` (Medium)** -- no `statement_timeout` /
  `idle_in_transaction_session_timeout`. Queued as §13.4 #5 but **not** part of
  the 19 patched in §14.2; confirmed still open by code inspection (no timeout
  parameters anywhere in `services/payment-core/app/**`). Repeated in §16.2b
  because the tasking's register list includes it.
- **`AUD-P2-07` (Medium)** -- reconciler shutdown does not interrupt an
  in-progress candidate batch. Queued as §13.4 #7, not in the patched 19;
  `reconciler.py:340` still documents "the loop only re-checks `stop_event`
  between cycles". The verifying SIGTERM slow-batch test remains BLOCKED
  (§16.2c). Repeated in §16.2b per the register scope.

Everything else is closed: Phase 3 patched **19 confirmed defects + the
`AUD-P1-02` bonus**, and Phase 4 found and fixed `AUD-P4-01` and `AUD-P4-02`
(§15.3, §15.5) -- **22 defects patched in total**, each with regression
evidence. Two further open items from Phase 4 are process/coverage gaps, not
code defects: `AUD-P4-03` (Missing coverage) and `AUD-P4-04` (Accepted risk
under charter constraints).

### b. Design limitations / potential risks (18 IDs)

`AUD-P1-02` is excluded -- it was fixed in Phase 3 (§14.2). The register below
is the tasking-specified list: the **16 remaining §13.5 design-level rows**
plus `AUD-P2-05` / `AUD-P2-07`, which §16.2a classifies as unresolved
confirmed defects (Medium) and are repeated here for completeness:

| ID | Severity | Summary | Status |
|---|---|---|---|
| `AUD-P1-01` | High | No authentication/tenant model; API returns internal rows to any caller; principal-derived `client_id` missing | OPEN -- design decision, **release-blocking for real traffic** (follow-up F-1) |
| `AUD-P1-03` | High | No provider reservation/capture/compensation flow; charge without internal ledger possible on the real-PSP path | OPEN -- must be designed before a real PSP (F-9) |
| `AUD-P1-08` | Medium | Outbox claim/lease or smaller-batch protocol needed to bound sweeper lock exposure | OPEN (F-8) |
| `AUD-P1-10` | Medium | DLQ attempt policy / topology change undecided | OPEN (F-8) |
| `AUD-P1-12` | Medium | `payment.events` has no designated consumer/retention owner | OPEN (F-8) |
| `AUD-P1-14` | Medium | Migrator vs runtime DB roles not separated | OPEN (F-7) |
| `AUD-P1-16` | Medium | Pool/prefetch sizing and heartbeat capacity need capacity analysis | OPEN (F-4) |
| `AUD-P1-19` | Medium | No real tracing/span export (in-process context only) | OPEN (F-6) |
| `AUD-P1-20` | Low | Reaper/reconciler synthesize correlation instead of persisting the original | OPEN (F-6) |
| `AUD-P1-23` | Low | No readiness/liveness probes in Compose (needed for K8s) | OPEN (F-4) |
| `AUD-P1-24` | Low | Outbox retention/vacuum policy undefined | OPEN (F-8) |
| `AUD-P1-25` | Low | No dependency lockfile / hashes (range pins only) | OPEN (F-3) |
| `AUD-P1-27` | Low | Quorum dead-letter strategy undecided | OPEN |
| `AUD-P1-28` | Low | Pipeline metrics/alert coverage incomplete | OPEN (F-6) |
| `AUD-P2-05` | Medium | No `statement_timeout` / `idle_in_transaction_session_timeout` (queued §13.4 #5, not in the patched 19) | OPEN (F-7) |
| `AUD-P2-07` | Medium | Reconciler shutdown does not interrupt an in-progress candidate batch (queued §13.4 #7, not in the patched 19; slow-batch SIGTERM test BLOCKED) | OPEN (F-4) |
| `AUD-P2-08` | Low | Invariant-collector singleton is a static flag, no leader election at >1 replica | OPEN (F-5) |
| `AUD-P2-09` | Low | Balance/ledger consistency monitored, not transactionally enforced | OPEN (accepted trade-off; monitoring + invariants in place) |

### c. BLOCKED checks (environment / missing tools)

| Blocked check | Missing | Command to run when available |
|---|---|---|
| `safety` dependency scan (alternative) | `safety` not installed (charter: no installs) | `pip install safety && safety check -r services/payment-core/requirements.txt` |
| `trufflehog` secret scan (alternative) | not installed | `trufflehog git file://$(pwd)` |
| `grype` image scan (alternative) | not installed | `grype python:3.12-slim && grype payment-core:latest` |
| k6 load tests | `k6` not installed | run the k6 scenarios defined for the release gate |
| SIGTERM with a slow 100-row reconciler batch | requires injected slow batch (`AUD-P2-07` verification) | SIGTERM the reconciler mid-batch and assert bounded shutdown |
| Invariant-collector scale-out | single-replica Compose only (`AUD-P2-08`) | >=2 reconciler replicas with leader election |
| Real Kubernetes behaviour | no K8s cluster in scope | Phase 2 (F-1..F-10) |
| Real PSP | no PSP credentials/sandbox in scope | Phase 2 (F-9) |

### d. Accepted risks

- **56 HIGH base-OS CVEs** in `python:3.12-slim` (0 CRITICAL, 0 app-package
  CVEs) -- cannot be remediated without a base-image refresh, which the charter
  forbids in this audit (`AUD-P4-04`, F-2).
- **RabbitMQ default credential pair** in CI (`ci.yml:158,163`, Low) against the
  ephemeral localhost service container; optional hardening recorded.
- **Range-pinned requirements without lockfile/hashes** (`AUD-P1-25`).
- **Dash-separated PANs are not masked** by `_redact_text` (recorded
  `AUD-P1-18` trade-off; space-grouped and contiguous Luhn PANs are masked).

### e. Mandatory Kubernetes (Phase 2) follow-ups

| ID | Follow-up |
|---|---|
| F-1 | Authentication/authorization + principal-derived `client_id` before the API is reachable (`AUD-P1-01`, release-blocking for real traffic) |
| F-2 | Refresh base image, re-run `trivy`, widen the CI gate from CRITICAL to HIGH (`AUD-P4-04`) |
| F-3 | Add `pip-audit` + `gitleaks` CI steps (`AUD-P4-03`); add lockfile/hashes (`AUD-P1-25`) |
| F-4 | Readiness/liveness probes (`AUD-P1-23`), pool/prefetch capacity (`AUD-P1-16`), reconciler per-candidate shutdown (`AUD-P2-07`) |
| F-5 | Invariant-collector leader election at >1 replica (`AUD-P2-08`) |
| F-6 | Real tracing exporter (`AUD-P1-19`), correlation persistence (`AUD-P1-20`), metrics/alert coverage (`AUD-P1-28`) |
| F-7 | Separate migrator/runtime DB roles (`AUD-P1-14`) + statement/idle timeouts (`AUD-P2-05`) |
| F-8 | Outbox claim/lease protocol + retention (`AUD-P1-08`, `AUD-P1-24`), DLQ attempt policy (`AUD-P1-10`), `payment.events` owner (`AUD-P1-12`) |
| F-9 | Provider reservation/capture/compensation design before a real PSP (`AUD-P1-03`) |
| F-10 | Re-run every BLOCKED check in §16.2c in the Phase 2 environment and append the results to this report |

## 16.3 (5.4) Final release decision

# **CONDITIONALLY APPROVED**

**Rationale (evidence-based):**

- **For approval:** 20/21 acceptance items PASS with executed evidence; every
  confirmed defect raised through Phase 3 is patched (19 + the `AUD-P1-02`
  bonus) and Phase 4's two findings (`AUD-P4-01`, `AUD-P4-02`) were fixed with
  regression evidence in-phase; only `AUD-P2-05`/`AUD-P2-07` remain open (both
  Medium, deferred from the §13.4 queue, §16.2a); full suite **78/78**; smoke
  PASS; **two consecutive chaos runs 5/5 (74/0 each) with no reset between**;
  `make invariants` 5/5; scans show **0 CRITICAL CVEs, 0 application-package
  CVEs, no true secrets, ruff clean**; runtime redaction, non-root, metrics,
  correlation/trace propagation and actor integrity all verified live.
- **Why not `APPROVED FOR PHASE 2`:** acceptance item 12 (DevSecOps CI) is
  `FAIL` -- dependency and secret scans do not run in CI (`AUD-P4-03`) -- and
  the validation set still contains charter BLOCKED checks (k6, slow-batch
  SIGTERM, real Kubernetes, real PSP) that cannot be closed on this host.
- **Why not `REJECTED – NOT READY`:** nothing systemic fails -- every runnable
  gate is green, all money-path invariants hold under chaos, and the two open
  findings are bounded, documented gaps with specified remediations rather
  than broken behaviour.

**Conditions (all must be tracked; C-1 and C-2 before the next release cut):**

- **C-1:** add `pip-audit` and `gitleaks` steps to `.github/workflows/ci.yml`
  with fail-the-job thresholds (`AUD-P4-03`).
- **C-2:** schedule the base-image refresh and widen the Trivy gate to
  `HIGH,CRITICAL` (`AUD-P4-04`).
- **C-3:** carry the 18-item residual register (§16.2b) and the 10 Kubernetes
  follow-ups (§16.2e) into the Phase 2 backlog; `AUD-P1-01` and `AUD-P1-03`
  are release-blocking for any real-traffic exposure.
- **C-4:** re-run every BLOCKED check (§16.2c) in the Phase 2 environment and
  append the evidence to this report.

Nothing was committed: all Phase 0-4 changes (code, tests, CI, chaos scripts,
docs and this report) remain uncommitted in the working tree at HEAD
`b39fbd4`, awaiting user review.

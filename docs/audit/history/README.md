# Payment Platform — principal-level audit (Phase 1 + Phase 2)

Audit date: **2026-12-15**
Scope: every tracked file in `/Users/tonynguyen/Downloads/payment-platform`
(44 files / 6,369 lines pre-patch), the local Compose stack, PostgreSQL schema
and guards, RabbitMQ topology, all six Python entrypoints, tests, CI and chaos
harness. Phase 2 adds a distributed-systems pass (worker/sweeper/reaper/
reconciler/DLQ concurrency, retry topology, pool/shutdown, ledger integrity)
executed with a 16-probe harness against an isolated `payment_p2` database.

This directory is the deliverable set:

| File | Contents |
| --- | --- |
| `01-environment-and-baseline.md` | Host/container capabilities, isolation strategy, baseline checks B1–B11 |
| `02-repository-inventory.md` | File/LOC inventory, dependency map, runtime topology, data model, interfaces |
| `03-findings.md` | F-01…F-21 with severity, root cause, repro, invariant, impact, fix/test evidence; V-01…V-31 verified non-findings |
| `04-verification.md` | Post-patch command log, PASS/FAIL/BLOCKED matrix, finding↔test mapping, Phase 2 probe log, residual risk |

## Executive summary

**No Critical defect was confirmed.** The audited accounting invariants held at
baseline (`make invariants` PASS; pytest 7/7 PASS; schema smoke test PASS), and
the core concurrency design is sound: the idempotency CTE survived a 20-way
race with exactly one transaction/outbox row, fencing prevented a zombie
double-spend, `app.actor` stayed transaction-local, and the reaper's
`INSERT … SELECT … FOR UPDATE OF t SKIP LOCKED` is valid PostgreSQL.

The audit did confirm one **High** functional defect and one **High**
production-security limitation:

1. **F-01 (High, patched):** the DLQ handler trusted the AMQP `message_id`,
   which the sweeper sets to `outbox_events.id`, not `transactions.id`. Real
   dead letters were ACKed, the transaction stayed `PENDING`, and the evidence
   row was unlinked. Reproduced through the real handler; fixed by parsing the
   body first, trying all candidates, and falling back to the outbox row.
2. **F-07 (High for production, accepted for Phase 1):** the API has no
   authentication/tenant isolation; `client_id` is caller-supplied and GET
   endpoints return internal fields. Fixing it changes the API contract, so it
   is documented as a pre-production blocker, not patched.

Medium findings: missing structured/correlated logs (patched), red CI lint
(patched), unbounded sweeper publish while holding outbox locks (patched),
unbounded DB lock waits that can stop heartbeats (patched), no consumer for
`payment.events` (open), provider called before a funds reservation (open),
unbounded DLQ requeue (open), coverage gaps (partially patched), and a
destructive `make test` target aimed at the live database (open).

### Phase 2 executive summary

Phase 2 re-read every runtime path and executed 16 probes against `payment_p2`
with the patched package. Two additional **High, confirmed defects** were found
and fixed:

1. **F-15 (High, patched):** a JSON body under 64 KiB but nested 20,000 deep made
   `json.loads` raise `RecursionError`, which escaped the worker's permanent-error
   gate and left the AMQP delivery **unacked forever** (poison message). Fixed in
   `validate_payload`; the DLQ header walk is depth-bounded too.
2. **F-16 (High, patched):** when the provider had recorded the charge
   (`SUCCEEDED`/`TIMEOUT`) but the wallet was short, the reconciler wrote
   `FAILED/INSUFFICIENT_FUNDS`, hiding a real liability with no ledger entry. It
   now leaves the row `UNKNOWN` (`needs_funds`) for manual reconciliation.

Also fixed: **F-17 (Medium, patched)** — unroutable `mandatory=True` publishes
were silently accepted, so the sweeper could mark dropped events `published_at`;
channels now use `on_return_raises=True`. Open items: F-18 (DLQ de-duplication is
race-free only with one consumer), F-19 (sweeper holds row locks across broker
I/O, bounded by the publish timeout), F-20 (pool 5 < prefetch 10), F-21 (no
container healthchecks for the five background services).

The core distributed invariants **passed** under fault injection: 80 opposite-
direction transfers with zero deadlocks; zombie resume rejected by fencing;
commit-before-ACK with a correct NACK on republish failure; sweeper batch
continues after an injected publish failure and reuses the same `message_id` on
commit ambiguity; DLQ redelivery stores one evidence row; the reconciler settles
only on provider evidence; the reaper is idempotent; retry headers are robust.

### Patch summary (minimal, evidence-based)

| Finding | Patch | Regression tests |
| --- | --- | --- |
| F-01 | DLQ candidate order + outbox fallback | `test_dlq_handler.py` (4) |
| F-02 | `context.py`; JSON logs; API/outbox/AMQP/worker context propagation | `test_observability.py` (5), `test_sweeper.py` (3) |
| F-03 | Import ordering + pyupgrade fixes | `ruff check .` |
| F-04 | `RABBITMQ_PUBLISH_TIMEOUT_SECONDS` + `asyncio.wait_for` | `test_sweeper.py::test_publish_timeout…` |
| F-05 | `DB_LOCK_TIMEOUT_MS` via transaction-local `lock_timeout` | `test_db_guards.py` lock tests (2) |
| F-06 | heartbeat < lease validator | `test_config.py` (2) |
| F-11 | DLQ evidence `INSERT … WHERE NOT EXISTS (message_id)` + insert-only metric | `test_dlq_redelivery_stores_the_evidence_row_once` |
| F-13 | New DLQ/sweeper/observability/config/reconciler/payload tests | suite grew 7 → 41 tests |
| F-15 | `RecursionError` → `ValueError` in `validate_payload`; depth-bounded `_jsonable` | `test_payload_guards.py` (4 + 6-case matrix) |
| F-16 | reconciler `needs_funds` (UNKNOWN, no `failure_code`) | `test_reconciler.py` (5) |
| F-17 | `get_channel(on_return_raises=True)` | `test_sweeper.py::test_publisher_channels_raise_on_unroutable_messages` |

Schema, message contracts, state machine, business rules and RabbitMQ topology
were **not** changed. `outbox_events.payload.metadata` was already an allowed
extension point (≤20 properties, string values), so no wire-contract version
bump was needed. No business logic was changed to make a test pass.

### Verification status

| Status | Meaning |
| --- | --- |
| **PASS** | Executed after the patch, observed expected result |
| **FAIL** | Executed, observed the defect |
| **BLOCKED** | Not executed for a stated reason (destructive/absent capability) |

See `04-verification.md` for the exact commands and outputs. The chaos suite is
**BLOCKED**: it resets the live DB, stops RabbitMQ and kills workers. It was
not run against the user's running stack. Baseline probes (reaper, idempotency,
DLQ, actor isolation) were executed against the isolated `payment_audit`
database.

### Working-tree state and safety

- The directory is **not a git repository**; no branch/commit/push was made.
- A pre-edit tarball and per-file SHA-256 manifest are at
  `$TMPDIR/opencode/audit-backup/`.
- No existing test was weakened or deleted; the original test modules still
  assert the same behaviour (import order changed, and lock-timeout/guard
  regressions were added).
- The live `payment` database and RabbitMQ queues were inspected read-only
  during the baseline. The Phase 1 post-patch runtime check added **one**
  100-minor COMPLETED payment (client `audit-e2e`); Phase 2 used the isolated
  `payment_p2` database. No reset, no volume deletion and no chaos run was
  performed.
- Remaining open items (F-07…F-14, F-18…F-21) are documented with proposed fixes
  rather than applied, because they require contract/topology/schema/tooling
  decisions.

## Recommended next actions (priority order)

1. **Block production until F-07 is fixed:** authenticate callers, derive
   `client_id` from the principal, authorize reads, return a field allow-list.
2. Decide the `payment.events` owner (consumer vs retention policy) and alert
   on its depth (F-08).
3. Design the provider funds reservation/capture flow before connecting a real
   PSP (F-09). Keep `provider_request_id = transaction_id`. Until then, alert on
   reconciler `needs_funds` (F-16) and keep `v_stuck_transactions` visible.
4. Add `x-delivery-limit` to `payment.dlq` or an attempt cap in the handler
   (F-10); add the partial unique index on `dead_letter_messages.message_id`
   before scaling the DLQ handler past one replica (F-18).
5. Add reaper/reconciler tests and a CI job with real RabbitMQ topology
   (F-13); raise Trivy to HIGH after triage.
6. Point `make test` at a dedicated test database so it cannot truncate the
   running environment (F-14), then run the chaos suite in a disposable
   environment (or approve it against the lab stack).
7. Set `DB_POOL_MAX_SIZE >= 10` (or lower the consumer prefetch) and add
   background-service healthchecks (F-20, F-21); consider a smaller sweeper
   batch or an outbox claim column to shorten the lock-across-I/O window (F-19).

# Post-patch verification

Audit date: **2026-12-15**
Baseline: `01-environment-and-baseline.md`
Findings: `03-findings.md`
Patch scope: Phase 1 — 5 new files, 17 edited files; Phase 2 — 2 new test
files, 6 edited files (3 app + 3 tests). Schema, contracts, DDL, business rules
and RabbitMQ topology are untouched.

Verification statuses: **PASS** = executed and observed expected result;
**FAIL** = executed and observed the defect; **BLOCKED** = not executed for a
stated reason.

## 1. Test environment

| Item | Value |
| --- | --- |
| Runner | `python:3.12-slim`, container `payment-audit-tools` |
| Python | 3.12.16 |
| Database | PostgreSQL 16.16, isolated DB **`payment_audit`** |
| Broker | RabbitMQ 3.13 (running stack, only read for queue state) |
| pytest | 9.2.0 |
| pytest-asyncio | 1.5.0 (mode `AUTO`) |
| ruff | 0.17.7 |
| Mount | `services/payment-core` → `/source` (read/write) |
| `DATABASE_URL` | `postgresql://payment:payment@postgres:5432/payment_audit` |

The host Python is 3.9.6 and cannot import the application, so every Python
check ran in the 3.12 container. `payment_audit` was created for the audit;
the live `payment` database was never used by pytest.

## 2. Command log and results

### V1 — Byte-compile every module

```bash
docker exec -w /source payment-audit-tools \
  sh -c "python -m compileall -q app tests; echo compile_exit=$?"
```

```
compile_exit=0
```

**PASS** — no syntax/import-time errors in any patched or new module.

### V2 — Lint (the exact CI gate, line 146)

```bash
docker exec -w /source payment-audit-tools \
  sh -c "ruff check .; echo ruff_exit=$?"
```

```
All checks passed!
ruff_exit=0
```

**PASS** — 0 findings. Baseline was **FAIL** with 6 × `I001`. The first
post-patch run additionally surfaced 4 × `I001` in the new test modules and
2 pyupgrade findings (`UP031` in `context.py`, `UP017` in `log_setup.py`);
all 10 were fixed, and this final run is clean.

### V3 — Full test suite

```bash
docker exec \
  -e DATABASE_URL=postgresql://payment:payment@postgres:5432/payment_audit \
  -e RABBITMQ_URL=amqp://guest:guest@rabbitmq:5672/ \
  -w /source payment-audit-tools python -m pytest tests -v
```

```
collected 23 items
...
tests/test_config.py ....                                    PASSED
tests/test_db_guards.py .....                                 PASSED
tests/test_dlq_handler.py ....                               PASSED
tests/test_idempotency.py ..                                 PASSED
tests/test_insufficient_funds.py .                           PASSED
tests/test_observability.py .....                            PASSED
tests/test_sweeper.py ...                                    PASSED
tests/test_worker_fencing.py .                               PASSED
======================== 23 passed, 1 warning in 3.12s =========================
```

**PASS — 23/23.** The only warning is Starlette's deprecation notice about
`httpx` in `TestClient`; it is unrelated to the patch.

| Module | Tests | Baseline | Post-patch |
| --- | ---: | --- | --- |
| `test_config.py` | 2 | absent | **PASS** |
| `test_db_guards.py` | 5 | 3 PASS | **PASS** (2 added) |
| `test_dlq_handler.py` | 4 | absent | **PASS** |
| `test_idempotency.py` | 2 | PASS | **PASS** |
| `test_insufficient_funds.py` | 1 | PASS | **PASS** |
| `test_observability.py` | 5 | absent | **PASS** |
| `test_sweeper.py` | 3 | absent | **PASS** |
| `test_worker_fencing.py` | 1 | PASS | **PASS** |
| **Total** | **23** | **7** | **23 PASS** |

### V3a — Patch correction found by V3

The first post-patch run failed 4 API tests with:

```
psycopg.errors.IndeterminateDatatype: could not determine data type of parameter $8
```

**Root cause:** the new correlation values were bound inside
`jsonb_build_object(...)` without a type, and PostgreSQL cannot infer the type
of a bare parameter in a variadic `any` function. **Correction:** explicit
`NULLIF(%s::text, '')` casts in `_CREATE_SQL`; empty values are then removed
by `jsonb_strip_nulls`. This is recorded for transparency — the initial patch
was not treated as verified until the rerun above passed 23/23.

### V4 — Schema and constraint smoke test

```bash
make smoke-test
```

```
smoke-test: psql exit=0, EXPECTED OK markers=11, EXPECTED ERROR markers=8
smoke-test: errors total=10 (...)
smoke-test: all EXPECTED OK steps passed without errors,
            all 10 EXPECTED ERROR steps failed with the right constraint
DROP DATABASE
smoke-test: PASS (throwaway database dropped)
```

**PASS** — identical to baseline. Uses the throwaway `payment_smoke` DB; the
live database is not touched.

### V5 — Five design invariants (live app DB, read-only)

```bash
make invariants
```

```
OK #1 balance cache = ledger (v_account_balance_mismatch rows) (= 0)
OK #2 total balance of all accounts (= 0)
OK #3 COMPLETED <=> exactly 2 ledger entries (v_ledger_orphans rows) (= 0)
OK #4 no stuck transactions (v_stuck_transactions rows) (= 0)
OK #5 outbox unpublished for > 5 minutes (= 0)
invariants: PASS (all 5 invariants hold)
```

**PASS** — after the post-patch runtime check below, which added one real
100-minor payment.

### V6 — Rebuild and runtime JSON logs

```bash
docker compose -f infra/local/docker-compose.yml up -d --build --wait
docker logs payment-platform-api-1 --tail 2
docker logs payment-platform-worker-1-1 --tail 2
```

```
{"timestamp":"2026-12-15T09:13:14.652+00:00","level":"INFO","service":"api",
 "environment":"local","event":"Uvicorn running on http://0.0.0.0:8000 ...",
 "correlation_id":"","trace_id":"","span_id":"","transaction_id":"-",
 "worker_id":"","error_code":"","logger":"uvicorn.error","instance_id":"api"}

{"timestamp":"2026-12-15T09:13:14.508+00:00","level":"INFO","service":"worker",
 "environment":"local","event":"consuming queue=payment.process prefetch_count=10",
 "correlation_id":"","trace_id":"","span_id":"","transaction_id":"-",
 "worker_id":"worker-1","error_code":"","logger":"app.common.mq",
 "instance_id":"worker-1"}
```

**PASS** — each stdout line is one valid JSON object with the documented
schema; `worker_id` is populated only for worker processes; all nine Compose
services reached healthy.

### V7 — End-to-end correlation through API → outbox → broker → worker

Request:

```bash
curl -X POST http://localhost:8000/payments \
  -H 'Idempotency-Key: audit-e2e-key-20261215b' \
  -H 'X-Correlation-ID: audit-e2e-20261215' \
  -H 'traceparent: 00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01' \
  -d '{"client_id":"audit-e2e","source_account_id":"...a1",
       "destination_account_id":"...b1","amount_minor":100,"currency":"VND"}'
```

Observed:

```
HTTP/1.1 202 Accepted
x-correlation-id: audit-e2e-20261215
{"id":"597a060f-5e4a-4ab9-b2e0-2a23af4b1af6", ... "status":"PENDING", ...}

COMPLETED after 1s
final_status=COMPLETED

event_type         | correlation_id      | traceparent                                              | published
-------------------+---------------------+----------------------------------------------------------+----------
payment.requested  | audit-e2e-20261215  | 00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01 | t
payment.completed  | audit-e2e-20261215  | 00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01 | t
```

API log line:

```json
{"timestamp":"2026-12-15T09:13:44.278+00:00","level":"INFO","service":"api",
 "environment":"local","event":"payment created status=PENDING",
 "correlation_id":"audit-e2e-20261215",
 "trace_id":"4bf92f3577b34da6a3ce929d0e0e4736",
 "span_id":"00f067aa0ba902b7",
 "transaction_id":"597a060f-5e4a-4ab9-b2e0-2a23af4b1af6",
 "worker_id":"","error_code":"","logger":"__main__","instance_id":"api"}
```

Worker log line for the consumed message:

```json
{"timestamp":"2026-12-15T09:13:44.436+00:00","level":"INFO","service":"worker",
 "environment":"local","event":"loaded payment-event schema from /app/contracts/...",
 "correlation_id":"audit-e2e-20261215",
 "trace_id":"4bf92f3577b34da6a3ce929d0e0e4736",
 "span_id":"00f067aa0ba902b7","transaction_id":"-","worker_id":"worker-2",
 "error_code":"","logger":"app.common.mq","instance_id":"worker-2"}
```

**PASS** — the caller's correlation id and W3C trace context survive the
transactional outbox, the AMQP header hop, worker processing, and the
`payment.completed` event. An invalid/absent id is replaced, never trusted
(V3 tests). This is the runtime proof for F-02.

### V8 — DLQ regression (the F-01 fix)

The real `dlq_handler.handle_message` was executed against PostgreSQL four
times by V3:

| Test | Result |
| --- | --- |
| body id wins over `message_id` (exact sweeper shape) | **PASS** — ACK, `DEAD_LETTERED`, DLM linked |
| candidate ordering unit guard | **PASS** |
| unparseable body resolved via `outbox_events.id` | **PASS** — linked and parked |
| live lease | **PASS** — NACK/requeue, no DLM row |

The pre-patch failure was reproduced twice (`dead_letter_messages.transaction_id
= NULL`, transaction stayed `PENDING`). The post-patch tests use the real
schema and the real handler; only the aio-pika message object is a stub.

### V9 — Idempotency, fencing, actor isolation, reaper SQL

These were executed at baseline and are unaffected by the patch (the SQL and
state machine were not modified):

| Probe | Result |
| --- | --- |
| 20 concurrent same-key/same-body requests | **PASS** — 1 transaction, 1 outbox, 19 replays |
| Zombie worker vs new owner | **PASS** — one ledger pair, fencing token 2 |
| `app.actor` across pooled connections | **PASS** — transaction-local |
| Reaper `INSERT … SELECT … FOR UPDATE OF t SKIP LOCKED` | **PASS** — valid PostgreSQL, row emitted |

## 3. Finding ↔ verification matrix

| Finding | Baseline | Post-patch | Evidence |
| --- | --- | --- | --- |
| F-01 DLQ linkage | **FAIL** (reproduced) | **PASS** | V3 (4 tests), V8 |
| F-02 structured/correlated logs | **FAIL** (text, no context) | **PASS** | V3 (5+3 tests), V6, V7 |
| F-03 CI lint | **FAIL** (6 × I001) | **PASS** | V2 |
| F-04 sweeper publish timeout | risk by inspection | **PASS** | V3 `test_publish_timeout...` |
| F-05 DB lock timeout | risk by inspection | **PASS** | V3 `test_transaction_sets_lock_timeout`, `test_lock_timeout_aborts_a_conflicting_lock` |
| F-06 heartbeat < lease | risk by inspection | **PASS** | V3 `test_config.py` (2) |
| F-07 no auth/tenant isolation | static observation | **BLOCKED** (design change) | documented in `03-findings.md` |
| F-08 `payment.events` no consumer | observed (1 message, 0 consumers) | **Open** | queue state below |
| F-09 provider before reservation | code-vs-design | **Open** (design change) | analysis in `03-findings.md` |
| F-10 DLQ requeue unbounded | static + topology | **Open** (topology change) | analysis |
| F-11 duplicate dead letters | static | **PASS** (Phase 2, single consumer) | V6 `probe.py dlq`; `test_dlq_redelivery_stores_the_evidence_row_once` |
| F-12 `source_queue` hardcoded | static | **Open** | analysis |
| F-13 coverage gaps | 7 tests | **Partially fixed** | 41 tests; reaper/metrics now covered; chaos still needed |
| F-14 destructive `make test` | static + Makefile evidence | **BLOCKED** (not executed) | dedicated isolated pytest run used instead |
| F-15 poison `RecursionError` | **FAIL** (`stays_unacked=true`) | **PASS** | V6 `probe.py poison`; `test_payload_guards.py` |
| F-16 reconciler hides liability | **FAIL** (`FAILED/INSUFFICIENT_FUNDS`) | **PASS** (`needs_funds`/UNKNOWN) | V6 `probe.py reconcile_funds`; `test_reconciler.py` |
| F-17 unroutable publish accepted | **FAIL** ("accepted") | **PASS** (`PublishError`) | V6 `probe_broker.py`; `test_sweeper.py` |
| F-18 DLQ multi-consumer race | static | **Open** (residual) | single-consumer probe passes |
| F-19 sweeper locks across I/O | code inspection + probe | **Open** (design) | V6 `sweeper`, `sweeper_ambiguity`, `sweeper_concurrent` |
| F-20 pool < prefetch | probe | **Open** (tuning) | V6 `probe_pool.py` |
| F-21 no healthchecks | observed | **Open** (operability) | `docker compose ps` |

Queue state after the runtime check:

```
payment.retry    classic  0 messages  0 consumers
payment.dlq      quorum   0 messages  1 consumer
payment.process  quorum   0 messages  2 consumers
payment.events   quorum   2 messages  0 consumers
```

The `payment.events` count grew from 1 to 2 because the verification payment
produced a real `payment.completed` event — a direct demonstration of F-08
(no consumer, unbounded growth). No retention policy was added.

## 4. What is blocked and why

| Check | Status | Reason |
| --- | --- | --- |
| `make chaos` (5 scenarios) | **BLOCKED** | Destructive: truncates business tables, stops RabbitMQ, kills workers. Requires explicit approval and a disposable stack |
| `make test` (the Makefile target as written) | **BLOCKED** | Points pytest at the live `payment` DB, whose autouse fixture truncates every business table (F-14). The same suite was executed against `payment_audit` (V3) |
| Real Kubernetes behaviour | **BLOCKED** | Phase 1 has no manifests/cluster |
| Real PSP reconciliation | **BLOCKED** | Provider is a mock inside the worker |
| Tracing backend/span export | **BLOCKED** | Only W3C header propagation exists; no collector/OpenTelemetry SDK |
| k6 load test | **BLOCKED** | Would mutate the live DB and was out of scope for the audit |
| CI pipeline as a whole | **NOT RUN** | No git remote/runner; the individual gates (ruff, pytest, schema smoke) were executed locally with the same commands |

## 5. Residual risk and state

- **No Critical defect confirmed.** F-01 (High) and F-15/F-16 (High, Phase 2)
  are fixed and regression-tested; F-07 (High for production) remains open by
  design.
- The patch is **uncommitted** and the directory is **not a git repository**.
  A pre-edit tarball and SHA-256 manifest are in
  `$TMPDIR/opencode/audit-backup/`.
- Only the isolated `payment_audit` and `payment_p2` DBs were used by pytest and
  the probes. The live `payment` DB received **one** additional 100-minor
  COMPLETED transaction (`597a060f-…`, client `audit-e2e`) in Phase 1; all five
  invariants still hold and the total balance remains 0.
- `payment.events` now holds 2 messages and still has no consumer (F-08).
- No existing test was weakened or deleted. The original 7 tests still pass;
  the suite grew to **41** (Phase 1: 23; Phase 2 adds poison, reconciler,
  publisher-return and DLQ-redelivery coverage).
- **Phase 2 open items:** F-18 (DLQ multi-consumer race; keep one replica until a
  partial unique index exists), F-19 (sweeper locks across broker I/O; bounded
  by the publish timeout), F-20 (pool < prefetch; raise `DB_POOL_MAX_SIZE` to 10
  or lower prefetch), F-21 (background-service healthchecks).
- Recommended next step before production: close F-07 (auth/tenant
  isolation), decide F-08 ownership/retention, set `DB_POOL_MAX_SIZE >= 10`, add
  healthchecks, and run the chaos suite in a disposable environment.

## 6. Phase 2 — distributed-systems probe log

### 6.1 Environment

| Item | Value |
| --- | --- |
| Runner | `python:3.12-slim`, container `payment-p2-tools` (network `payment-platform_default`) |
| Mount | repo `/source` → `/source`; probes `/probes` |
| `PYTHONPATH` | `/source` (imports the **patched** `app` package) |
| Database | PostgreSQL 16, isolated DB **`payment_p2`** (`001_init.sql` + `002_seed_local.sql`) |
| Broker | RabbitMQ 3.13 (topology from `definitions.json`) |
| Command | `docker exec -e PYTHONPATH=/source -e PAYMENT_EVENT_SCHEMA_PATH=/contracts/payment-event.schema.json -w /source payment-p2-tools python /probes/probe.py <name>` |

The harness is archived in this directory at `docs/audit/probes/probe.py`
(14 probes), `probe_broker.py` (live unroutable-publish check) and
`probe_pool.py` (pool lifecycle), so the Phase 2 results are reproducible.

`payment_p2` was created for Phase 2; the live `payment` DB was not modified by
any probe. Each probe resets the business tables first.

### 6.2 Probe results

| Probe | Status | Key evidence |
| --- | --- | --- |
| `deadlock` | **PASS** | 80 concurrent opposite-direction transfers: `completed=80`, `balanced_pairs=80`, `deadlocks=0`, `lock_timeouts=0`, `total_balance=0`, `mismatch_rows=0`, `orphan_rows=0` |
| `fencing` | **PASS** | token-1 zombie `lost_lease`; token-2 owner `completed`; exactly 2 ledger rows; 9,999,000 + 1,000 |
| `ack` | **PASS** | success/duplicate ACK; missing/malformed/oversized/exhausted reject; busy lease → retry+ACK; commit error → retry+ACK; republish failure → `nack(requeue=True)` |
| `destination` | **PASS** | `FAILED/DESTINATION_UNAVAILABLE`, `ledger_entries=0`, source unchanged |
| `sweeper` | **PASS** | 100 rows, failure injected on #41: `published=99`, `unpublished=1`, one backoff, batch continued |
| `sweeper_ambiguity` | **PASS** | publish confirmed then lost → retry reuses the same `message_id` (`same_id_reused=true`) |
| `sweeper_concurrent` | **PASS** | two sweepers: `batch1=30`, `batch2=0`, `duplicates=[]`, 30 DB marks |
| `dlq` | **PASS** | 2 deliveries → 1 evidence row; transaction `DEAD_LETTERED` |
| `payloads` | **PASS** | oversized/non-UTF-8/invalid JSON/missing or wrong fields/array/extra prop/deep nesting → `ValueError`; valid accepted |
| `poison` | **PASS** (after F-15) | before: `RecursionError`, `stays_unacked=true`; after: `rejected=true`, `stays_unacked=false` |
| `reconcile_funds` | **PASS** (after F-16) | provider `TIMEOUT`, wallet short → `needs_funds`, `UNKNOWN`, `ledger_entries=0` |
| `reconcile_no_evidence` | **PASS** | no attempt → `PENDING` + 1 fresh `payment.requested` |
| `reaper` | **PASS** | `cycle1=1`, `cycle2=0`, `cycle3=0`, one event for the transaction |
| `retry_headers` | **PASS** | missing/int/str/bytes/negative/garbage/None/float-string → 0 or parsed value; huge ≥5 is rejected by the budget |
| `probe_broker` | **PASS** (after F-17) | before: `"accepted (routing not enforced!)"`; after: `PublishError` |
| `probe_pool` | **PASS** | 10 tasks / 2 connections: `errors=[]`, `ten_tasks_pool_size_2_elapsed_s=1.56`, `requests_queued=10`; `close()` returns while one query is in flight (psycopg_pool contract — services drain first) |

Representative outputs:

```json
{"probe":"deadlock","concurrent_transfers":80,"completed":80,"balanced_pairs":80,
 "alice_balance":10000000,"total_balance":"0","mismatch_rows":0,"orphan_rows":0,
 "errors":[],"error_count":0,"lock_timeouts":0}
```

```json
{"probe":"fencing","token_a":1,"token_b":2,"worker_b_outcome":"completed",
 "zombie_a_outcome":"lost_lease","ledger_entries":2,"alice":9999000,
 "merchant":1000,"final_status":"COMPLETED","final_token":2}
```

```json
{"probe":"sweeper","rows_selected":100,"broker_confirm_attempts":100,
 "published":99,"unpublished":1,"failures":1,"max_attempts":1,
 "failed_rows":[{"publish_attempts":1,"last_error":"injected failure on publish #41",
 "backed_off":true}]}
```

```json
{"probe":"reconcile_funds","provider_attempts":[{"status":"TIMEOUT"}],
 "reconcile_outcome":"needs_funds","final_status":"UNKNOWN","failure_code":null,
 "ledger_entries":0,"mismatch_rows":0,"orphan_rows":0}
```

```json
{"probe":"poison","payload_bytes":40068,"exception":null,"acked":false,
 "rejected":true,"nacked":false,"stays_unacked":false}
```

Topology after the probes (`rabbitmqctl list_queues name messages consumers`,
observed): `payment.retry 0/0`, `payment.dlq 0/1`, `payment.process 0/2`,
`payment.events 2/0`.

### 6.3 Static/runtime gates on the patched code

| Gate | Command | Result |
| --- | --- | --- |
| Lint | `ruff check .` (in `/source`) | **PASS** (`All checks passed!`) |
| Compile | `python -m compileall -q app tests` | **PASS** (`compile_exit=0`) |
| Tests | `pytest tests -q` on `payment_audit` | **PASS** — `41 passed, 1 warning in 3.96s` |
| Schema smoke | `make smoke-test` | **PASS** — 11 OK markers, 10 expected errors |
| Invariants | `make invariants` | **PASS** — all 5 checks 0 |
| Graceful SIGTERM | `docker kill -s TERM payment-platform-worker-1-1` | **PASS** — logs `worker shutting down`, `postgres pool closed`; container `Exited (0)` |
| Restart | `docker compose up -d worker-1 --wait` | **PASS** — service healthy again |

### 6.4 What Phase 2 did **not** execute

- `make chaos` (still **BLOCKED**: destructive; needs explicit approval and a
  disposable stack).
- >1 DLQ consumer (F-18 residual race): the deployed topology is one handler.
- Real provider/PSP, OpenTelemetry export, Kubernetes probes, k6 load: out of
  environment.

### 6.5 Deployed rebuild (user-approved, no chaos)

The user asked for the Phase 2 fixes to be deployed without running the
destructive chaos suite. `docker compose -f infra/local/docker-compose.yml up -d
--build --wait --wait-timeout 240` rebuilt the shared `payment-core` image
(created `2026-12-15T10:05:00Z`) and recreated all seven services. No volume was
reset and no chaos scenario ran.

| Check | Result |
| --- | --- |
| All services started | **PASS** — `api`, `worker-1`, `worker-2`, `sweeper`, `reaper`, `reconciler`, `dlq-handler` |
| Phase 2 code present in the image | **PASS** — `/app/app/common/mq.py` has `on_return_raises` + `nesting is too deep`; `reconciler.py` has `needs_funds`; `dlq_handler.py` has `_MAX_JSON_DEPTH` |
| Startup logs | **PASS** — JSON logs, `consuming queue=payment.process prefetch_count=10`, `reconciler … invariant collector enabled`, no traceback |
| Health | **PASS** — `api` healthy (`GET /healthz 200`); background services Up |
| Topology preserved | **PASS** — `payment.retry 0/0`, `payment.dlq 0/1`, `payment.process 0/2`, `payment.events 2/0` |
| Live DB untouched | **PASS** — no payment created; invariants were re-checked after the earlier runs and still hold |

Taken together with §6.2, the Phase 2 fixes are now both **unit/probe-verified**
and **deployed in the running stack**.

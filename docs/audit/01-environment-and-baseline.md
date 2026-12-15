# Environment capability and baseline report

Audit date: **2026-12-15** (local time, UTC+7 host; all SQL/queue timestamps are UTC)
Workspace: `/Users/tonynguyen/Downloads/payment-platform`

## 1. Host and toolchain

| Capability | Observed | Consequence for the audit |
| --- | --- | --- |
| OS | macOS 27.2.1, arm64 | — |
| Docker Engine | 29.8.2 (build 7fc2dff) | Containers are the supported runtime |
| Docker Compose | v5.5.0 | Compose file v2 syntax supported |
| Host Python | 3.9.6 | **Too old** for the app (`X | Y` annotations, `asyncio.timeout`-era code); all app/test runs use `python:3.12-slim` |
| Host `psql` | not installed | SQL probes run via `docker compose exec postgres psql` |
| GNU Make | 3.81 | `make smoke-test`, `make invariants` usable |
| Git | repository is **not** a git working tree | No branch/commit/diff; a tarball + per-file SHA-256 snapshot was taken before edits |
| Kubernetes | absent | Phase 1 scope is Compose only; K8s readiness is assessed statically |
| Tracing backend | absent | Only W3C header propagation is verifiable, not span export |
| Real payment provider | absent (mock inside worker) | Provider semantics are simulated; see finding F-09 |

### 1.1 Running stack (read-only baseline)

`docker compose -f infra/local/docker-compose.yml ps` reported all 9 services up:

| Service | Status | Image |
| --- | --- | --- |
| api | Up (healthy) | `payment-core:latest` (Python 3.12) |
| sweeper | Up | `payment-core:latest` |
| worker-1, worker-2 | Up | `payment-core:latest` |
| dlq-handler | Up | `payment-core:latest` |
| reaper | Up | `payment-core:latest` |
| reconciler | Up | `payment-core:latest` |
| postgres | Up (healthy) | `postgres:16-alpine` → PostgreSQL 16.16 |
| rabbitmq | Up (healthy) | `rabbitmq:3.13-management-alpine` |

Queue state at baseline (`rabbitmqctl list_queues`):

```
payment.retry    classic  0 messages  0 consumers
payment.dlq      quorum   0 messages  1 consumer
payment.process  quorum   0 messages  2 consumers
payment.events   quorum   1 message   0 consumers
```

The stuck `payment.events` message is the observable form of finding F-08
(no consumer for the completed-event queue).

Database at baseline (`payment` DB, read-only queries):

| Table | Rows |
| --- | ---: |
| `transactions` | 2 (both `COMPLETED`) |
| `accounts` | 4 |
| `outbox_events` | 2 |
| `ledger_entries` | 4 |
| `dead_letter_messages` | 0 |
| `provider_attempts` | 1 |
| `transaction_events` | 7 |

`make invariants` → **PASS**: mismatch 0, total balance 0, orphans 0, stuck 0,
unpublished-outbox-older-than-5-min 0.

## 2. Isolation strategy

| Concern | Decision |
| --- | --- |
| Do not mutate the running app DB | Created **`payment_audit`** and applied `001_init.sql` + `002_seed_local.sql`; pytest ran with `DATABASE_URL=.../payment_audit` |
| Do not reset user volumes | No `make reset`, no `down -v`, no chaos run against the live stack |
| Do not run `make test` | Its `DATABASE_URL` points at the live `payment` DB and the autouse fixture truncates business tables (finding F-14); pytest was run manually against `payment_audit` instead |
| Destructive chaos suite | **BLOCKED** pending explicit approval (it truncates business tables, stops RabbitMQ and kills workers) |
| Source-of-truth for edits | Tarball `payment-platform-before.tgz` + `before-sha256.txt` (48 entries: 44 source files + 4 ruff-cache artifacts) |
| Verification containers | `python:3.12-slim` attached to `payment-platform_default`; source mounted read/write from the repo |

The pre-edit snapshot SHA-256 is
`9b47f592d48ebe6eb1d9fa24451669134c87a657c96672ddc5e6b8977212fd69`;
the per-file manifest is `before-sha256.txt` in the same backup directory.
The manifest has 48 entries: the 44 source files plus four `.ruff_cache`
artifacts that existed in the working tree at snapshot time.

## 3. Baseline checks (before any edit)

| # | Check | Command | Result | Evidence |
| --- | --- | --- | --- | --- |
| B1 | Schema + constraint smoke test | `make smoke-test` | **PASS** | 11 EXPECTED OK markers, 10 EXPECTED ERROR lines, all 8 constraint signatures matched, invariant views empty, throwaway DB dropped |
| B2 | Five design invariants on live DB | `make invariants` | **PASS** | all five counts 0 / total balance 0 |
| B3 | Integration test suite | `pytest tests` in `python:3.12-slim` against `payment_audit` | **PASS 7/7** | `test_db_guards` ×3, `test_idempotency` ×2, `test_insufficient_funds` ×1, `test_worker_fencing` ×1 |
| B4 | Lint (CI gate) | `ruff check .` in `services/payment-core` | **FAIL** | 6 × `I001` import-order errors in `tests/` (CI line 146) |
| B5 | Compose health | `docker compose ps` | **PASS** | 9/9 services up; postgres/rabbitmq/api healthy |
| B6 | Reaper SQL validity | exact `_REAPER_SQL` executed against an aged `PENDING` row | **PASS** | `INSERT 0 1`; outbox row created for the transaction |
| B7 | Idempotency under concurrency | 20 concurrent inserts with the same `(client_id,key,hash)` via the real `_CREATE_SQL` | **PASS** | `created=1 replayed=19`, 1 transaction, 1 outbox row |
| B8 | `app.actor` isolation | two successive pool transactions | **PASS** | `inside=probe-alpha`, `next=probe-beta` (transaction-local, no leak) |
| B9 | Payload contract shapes | `validate_payload()` on API/reaper/reconciler/worker/sweeper payloads | **PASS*** | all 5 shapes accepted; *the probe container lacked the repo `contracts/` mount, so the built-in fallback schema was used (post-patch verification mounts the real file) |
| B10 | DLQ end-to-end | real `dlq_handler.handle_message` with `message_id = outbox_events.id` | **FAIL (confirmed defect)** | message ACKed, transaction still `PENDING`, `dead_letter_messages.transaction_id = NULL` |
| B11 | Chaos suite | `make chaos` | **BLOCKED** | destructive (DB reset, RabbitMQ stop, worker kill); requires explicit permission |

### 3.1 B10 evidence (the defect that became F-01)

Direct helper probe:

```
body transaction_id : e1bddd95-d7b4-4856-831a-d913ec6311ef
outbox message_id   : 412a6af8-12ff-427e-8188-d38a43937efc
resolved to         : 412a6af8-12ff-427e-8188-d38a43937efc
VERDICT: BUG: resolved to outbox id, not transaction id
with x-death        : 412a6af8-12ff-427e-8188-d38a43937efc
```

Through the real handler (temporary rows in `payment_audit`, cleaned up after):

```
dead letter stored message_id=7a1f1b15-... tx=None reason=dead_lettered delivery_count=1
acked: True
transaction status after DLQ: PENDING None
dead_letter_messages.transaction_id: None
expected transaction_id: 9db92dee-...
VERDICT: BUG: transaction not parked / not linked
```

The cleanup failed only because `transaction_events` is append-only and blocks
`DELETE`; the probe rows were left in the **isolated** `payment_audit` DB and
are truncated by the test fixture on the next pytest run. The live `payment`
DB was not touched.

### 3.2 B6 nuance: `updated_at` is trigger-maintained

`transactions_touch_updated_at` overwrites `updated_at` on every `UPDATE`, so a
manual backdate via `UPDATE ... SET updated_at = old` is immediately reset.
A genuinely stuck row ages naturally; to reproduce the reaper path in SQL, the
probe inserted a row with explicit old `created_at`/`updated_at` timestamps.
This is expected behaviour, not a defect.

## 4. Capability conclusions

| Question | Answer |
| --- | --- |
| Can the schema and DB guards be executed? | Yes — real PostgreSQL 16.16 in a container |
| Can the Python suite be executed? | Yes — Python 3.12.16 container against isolated DB |
| Can RabbitMQ publish/consume semantics be executed? | Yes — broker is healthy; topology is declared; a temporary probe queue was used post-patch |
| Can the full chaos suite be executed? | Yes technically, but **not approved**: it is destructive to the running lab |
| Can Kubernetes behaviour be verified? | No — no manifests/cluster in Phase 1 |
| Can real provider reconciliation be verified? | No — mock provider only |
| Can a real load test be executed? | k6 image is present; not run in this audit (would mutate the live DB) |
| Can observability be verified end-to-end? | Partially — JSON logs, context propagation, and AMQP headers are tested; no tracing backend exists |

## 5. Reproducible command set

```bash
# baseline (already executed)
make smoke-test
make invariants
docker run --rm --network payment-platform_default \
  -e DATABASE_URL=postgresql://payment:payment@postgres:5432/payment_audit \
  -v "$PWD/services/payment-core:/source" -w /source python:3.12-slim \
  sh -c "pip install -q -r requirements.txt pytest pytest-asyncio httpx && python -m pytest tests -v"

# post-patch (executed, see 04-verification.md)
docker run ... ruff check .
docker run ... pytest tests -v
make smoke-test
```

The PyPI index was intermittently slow during the audit (read timeouts from
`files.pythonhosted.org`); this affected tool installation time only, not the
results. Retries succeeded.

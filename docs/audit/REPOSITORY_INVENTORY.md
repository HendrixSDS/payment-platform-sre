# Repository Inventory & Baseline

**Project:** `payment-platform`
**Audit stage:** Phase 0 (repository inventory, baseline, dependency/execution map)
**Date:** 2026-12-15
**Baseline commit:** `b39fbd4` (`chore: baseline before release gate audit`)
**Branch:** `master`
**Working tree at baseline:** clean after the baseline commit; this audit's changes
are limited to `docs/audit/` (charter, history move, inventory, report).

This inventory is based on direct reads of the files in the working tree, not on
the README's description of them. Legacy audit material was moved to
`docs/audit/history/` and is used only for cross-checking, never as inherited
evidence.

---

## 1. Git baseline and workspace state

| Item | Observation |
|---|---|
| `.git` before audit | **Absent**. `.gitignore` already excluded `.env`, `secrets/`, `*.secret.yaml`, `__pycache__/`, `.pytest_cache/`, `.ruff_cache/` and `.venv/`. |
| Action taken | `git init`, `git add .`, commit `b39fbd4` with message `chore: baseline before release gate audit`. |
| Files in baseline commit | **63** tracked source/text files (the 8 legacy audit artifacts were included in the baseline and then moved to history). |
| User changes | None were present before the baseline commit; nothing was reset or overwritten. |
| Post-baseline changes | Only `docs/audit/`: old reports/probes moved (not deleted) to `history/`, charter added, then this inventory and the Phase 1 report added. |
| Generated files not committed | 40 `.pyc` files, 5 `.pytest_cache` files and 6 `.ruff_cache` files are ignored generated artifacts. |

The audit did not commit or push any change after the baseline.

---

## 2. Completeness matrix (100% of text/source files)

Legend: **Full** = every line read with the `read` tool; all counts below are
from `wc -l` on the audited tree. No text/source file was sampled or skipped.

### 2.1 Repository root and automation

| File | Lines | Inspected |
|---|---:|---|
| `.dockerignore` | 10 | Full |
| `.env.example` | 47 | Full |
| `.github/workflows/ci.yml` | 156 | Full |
| `.gitignore` | 7 | Full |
| `Makefile` | 166 | Full |
| `README.md` | 192 | Full |

### 2.2 Contracts and database

| File | Lines | Inspected |
|---|---:|---|
| `contracts/payment-event.schema.json` | 99 | Full |
| `db/migrations/001_init.sql` | 391 | Full |
| `db/migrations/002_seed_local.sql` | 120 | Full |
| `db/tests/smoke_test.sql` | 203 | Full |

### 2.3 Documentation and legacy artifacts

| File | Lines | Inspected | Use |
|---|---:|---|---|
| `docs/DESIGN.md` | 623 | Full | Design source of truth for consistency checks |
| `docs/audit/AUDIT_CHARTER.md` | 152 | Full | New binding audit rules |
| `docs/audit/history/README.md` | 149 | Full | Legacy cross-check only |
| `docs/audit/history/01-environment-and-baseline.md` | 164 | Full | Legacy cross-check only |
| `docs/audit/history/02-repository-inventory.md` | 248 | Full | Legacy cross-check only |
| `docs/audit/history/03-findings.md` | 1,278 | Full | Legacy cross-check only |
| `docs/audit/history/04-verification.md` | 453 | Full | Legacy cross-check only |
| `docs/audit/history/probes/probe.py` | 874 | Full | Legacy probe, not trusted as evidence |
| `docs/audit/history/probes/probe_broker.py` | 43 | Full | Legacy probe, not trusted as evidence |
| `docs/audit/history/probes/probe_pool.py` | 66 | Full | Legacy probe, not trusted as evidence |

No `PASS`/`FIXED` claim from these history files is inherited by this audit.

### 2.4 Local infrastructure

| File | Lines | Inspected |
|---|---:|---|
| `infra/local/docker-compose.yml` | 151 | Full |
| `infra/local/rabbitmq/definitions.json` | 121 | Full |
| `infra/local/rabbitmq/rabbitmq.conf` | 10 | Full |

### 2.5 `payment-core` metadata and application

| File | Lines | Inspected |
|---|---:|---|
| `services/payment-core/Dockerfile` | 36 | Full |
| `services/payment-core/pytest.ini` | 4 | Full |
| `services/payment-core/requirements.txt` | 8 | Full |
| `services/payment-core/app/__init__.py` | 1 | Full |
| `services/payment-core/app/api.py` | 329 | Full |
| `services/payment-core/app/common/__init__.py` | 1 | Full |
| `services/payment-core/app/common/config.py` | 119 | Full |
| `services/payment-core/app/common/context.py` | 183 | Full |
| `services/payment-core/app/common/db.py` | 125 | Full |
| `services/payment-core/app/common/log_setup.py` | 176 | Full |
| `services/payment-core/app/common/metrics.py` | 173 | Full |
| `services/payment-core/app/common/mq.py` | 243 | Full |
| `services/payment-core/app/dlq_handler.py` | 350 | Full |
| `services/payment-core/app/reaper.py` | 96 | Full |
| `services/payment-core/app/reconciler.py` | 291 | Full |
| `services/payment-core/app/sweeper.py` | 210 | Full |
| `services/payment-core/app/worker.py` | 579 | Full |

### 2.6 Tests

| File | Lines | Inspected |
|---|---:|---|
| `services/payment-core/tests/conftest.py` | 309 | Full |
| `services/payment-core/tests/test_bidirectional_transfer.py` | 241 | Full |
| `services/payment-core/tests/test_config.py` | 22 | Full |
| `services/payment-core/tests/test_db_guards.py` | 177 | Full |
| `services/payment-core/tests/test_dlq_handler.py` | 272 | Full |
| `services/payment-core/tests/test_graceful_shutdown.py` | 193 | Full |
| `services/payment-core/tests/test_idempotency.py` | 79 | Full |
| `services/payment-core/tests/test_insufficient_funds.py` | 60 | Full |
| `services/payment-core/tests/test_observability.py` | 170 | Full |
| `services/payment-core/tests/test_outbox_crash.py` | 170 | Full |
| `services/payment-core/tests/test_payload_guards.py` | 70 | Full |
| `services/payment-core/tests/test_reaper.py` | 137 | Full |
| `services/payment-core/tests/test_reconciler.py` | 175 | Full |
| `services/payment-core/tests/test_sweeper.py` | 162 | Full |
| `services/payment-core/tests/test_worker_fencing.py` | 145 | Full |

### 2.7 Chaos, load and fault-injection harness

| File | Lines | Inspected |
|---|---:|---|
| `chaos-tests/README.md` | 224 | Full |
| `chaos-tests/k6/load_test.js` | 138 | Full |
| `chaos-tests/scenarios/01_network_retry.sh` | 79 | Full |
| `chaos-tests/scenarios/02_rabbitmq_outage.sh` | 86 | Full |
| `chaos-tests/scenarios/03_zombie_worker.sh` | 170 | Full |
| `chaos-tests/scenarios/04_poison_message.sh` | 83 | Full |
| `chaos-tests/scenarios/05_provider_timeout.sh` | 74 | Full |
| `chaos-tests/scenarios/assert_invariants.sh` | 98 | Full |
| `chaos-tests/scenarios/lib.sh` | 262 | Full |

**Total:** 64 text/source files (every text/source file present before this
inventory and the Phase 1 report were written), 12,243 lines, all read in full.
The two new audit deliverables are themselves part of `docs/audit/`.

### 2.8 Generated/binary artifacts

| Artifact | Count | Treatment |
|---|---:|---|
| `__pycache__/*.pyc` | 40 | Compiled bytecode; generated, ignored, not source. Not decoded. |
| `.pytest_cache/**` | 5 | Generated pytest state. Ignored. |
| `.ruff_cache/**` | 6 | Generated ruff state. Ignored. |

These are not part of the release artifact and should not be relied on as
evidence. They are excluded by `.gitignore`.

---

## 3. Empty, missing, duplicate and unused items

### Empty / near-empty

- No zero-byte **source** file exists.
- `app/__init__.py` and `app/common/__init__.py` contain only a one-line
  docstring (package markers, not logic).
- Zero-byte files exist only in generated caches (e.g. pytest `lastfailed`).

### Missing from the repository

- Authentication/authorization module and policy.
- A consumer or retention policy for `payment.events`.
- Database migration version table / idempotent migration entrypoint.
- Python lockfile, hashes or a `pyproject.toml` (ruff config / tool pins).
- Kubernetes manifests, probes and network policies (Phase 1 is Compose only).
- OpenTelemetry/tracing exporter; only W3C header propagation exists.
- `docs/adr/` referenced by `docs/DESIGN.md`.
- Dedicated test database target; `make test` currently points at the live DB.
- Partial unique index for dead-letter message ids.
- Container healthchecks for the six background services.

### Duplicate / repeated logic

- API responses expose the same UUID twice as `id` and `transaction_id`
  (`api.py`).
- The seed/truncate procedure is repeated in `002_seed_local.sql`,
  `tests/conftest.py`, `chaos-tests/scenarios/lib.sh` and legacy probes.
- The event contract exists both as the JSON Schema file and as a weaker
  fallback dict in `mq.py`.
- Transaction state and recovery rules are documented in DESIGN, README and
  history; the history copy is now intentionally retained under `history/`.

### Unused / write-only surface

- `_redact()` in `log_setup.py` is defined but never called.
- `create_pool()` and `db_transaction()` in `db.py` have no call site.
- `provider_reference` is read by the API but never written by the worker or
  reconciler.
- Legacy probes under `docs/audit/history/probes/` are not used by current
  tooling.

---

## 4. Dependency and execution map

```mermaid
flowchart LR
  C([Client]) -->|"POST /payments + Idempotency-Key"| API[api :8000]
  API -->|"one DB transaction: transactions + outbox_events"| PG[(PostgreSQL 16)]
  API -.->|"reads"| PG
  SW[sweeper] -->|"SELECT ... FOR UPDATE SKIP LOCKED"| PG
  SW -->|"publish persistent + confirm + mandatory"| X{{payment.exchange}}
  X -->|"payment.process"| QP[[payment.process quorum]]
  QP --> W1[worker-1]
  QP --> W2[worker-2]
  W1 -->|"claim / heartbeat / ledger / completed outbox"| PG
  W2 -->|"claim / heartbeat / ledger / completed outbox"| PG
  W1 -->|"transient failure: republish + ACK"| QR[[payment.retry TTL 10s]]
  W2 -->|"transient failure: republish + ACK"| QR
  QR -->|"DLX after TTL"| X
  QP -->|"reject / delivery-limit"| DX{{payment.dlx}}
  DX -->|"dead"| QD[[payment.dlq]]
  QD --> DH[dlq-handler]
  DH -->|"evidence + DEAD_LETTERED"| PG
  RP[reaper] -->|"stuck scan -> requested outbox"| PG
  RC[reconciler] -->|"UNKNOWN scan -> settle / retry"| PG
  X -->|"payment.events"| QE[[payment.events quorum]]
  QE -.->|"NO CONSUMER / NO RETENTION"| DROP([unbounded])
  API -.-> M[/metrics :9090/]
  SW -.-> M
  W1 -.-> M
  W2 -.-> M
  DH -.-> M
  RP -.-> M
  RC -.-> M
```

### 4.1 Synchronous vs asynchronous paths

| Path | Kind | Transaction boundary |
|---|---|---|
| `POST /payments` | Sync request | One DB transaction: insert transaction + outbox, then return 202. No broker call. |
| `GET /payments/{id}`, `GET /accounts/{id}`, `/healthz` | Sync request | Short read transaction; no writes. |
| Sweeper publish | Async | One DB transaction spans the batch select, all broker publishes/confirms, and the final outbox updates. |
| Worker claim | Async | One short DB transaction (`UPDATE ... RETURNING`). |
| Worker heartbeat | Async | Separate short DB transaction every heartbeat interval. |
| Worker ledger commit | Async | One DB transaction: lock transaction, lock accounts in id order, debit, credit, ledger pair, COMPLETED, completed outbox. ACK only after commit. |
| Retry handoff | Async | Publish to `payment.retry`, then ACK original. |
| DLQ handling | Async | One DB transaction for evidence + transaction parking; ACK after. Live lease causes NACK/requeue. |
| Reaper | Periodic | One DB transaction per scan batch. |
| Reconciler | Periodic | Candidate read, then one DB transaction per candidate. |
| `payment.completed` fan-out | Async | Outbox -> sweeper -> `payment.events`; no downstream consumer in this repo. |

### 4.2 Ownership boundaries

| State / side effect | Owner |
|---|---|
| Create payment and initial outbox event | API |
| Mark outbox published / backoff | Sweeper |
| Lease claim, heartbeat, normal ledger completion | Worker |
| Settle provider-ambiguous `UNKNOWN` | Reconciler (also writes ledger) |
| Dead-letter evidence and `DEAD_LETTERED` parking | DLQ handler |
| Re-emit stuck requested events | Reaper |
| Balances and ledger truth | PostgreSQL constraints/triggers + worker/reconciler |

### 4.3 Recovery layers

1. Outbox + sweeper republish if a broker publish is lost.
2. Lease + heartbeat + fencing token prevent a zombie worker from committing.
3. Reaper re-emits work for stuck PENDING/PROCESSING rows.
4. Reconciler resolves provider-ambiguous `UNKNOWN` rows.
5. DLQ handler preserves poison-message evidence and parks transactions.
6. DB constraints/triggers (idempotency, lease/state checks, ledger append-only,
   balanced-ledger deferred checks) are the final write gate.
7. Invariant views and Prometheus gauges detect drift; they do not prevent it.

---

## 5. Baseline versions and observed state

| Item | Value |
|---|---|
| Host | macOS (darwin), arm64 |
| Host Python | 3.9.6 (too old for the app; tests ran in `python:3.12-slim`) |
| Test Python | 3.12.16 |
| Docker Compose | v5.5.0 |
| PostgreSQL | `postgres:16-alpine` service |
| RabbitMQ | `rabbitmq:3.13-management-alpine` service |
| App runtime | `payment-core` image, Python 3.12, non-root UID 10001 |
| Running stack at baseline | 9 Compose services up: postgres, rabbitmq, api (healthy), sweeper, worker-1, worker-2, dlq-handler, reaper, reconciler |
| Compose validation | `docker compose config --quiet` -> exit 0 (**PASS**) |

### Queue state (read-only `rabbitmqctl`)

```text
payment.retry    classic  0 messages  0 consumers
payment.dlq      quorum   0 messages  1 consumer
payment.process  quorum   0 messages  2 consumers
payment.events   quorum   2 messages  0 consumers
```

`payment.events` already has 2 unconsumed messages. Its queue arguments contain
only `x-queue-type=quorum` (no max length, TTL or consumer).

### Baseline command results

| Check | Command | Result |
|---|---|---|
| Compose config | `docker compose ... config --quiet` | **PASS** |
| Schema/constraint smoke test | `make smoke-test` | **PASS** (11 EXPECTED OK markers, 10 expected errors, throwaway DB dropped) |
| Five live invariants | `make invariants` | **PASS** (mismatch 0, total balance 0, orphans 0, stuck 0, old unpublished outbox 0) |
| Test suite | pytest in `python:3.12-slim` against isolated `payment_gate1` | **FAIL**: 48 collected, 46 passed, 2 failed |
| Lint | `ruff check .` in `payment-core` | **FAIL**: 5 findings |
| Chaos suite | `make chaos` | **BLOCKED**: destructive (truncates business tables, stops RabbitMQ, freezes/kills workers); not run without explicit approval and a disposable stack |
| k6 load test | `k6 run ...` | **BLOCKED**: would mutate the running lab DB; k6 not installed |

The two pytest failures and the lint findings are analysed in
`docs/audit/PHASE_1_AUDIT_REPORT.md`. A `PASS` from the legacy history was not
reused anywhere in this table.

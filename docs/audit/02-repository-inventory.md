# Repository inventory and dependency map

Audit date: **2026-12-15**
Path: `/Users/tonynguyen/Downloads/payment-platform`
Revision control: **none** — the directory is not a git repository, so there is no
branch, commit, tag or history to compare against. All findings refer to the
working tree as audited plus the pre-patch snapshot stored at
`$TMPDIR/opencode/audit-backup/payment-platform-before.tgz`
(SHA-256 `9b47f592d48ebe6eb1d9fa24451669134c87a657c96672ddc5e6b8977212fd69`).

## 1. Size and composition

| Area | Files | Lines | Notes |
| --- | ---: | ---: | --- |
| Python application (`services/payment-core/app`) | 13 | 2,255 | 6 entrypoints + 6 common modules + 2 `__init__.py` (pre-patch) |
| Python tests (`services/payment-core/tests`) | 5 | 571 | 4 test modules + `conftest.py` (pre-patch) |
| SQL schema / seed / smoke tests | 3 | 714 | `001_init.sql`, `002_seed_local.sql`, `smoke_test.sql` |
| Local infrastructure | 5 | 324 | Compose, RabbitMQ definitions/config, Dockerfile, `.dockerignore` |
| CI / build automation | 4 | 334 | GitHub Actions, Makefile, `pytest.ini`, `requirements.txt` |
| Contracts | 1 | 99 | JSON Schema for every AMQP payload |
| Docs | 2 | 815 | `README.md`, `DESIGN.md` |
| Chaos tests | 9 | 1,214 | 5 scenarios, shared library, invariant assertions, k6 load test, README |
| Repository metadata | 2 | 43 | `.env.example`, `.gitignore` |
| **Total (pre-patch)** | **44** | **6,369** | `find ... -not -path '*/__pycache__/*' -not -path '*/.pytest_cache/*'` |

The hardening patch adds 5 files (context module and four regression-test
modules) and edits 17 existing files. The post-patch tree (excluding this
`docs/audit/` deliverable) is **49 files / 7,472 lines**. The pre-edit snapshot
manifest has 48 entries because it also captured four `.ruff_cache` artifacts
(44 source files + 4 cache files). See `04-verification.md` for the exact
before/after checksum procedure.

## 2. File inventory

Line counts in §2.1–2.3 are **post-patch**; the pre-patch totals are in §1.

### 2.1 Application processes

| File | Lines | Role | Listens / connects |
| --- | ---: | --- | --- |
| `app/api.py` | 329 | FastAPI edge: idempotent `POST /payments`, read APIs, `/healthz`; writes `transactions + outbox_events` in one DB transaction | HTTP `:8000`, PostgreSQL, metrics `:9090` |
| `app/sweeper.py` | 210 | Polls unpublished outbox rows (`FOR UPDATE SKIP LOCKED`), publishes with confirms, records backoff | PostgreSQL, RabbitMQ, metrics `:9090` |
| `app/worker.py` | 579 | Claims lease with fencing token, heartbeat, mock provider call, double-entry ledger commit, ACK after commit | PostgreSQL, RabbitMQ, metrics `:9090` |
| `app/dlq_handler.py` | 321 | Consumes `payment.dlq`, stores raw evidence, parks transaction `DEAD_LETTERED` once no live lease | PostgreSQL, RabbitMQ, metrics `:9090` |
| `app/reaper.py` | 96 | Re-emits `payment.requested` for stuck `PENDING` / expired `PROCESSING` rows | PostgreSQL, metrics `:9090` |
| `app/reconciler.py` | 282 | Resolves `UNKNOWN` rows from the mock provider record; settles ledger or returns to `PENDING` | PostgreSQL, metrics `:9090` |

### 2.2 Shared application modules

| File | Lines | Responsibility |
| --- | ---: | --- |
| `app/common/config.py` | 119 | `pydantic-settings` model for every process; pool/lease/chaos/metrics knobs |
| `app/common/context.py` | 183 | **New.** Correlation id + W3C `traceparent`/`tracestate` in `contextvars`; sanitisation and propagation helpers |
| `app/common/db.py` | 125 | psycopg v3 async pool; transaction helper sets `app.actor` and `lock_timeout` |
| `app/common/log_setup.py` | 176 | **Rewritten.** stdout JSON logs with stable schema, context filter, defensive redaction |
| `app/common/metrics.py` | 173 | Prometheus counters/histograms, `/metrics` server, opt-in invariant collector |
| `app/common/mq.py` | 224 | aio-pika robust connection, confirm publish, schema/size validation before processing |

### 2.3 Tests

| File | Lines | Coverage |
| --- | ---: | --- |
| `tests/conftest.py` | 209 | Truncate/reseed fixture, settings factory, `FakeMessage`, `FakeChannel` |
| `tests/test_db_guards.py` | 166 | Append-only ledger, illegal transitions, completed-without-ledger, lock timeout |
| `tests/test_idempotency.py` | 61 | Same key/body, same key/different body through the API |
| `tests/test_insufficient_funds.py` | 60 | No ledger / no balance movement on insufficient funds |
| `tests/test_worker_fencing.py` | 116 | Zombie worker cannot double-spend |
| `tests/test_dlq_handler.py` | 154 | **New.** DLQ body/outbox linkage, live-lease NACK |
| `tests/test_observability.py` | 170 | **New.** JSON log schema, context sanitisation, API→outbox→worker propagation |
| `tests/test_sweeper.py` | 142 | **New.** Sweeper context headers, legacy-row fallback, publish timeout |
| `tests/test_config.py` | 17 | **New.** Heartbeat < lease validation |

### 2.4 Database

| File | Lines | Contents |
| --- | ---: | --- |
| `db/migrations/001_init.sql` | 391 | 7 tables, state-machine/append-only/balance/completed-ledger triggers, 3 invariant views, partial outbox index |
| `db/migrations/002_seed_local.sql` | 120 | 4 fixed accounts + 1 completed funding transaction (10,000,000 VND) |
| `db/tests/smoke_test.sql` | 203 | 11 EXPECTED OK and 10 EXPECTED ERROR steps covering every guard |

### 2.5 Infrastructure, contracts, automation

| File | Lines | Contents |
| --- | ---: | --- |
| `infra/local/docker-compose.yml` | 151 | PostgreSQL 16, RabbitMQ 3.13, 7 `payment-core` services, healthchecks |
| `infra/local/rabbitmq/definitions.json` | 121 | users/vhost, 2 direct exchanges, 4 queues, 3 bindings |
| `infra/local/rabbitmq/rabbitmq.conf` | 10 | management/consumer-timeout settings |
| `services/payment-core/Dockerfile` | 36 | multi-stage Python 3.12 image, non-root UID 10001, contract baked in |
| `services/payment-core/requirements.txt` | 8 | runtime dependency ranges (no lockfile) |
| `contracts/payment-event.schema.json` | 99 | `payment.requested` / `payment.completed`, 3 properties, ≤64 KB |
| `.github/workflows/ci.yml` | 156 | schema smoke, ruff + pytest, image build + Trivy CRITICAL |
| `Makefile` | 166 | `up/down/reset/logs/smoke-test/invariants/test/chaos` |
| `chaos-tests/` | 1,214 | 5 destructive fault scenarios + invariant assertion library + k6 load script |

## 3. Dependency map

```mermaid
flowchart LR
  subgraph Edge
    API[api :8000]
  end
  subgraph Async
    SW[sweeper]
    W1[worker-1]
    W2[worker-2]
    DLQ[dlq-handler]
    RP[reaper]
    RC[reconciler]
  end
  PG[(PostgreSQL 16)]
  MQ[(RabbitMQ 3.13)]
  PR[Mock provider<br/>inside worker]

  API -->|"1 tx: INSERT transaction + outbox"| PG
  SW -->|"SELECT ... FOR UPDATE SKIP LOCKED"| PG
  SW -->|"publish payment.* + confirms"| MQ
  MQ -->|"payment.process"| W1
  MQ -->|"payment.process"| W2
  W1 -->|"claim / heartbeat / ledger / outbox"| PG
  W2 -->|"claim / heartbeat / ledger / outbox"| PG
  W1 -.->|"timeout simulation"| PR
  W2 -.->|"timeout simulation"| PR
  MQ -->|"payment.retry (TTL 10s) → process"| W1
  MQ -->|"payment.dlq"| DLQ
  DLQ -->|"dead_letter_messages + DEAD_LETTERED"| PG
  MQ -->|"payment.events (no consumer)"| DROP[unbounded queue]
  RP -->|"stuck scan → outbox"| PG
  RC -->|"UNKNOWN scan + provider_attempts"| PG
  RC -->|"settle / retry"| PG
  API -.->|"/metrics :9090"| PROM[Prometheus scrape]
  W1 -.->|"/metrics :9090"| PROM
  W2 -.->|"/metrics :9090"| PROM
  SW -.->|"/metrics :9090"| PROM
  DLQ -.->|"/metrics :9090"| PROM
  RP -.->|"/metrics :9090"| PROM
  RC -.->|"/metrics :9090 + invariant gauges"| PROM
```

### 3.1 Python runtime dependencies

| Package | Constraint | Used by |
| --- | --- | --- |
| `fastapi` | `>=0.115,<1` | API |
| `uvicorn` | `>=0.30,<1` | API |
| `pydantic` | `>=2,<3` | API, settings |
| `pydantic-settings` | `>=2.5,<3` | all entrypoints |
| `psycopg[binary,pool]` | `>=3.2,<4` | all entrypoints |
| `aio-pika` | `>=9.4,<10` | sweeper, worker, DLQ handler |
| `prometheus-client` | `>=0.20,<1` | all entrypoints |
| `jsonschema` | `>=4.23,<5` | worker/DLQ payload validation |

No lockfile or hashes are present; CI installs the same loose ranges. The
Docker image is the only reproducible artifact.

### 3.2 Coupling and boundaries

- The **API never talks to RabbitMQ**; it only writes the outbox. This is the
  central consistency boundary of the design.
- The **sweeper is the only producer** to `payment.exchange` for outbox rows;
  workers only republish to the default-exchange `payment.retry` queue.
- The **worker is the only writer** of ledger entries, `COMPLETED`, and
  `payment.completed`.
- The **reconciler is a second writer** of ledger entries for `UNKNOWN` rows;
  both paths share the same account locking order and DB constraints.
- The **DLQ handler is the only writer** of `dead_letter_messages`.
- The **reaper/reconciler** write only outbox rows / terminal states, never
  provider attempts.
- `contracts/payment-event.schema.json` is the cross-process wire contract; it
  is duplicated by a fallback dict in `mq.py` when the file is not on disk.

## 4. Runtime topology

| Compose service | Entrypoint | Replicas | Notes |
| --- | --- | ---: | --- |
| `postgres` | `postgres:16-alpine` | 1 | init scripts run once per volume |
| `rabbitmq` | `rabbitmq:3.13-management-alpine` | 1 | definitions loaded at first boot |
| `api` | `python -m app.api` | 1 | healthcheck `/healthz`; host `:8000` |
| `sweeper` | `python -m app.sweeper` | 1 | publisher confirms |
| `worker-1`, `worker-2` | `python -m app.worker` | 2 | competing consumers, prefetch 10 |
| `dlq-handler` | `python -m app.dlq_handler` | 1 | consumes `payment.dlq` |
| `reaper` | `python -m app.reaper` | 1 | 30s cycle |
| `reconciler` | `python -m app.reconciler` | 1 | 15s cycle + sole invariant collector |

RabbitMQ topology (from `definitions.json`):

| Object | Type | Key arguments | Consumers observed |
| --- | --- | --- | ---: |
| `payment.exchange` | direct exchange | durable | — |
| `payment.dlx` | direct exchange | durable | — |
| `payment.process` | quorum queue | `x-delivery-limit=3`, DLX `dead` | 2 |
| `payment.retry` | classic queue | `x-message-ttl=10000`, DLX back to `payment.process` | 0 |
| `payment.dlq` | quorum queue | no delivery limit | 1 |
| `payment.events` | quorum queue | no consumer | **0** (1 message stuck) |

## 5. Data model (7 tables)

| Table | Purpose | Key guards |
| --- | --- | --- |
| `accounts` | Balance cache + currency/status/`allow_negative` | non-negative check, composite `(id,currency)` uniqueness |
| `transactions` | Request + state machine + lease/fencing | unique `(client_id,idempotency_key)`, distinct accounts, currency FKs, status/lease/finished checks, immutable business fields + legal-transition trigger |
| `ledger_entries` | Append-only double-entry truth | `UNIQUE(transaction_id,entry_type)`, balanced deferred trigger, no UPDATE/DELETE/TRUNCATE |
| `transaction_events` | Append-only status audit | trigger records actor/from/to/fencing token |
| `outbox_events` | Transactional outbox | ≤64 KB payload, partial unpublished index |
| `dead_letter_messages` | Raw dead-letter evidence | FK to transaction (nullable), review status |
| `provider_attempts` | Mock provider call log | `UNIQUE(transaction_id,fencing_token)`, status check |

Invariant views: `v_account_balance_mismatch`, `v_ledger_orphans`,
`v_stuck_transactions`.

## 6. External interfaces

| Interface | Direction | Authentication | Contract |
| --- | --- | --- | --- |
| `POST /payments` | inbound HTTP | **none** | `PaymentCreate` + `Idempotency-Key`; 202 / 422 |
| `GET /payments/{id}` | inbound HTTP | **none** | full transaction row incl. `request_hash`, `lease_owner` |
| `GET /accounts/{id}` | inbound HTTP | **none** | full account row incl. balance |
| `GET /healthz` | inbound HTTP | none | DB round-trip |
| `:9090/metrics` | inbound scrape | none | Prometheus text |
| AMQP `payment.exchange` | outbound | guest/guest (lab) | JSON Schema, publisher confirms |
| AMQP `payment.dlq` | inbound | guest/guest | raw bytes + headers |
| PostgreSQL | outbound | password in env | SQL, triggers enforce invariants |

## 7. Configuration surface

All settings are read by every process from the same `Settings` model:
`DATABASE_URL`, `RABBITMQ_URL`, `INSTANCE_ID`, `ENVIRONMENT`, `LOG_FORMAT`,
`LEASE_SECONDS`, `HEARTBEAT_SECONDS`, `OUTBOX_POLL_INTERVAL_MS`,
`RABBITMQ_PUBLISH_TIMEOUT_SECONDS`, `REAPER_INTERVAL_SECONDS`,
`RECONCILER_INTERVAL_SECONDS`, `METRICS_PORT`, `ENABLE_INVARIANT_COLLECTOR`,
`API_PORT`, `DB_POOL_MIN_SIZE`, `DB_POOL_MAX_SIZE`, `DB_CONNECT_TIMEOUT`,
`DB_LOCK_TIMEOUT_MS`, `CHAOS_DELAY_MS`, `CHAOS_CRASH_AFTER_CLAIM`,
`CHAOS_PROVIDER_TIMEOUT`.

Defaults that matter operationally: lease 30 s, heartbeat 10 s, outbox poll
500 ms, publish confirm timeout 10 s, DB lock timeout 10 s, batch size 100,
prefetch 10, worker retry budget 5.

## 8. What is *not* in the repository

- No Kubernetes manifests (Phase 1 is Compose only, as stated by the task).
- No authentication/authorization service or policy.
- No consumer for `payment.events`.
- No tracing backend/OpenTelemetry SDK (W3C headers are propagated, not emitted
  as spans).
- No database migration framework/version table; `001_init.sql` is the only
  schema and is applied by image init.
- No Python lockfile, SAST config, coverage gate, or load-test CI job.
- No git metadata.

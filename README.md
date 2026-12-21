# Payment Reliability Lab

Hệ thống thanh toán mẫu tập trung vào **độ tin cậy**: DB là nguồn sự thật,
RabbitMQ chỉ là "chuông báo", và mọi cơ chế ở tầng ứng dụng đều có một chốt
chặn ở tầng DB (UNIQUE, CHECK, trigger). Thiết kế đầy đủ nằm ở [`docs/DESIGN.md`](docs/DESIGN.md).
Xem sơ đồ luồng tương tác trực quan (mở trực tiếp bằng trình duyệt): [`docs/architecture-visualizer.html`](docs/architecture-visualizer.html).

Repo gồm hai giai đoạn đã hoàn thành:

- **Giai đoạn 1 — hạ tầng local**: PostgreSQL (schema + seed) và RabbitMQ
  (topology) chạy bằng Docker Compose, có smoke test và kiểm tra bất biến.
- **Giai đoạn 2 — ứng dụng `payment-core`**: toàn bộ tiến trình
  (`api`, `sweeper`, `worker`, `dlq-handler`, `reaper`, `reconciler`) dùng
  chung **một codebase Python 3.12** (`asyncio` + `psycopg` v3 async pool +
  `aio-pika`) và **một image** `payment-core`, tách entrypoint riêng để
  scale/cô lập lỗi. Xem `services/payment-core/`.

## Kiến trúc

```mermaid
flowchart LR
    C(["Client"]) -->|"POST /payments<br/>Idempotency-Key"| API["Payment API"]
    API -->|"1 tx: INSERT transactions<br/>+ outbox_events"| PG[("PostgreSQL")]
    SW["Outbox Sweeper"] -->|"poll published_at IS NULL"| PG
    SW -->|"publish + confirm"| X{{"payment.exchange"}}
    X --> Q[["payment.process<br/>quorum, delivery-limit=3"]]
    Q --> W["Worker xN"]
    W -->|"claim lease, ghi sổ cái"| PG
    W -->|"lỗi tạm thời"| R[["payment.retry<br/>TTL 10s"]]
    R -->|"DLX quay lại"| X
    Q -->|"reject / vượt delivery-limit"| DLX{{"payment.dlx"}}
    DLX --> DLQ[["payment.dlq"]]
    DLQ --> DH["DLQ Handler"]
    DH -->|"DEAD_LETTERED + dead_letter_messages"| PG
    RP["Reaper / Reconciler"] -->|"quét giao dịch kẹt<br/>tạo lại outbox event"| PG
```

Nguyên tắc cốt lõi (chi tiết trong `docs/DESIGN.md`):

1. **DB là nguồn sự thật**; mất bản tin thì Reaper tạo lại từ DB.
2. **At-least-once + consumer idempotent** = hiệu ứng exactly-once về tiền.
3. **Bản tin chỉ mang `transaction_id`** (xem
   [`contracts/payment-event.schema.json`](contracts/payment-event.schema.json)),
   tối đa 64KB, không chứa dữ liệu tiền.
4. Mọi so sánh lease dùng `now()` của DB; worker cũ (zombie) bị chặn bởi
   **fencing token** và `UNIQUE (transaction_id, entry_type)` trên sổ cái.

## Chạy local

Yêu cầu: Docker (với Compose v2) và `make`.

```bash
cp .env.example .env   # biến môi trường cho các giai đoạn ứng dụng
make up                # PostgreSQL + RabbitMQ + 7 container payment-core, chờ healthy
make smoke-test        # kiểm chứng schema trên DB tạm (độc lập với DB chính)
make test              # chạy pytest integration (container python:3.12 tạm)
make chaos             # chạy 5 kịch bản chaos (chaos-tests/scenarios/)
make invariants        # 5 bất biến ở mục 8 của DESIGN.md
make logs              # xem log mọi service
make down              # dừng container (giữ volume dữ liệu)
make reset             # xoá volume rồi lên lại từ đầu (chạy lại migration + seed)
```

Bắn thử một giao dịch từ tài khoản khách `...00a1` sang merchant `...00b1`:

```bash
curl -X POST http://localhost:8000/payments \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: demo-payment-0001' \
  -d '{"client_id":"demo","source_account_id":"00000000-0000-0000-0000-0000000000a1","destination_account_id":"00000000-0000-0000-0000-0000000000b1","amount_minor":150000,"currency":"VND"}'
# -> 202 PENDING; vài giây sau:
curl http://localhost:8000/payments/<transaction_id>   # status: COMPLETED
```

| Mục tiêu | Lệnh |
| --- | --- |
| Lên hạ tầng | `make up` |
| Dừng hạ tầng | `make down` |
| Làm lại từ số 0 | `make reset` |
| Xem log | `make logs` |
| Smoke test schema | `make smoke-test` |
| Kiểm tra bất biến | `make invariants` |
| Integration test | `make test` |
| Chaos test (5 kịch bản) | `make chaos` |

`make up` chờ các healthcheck (`--wait`: PostgreSQL, RabbitMQ, API) hoàn tất rồi mới trả về. Container PostgreSQL
tự chạy `db/migrations/001_init.sql` rồi `db/migrations/002_seed_local.sql`
theo thứ tự alphabet khi volume dữ liệu được tạo lần đầu; `make reset`
(xoá volume) là cách chạy lại chúng.

Dịch vụ sau khi lên:

| Dịch vụ | Địa chỉ | Ghi chú |
| --- | --- | --- |
| PostgreSQL 16 | `localhost:5432` | user/db/password mặc định `payment` (xem `infra/local/docker-compose.yml`) |
| RabbitMQ AMQP | `localhost:5672` | `amqp://guest:guest@localhost:5672/` |
| RabbitMQ Management | http://localhost:15672 | `guest` / `guest` (administrator) |
| Payment API | http://localhost:8000 | `POST /payments`, `GET /payments/{id}`, `GET /accounts/{id}`, `GET /healthz` |
| Prometheus metrics | `9090` trong từng container app | mọi tiến trình đều serve `/metrics`; gauges bất biến chỉ do **reconciler** thu thập (`ENABLE_INVARIANT_COLLECTOR=true`, 15s) — tránh nhân bản truy vấn khi scale worker |

## Cấu trúc thư mục

```
.
├── .dockerignore                       # loại .git/.env/tests/chaos-tests/docs khỏi build context
├── .gitleaksignore                     # baseline exact fingerprints cho false positive / lịch sử test
├── .github/workflows/ci.yml            # CI DevSecOps: smoke/lint/pytest + UID check + Trivy, gitleaks, pip-audit
├── docs/
│   ├── DESIGN.md                       # Thiết kế nghiệp vụ & schema
│   └── architecture-visualizer.html    # Sơ đồ luồng tương tác (standalone, mở bằng trình duyệt)
├── contracts/
│   └── payment-event.schema.json       # JSON Schema cho payment.requested / payment.completed
├── db/
│   ├── migrations/
│   │   ├── 001_init.sql                # Schema: accounts, transactions, ledger, outbox, DLQ, views
│   │   └── 002_seed_local.sql          # 4 tài khoản test cố định + 10.000.000 VND nạp sẵn cho a1
│   └── tests/
│       └── smoke_test.sql              # Kịch bản kiểm chứng idempotency/lease/ledger/outbox/DLQ
├── services/payment-core/
│   ├── Dockerfile                      # multi-stage python:3.12-slim, USER 10001:10001 (PodSecurity restricted), image payment-core
│   ├── requirements.txt                # dependency runtime tối giản cho image production
│   ├── requirements-dev.txt            # dependency dev/test tách riêng (pytest, pytest-asyncio, httpx, ruff)
│   ├── pytest.ini
│   ├── tests/                          # integration test: idempotency, fencing, insufficient funds, DB guards
│   └── app/
│       ├── common/                     # config (pydantic-settings), db (async pool + app.actor), mq (aio-pika robust + validate ≤64KB trước json.loads), metrics (Prometheus mọi entrypoint; invariant collector chỉ khi ENABLE_INVARIANT_COLLECTOR=true), log_setup (log stdout: service/instance_id/transaction_id)
│       ├── api.py                      # FastAPI: idempotency CTE, GET payments/accounts, /healthz
│       ├── sweeper.py                  # outbox poll SKIP LOCKED -> publish confirm -> published_at/backoff
│       ├── worker.py                   # claim lease + heartbeat + fencing, ledger commit, chaos flags, provider timeout
│       ├── dlq_handler.py              # payment.dlq -> dead_letter_messages + DEAD_LETTERED
│       ├── reaper.py                   # 30s: re-emit payment.requested cho giao dịch kẹt (mục 5)
│       └── reconciler.py               # 15s: UNKNOWN -> COMPLETED/FAILED/PENDING qua provider_attempts
├── infra/local/
│   ├── docker-compose.yml              # postgres + rabbitmq + 7 container payment-core (api:8000, sweeper, worker-1/2, dlq-handler, reaper, reconciler)
│   └── rabbitmq/
│       ├── rabbitmq.conf               # definitions.local.path -> definitions.json (tên mới ở RabbitMQ 3.13, xem chú thích trong file)
│       └── definitions.json            # user guest + toàn bộ topology (xem mục 4.4 của DESIGN.md)
├── chaos-tests/
│   ├── scenarios/                      # 01–05: retry mạng, RabbitMQ sập, zombie worker, poison message, provider timeout (+ lib.sh, assert_invariants.sh)
│   ├── k6/load_test.js                 # tải đồng thời (ngoài make chaos)
│   └── README.md
├── Makefile
├── .env.example
└── .gitignore
```

## RabbitMQ topology

Khai báo sẵn trong `infra/local/rabbitmq/definitions.json`:

| Thành phần | Loại | Tham số chính |
| --- | --- | --- |
| `payment.exchange` | direct, durable | route theo `payment.process` / `payment.events` |
| `payment.dlx` | direct, durable | dead-letter exchange của `payment.process` |
| `payment.process` | quorum queue | `x-delivery-limit: 3`, DLX `payment.dlx`, routing key `dead` |
| `payment.retry` | classic, durable | TTL 10s, DLX quay về `payment.exchange` với routing key `payment.process` |
| `payment.dlq` | quorum queue | bind `payment.dlx` với routing key `dead`; chỉ DLQ Handler tiêu thụ |
| `payment.events` | quorum queue | bind `payment.exchange` với routing key `payment.events` (sự kiện `payment.completed`) |

## Dữ liệu seed (local)

`db/migrations/002_seed_local.sql` tạo 4 tài khoản cố định. Việc nạp tiền
cho khách `a1` đi qua **một giao dịch COMPLETED hợp lệ** (đủ 2 bút toán
DEBIT/CREDIT) từ tài khoản SYSTEM, nên tổng số dư toàn hệ thống luôn bằng 0
và cả ba view bất biến đều rỗng:

| UUID | Loại | Số dư |
| --- | --- | --- |
| `00000000-0000-0000-0000-00000000000f` | SYSTEM (allow_negative) | -10.000.000 VND |
| `00000000-0000-0000-0000-0000000000a1` | CUSTOMER | +10.000.000 VND |
| `00000000-0000-0000-0000-0000000000a2` | CUSTOMER | 0 VND |
| `00000000-0000-0000-0000-0000000000b1` | MERCHANT | 0 VND |

## Kiểm chứng

```bash
make up
make smoke-test   # tạo DB tạm payment_smoke, chạy 001_init.sql + smoke_test.sql;
                  # mọi bước EXPECTED ERROR phải lỗi đúng ràng buộc, mọi bước
                  # EXPECTED OK không được báo ERROR; DB tạm được xoá khi pass
make invariants   # 5 bất biến: lệch số dư cache/sổ cái, tổng số dư = 0,
                  # COMPLETED <=> đủ 2 bút toán, giao dịch kẹt, outbox treo
make test         # pytest integration (idempotency/fencing/DB guards)
make chaos        # 5 kịch bản chaos + bất biến sau mỗi kịch bản (xem chaos-tests/README.md)
```

## CI & Shift-Left Security

Workflow [`.github/workflows/ci.yml`](.github/workflows/ci.yml) chạy 3 job độc lập trên mỗi `push` / `pull_request`:

| Job | Cổng kiểm tra | Hành vi |
| --- | --- | --- |
| `build-test` | Schema smoke test, RabbitMQ topology check, `ruff`, `pytest`, build `payment-core:ci`, kiểm tra non-root `10001:10001` (config + runtime), `trivy` | Fail nếu lỗi test/lint, sai UID/GID `10001:10001`, hoặc có CVE mức `CRITICAL` (báo cáo `HIGH` được upload làm artifact) |
| `secret-scan` | `gitleaks` (quét working tree `dir` và toàn bộ lịch sử `git`) | Fail nếu phát hiện secret mới ngoài baseline exact-fingerprint trong [`.gitleaksignore`](.gitleaksignore) |
| `dependency-scan` | `pip-audit` trên cả `requirements.txt` (runtime) và `requirements-dev.txt` (dev/test) | Fail nếu phát hiện CVE trong dependency Python |

## Biến môi trường

Xem [`.env.example`](.env.example): `DATABASE_URL`, `RABBITMQ_URL`,
`LEASE_SECONDS=30`, `HEARTBEAT_SECONDS=10`, `OUTBOX_POLL_INTERVAL_MS=500`,
`REAPER_INTERVAL_SECONDS=30`, `RECONCILER_INTERVAL_SECONDS=15`,
`METRICS_PORT=9090`, `ENABLE_INVARIANT_COLLECTOR=false` (chỉ `true` ở
reconciler trong `infra/local/docker-compose.yml`),
`DB_POOL_MIN_SIZE=1`, `DB_POOL_MAX_SIZE=5`, `DB_CONNECT_TIMEOUT=5`, và các
cờ chaos (mặc định tắt): `CHAOS_DELAY_MS=0`,
`CHAOS_CRASH_AFTER_CLAIM=false`, `CHAOS_PROVIDER_TIMEOUT=false`.

# Phase 2.1A — Read-only Audit & Kubernetes Implementation Blueprint

**Repository:** `payment-platform-sre` (working tree tại `/Users/tonynguyen/Downloads/payment-platform`)
**Branch yêu cầu / ghi nhận:** `phase-2/ci-k8s-observability` `[CONFIG-VERIFIED]` (quan sát `git branch --show-current`)
**HEAD lúc audit:** `5f326ea5571685cc9461a2d4201959f724ffe8a1` `[CONFIG-VERIFIED]` (quan sát `git rev-parse HEAD`)
**Ngày:** 2026-12-17
**Phạm vi:** Chỉ đọc repo + quan sát read-only cluster/tool; chỉ tạo đúng tài liệu này. Không sửa CI, `.gitleaks.toml`, app code, Dockerfile, migrations, compose hay `deploy/k8s/*`.

## Quy ước tag bằng chứng

| Tag | Ý nghĩa trong tài liệu này |
|---|---|
| `[CODE-VERIFIED]` | Xác nhận trực tiếp từ source code, SQL migration/tests trong repo. |
| `[CONFIG-VERIFIED]` | Xác nhận từ file cấu hình/hạ tầng trong repo (`Dockerfile`, `docker-compose.yml`, `ci.yml`, `requirements.txt`, `.env.example`, `.gitignore`, `definitions.json`, `rabbitmq.conf`, báo cáo audit/scan) hoặc từ lệnh/quan sát read-only trên máy (Trivy offline, gitleaks, kubectl get). |
| `[PROPOSED]` | Đề xuất kỹ thuật cho Kubernetes / kế hoạch tiếp theo; **không phải** tính năng sẵn có của app. |
| `[UNVERIFIED]` | Repo/cluster chưa đủ bằng chứng; Chặng 2.2 phải để `PENDING`, không được trình bày như đã xác nhận. |

**PENDING** trong tài liệu nghĩa là chưa có bằng chứng và phải được xác minh/bổ sung ở chặng được ghi.

> Viết tắt: **P1AR** = `docs/audit/PHASE_1_AUDIT_REPORT.md`; **SSR** = `docs/audit/SECURITY_SCAN_REPORT.md`.

---

## 0. Pre-flight gate, scope lock & quan sát môi trường

| Kiểm tra | Kết quả | Bằng chứng / Tag |
|---|---|---|
| Nhánh hiện tại | `phase-2/ci-k8s-observability` | `git branch --show-current`; `[CONFIG-VERIFIED]` |
| `git status -s` trước khi viết | **Rỗng** — working tree sạch, không có file untracked/modified | `git status -s`; `[CONFIG-VERIFIED]` |
| File nguồn bắt buộc | Có `docs/audit/PHASE_1_AUDIT_REPORT.md` (2005 dòng), `docs/audit/SECURITY_SCAN_REPORT.md` (179 dòng), `.github/workflows/ci.yml`, `services/payment-core/Dockerfile`, `requirements.txt`, `app/**`, `infra/local/**`, `db/migrations/**` | `wc -l`/đọc file; `[CONFIG-VERIFIED]`/`[CODE-VERIFIED]` |
| Repo có sẵn `deploy/k8s/` hoặc `docs/phase-2/` | Không (chỉ `docs/audit`, `docs/DESIGN.md`) | `ls`; `[CONFIG-VERIFIED]` |
| Cluster đích | Context `orbstack`; node `orbstack` Ready, `v1.36.5+orb1`, runtime `docker://29.8.2` | `kubectl config current-context`; `kubectl get nodes -o wide`; `[CONFIG-VERIFIED]` (quan sát read-only) |
| StorageClass / DNS / API | Default `local-path` (`rancher.io/local-path`); CoreDNS + `local-path-provisioner` Running; API có `Ingress`, `NetworkPolicy`, `PodDisruptionBudget` | `kubectl get sc/ns/pods -A/api-resources`; `[CONFIG-VERIFIED]` (quan sát read-only) |
| Ingress controller / Prometheus CRD / CNI enforcement | Không thấy pod ingress/monitoring trong `kube-system`; chưa kiểm chứng CNI có enforce NetworkPolicy hay không | `kubectl get pods -A`/`api-resources`; **PENDING** `[UNVERIFIED]` |
| Tool read-only có sẵn | `gitleaks 8.30.1`, `trivy 0.77.0`, `pip-audit 2.10.1`, `kubectl v1.33.9` (Kustomize v5.6.0), `orb` 2.2.5; **không có** `safety`, `trufflehog`, `grype` | `which`/`--version`; `[CONFIG-VERIFIED]` |
| Scope lock | Chưa tạo/sửa file nào trước khi viết tài liệu này | `git status -s` rỗng; `[CONFIG-VERIFIED]` |

**Quan sát read-only bổ sung:** `gitleaks` chạy từ approved temp dir ngoài repo (`.../T/open_code/gl_phase21_*.json`); `trivy` chạy offline với DB local, output ghi ngoài repo; không thay đổi repo/CI/Docker/cluster. `[CONFIG-VERIFIED]`

---

## 1. Runtime Spec cho 6 tiến trình

### 1.1 Tổng hợp runtime (command, port, endpoint, khởi động, SIGTERM)

| Tiến trình | Command / args `[PROPOSED]` cho K8s (đối chiếu source) | Port app | Port/endpoint metrics | Health / readiness **thực tế** | Phụ thuộc khởi động | Hành vi `SIGTERM` (code hiện tại) | Tag |
|---|---|---|---|---|---|---|---|
| **api** | `python -m app.api` (không args; đọc `API_PORT`, mặc định 8000). Dockerfile CMD `uvicorn app.api:app --host 0.0.0.0 --port 8000` cũng chạy được nhưng hardcode port 8000 và không dùng wiring signal của `main()` | `8000` (`API_PORT`) | `9090` (`/metrics`) | `GET /healthz` → thực hiện `SELECT 1` trong DB; 200 `{"status":"ok","instance_id":...}`, 503 khi DB lỗi. **Không có** `/livez` hay `/readyz` riêng | DB bắt buộc: `Database.connect()` mở pool + `SELECT 1` fail-fast (ngân sách `DB_CONNECT_TIMEOUT + 2s`, mặc định 7s) → exit nếu DB không tới được; cần schema/migration đã chạy; **không phụ thuộc RabbitMQ**; metrics server khởi động trong lifespan | `stop_event` không dùng cho API; `python -m app.api` cài handler `SIGTERM/SIGINT` đặt `uvicorn.Server.should_exit=True`; uvicorn ngừng nhận request, drain request in-flight rồi chạy lifespan shutdown: set stop metrics → `db.close()`. Không có hard deadline trong code; K8s grace là biên | `[CODE-VERIFIED]` (`api.py:268-324`, `db.py:59-90`, `metrics.py:91-101`, `Dockerfile`) |
| **sweeper** | `python -m app.sweeper` (không args) | Không có | `9090` (`/metrics`) | **Không có** HTTP health/readiness; chỉ `/metrics` HTTP 200 (không kiểm tra DB/MQ/loop readiness) | DB fail-fast (`connect()` + `SELECT 1`); RabbitMQ `connect_robust` + channel publisher confirms; cần exchange `payment.exchange`/binding khi publish (lỗi được log và retry theo interval); cần bảng `outbox_events`; không consume queue | `SIGTERM` set `stop_event`; `run_sweeper` **hoàn tất batch hiện tại** (`publish_batch`: transaction lấy tối đa 100 row, publish confirm tuần tự, timeout từng publish `RABBITMQ_PUBLISH_TIMEOUT_SECONDS=10s`) rồi mới exit; không kiểm tra `stop_event` giữa các row; finally stop metrics → close MQ → close DB. Batch xấu lý thuyết 100×10s = ~1000s (`AUD-P1-08`); `SIGKILL` sẽ rollback transaction chưa commit (an toàn nhờ `message_id`) | `[CODE-VERIFIED]` (`sweeper.py:86-210`, `mq.py:166-224`) |
| **worker** | `python -m app.worker` (không args) | Không có | `9090` (`/metrics`) | **Không có** HTTP health/readiness; chỉ `/metrics` HTTP 200 | DB fail-fast; RabbitMQ robust + channel publisher confirms + `prefetch_count=10`; consume queue **đã tồn tại** `payment.process` (`get_queue` passive, cần definitions/topology); cần schema/lease/heartbeat | `SIGTERM` set `stop_event`; **cancel consumer** (`queue.cancel`) ngừng nhận delivery mới; chờ các task in-flight drain tối đa **10s hardcoded** (`asyncio.wait_for(..., timeout=10)`), heartbeat của task vẫn chạy trong lúc chờ; nếu quá 10s log warning rồi đóng metrics → MQ → DB. `test_graceful_shutdown` xác nhận với delay 6s: row giữ `PROCESSING`, drain xong commit + ACK, exit 0, queue rỗng | `[CODE-VERIFIED]` (`worker.py:551-603`, `mq.py:226-243`, `tests/test_graceful_shutdown.py`) |
| **dlq_handler** | `python -m app.dlq_handler` (không args) | Không có | `9090` (`/metrics`) | **Không có** HTTP health/readiness; chỉ `/metrics` HTTP 200 | DB fail-fast; RabbitMQ robust + publisher confirms + `prefetch_count=10`; consume queue tồn tại `payment.dlq`; cần topology DLX/DLQ; schema `dead_letter_messages` | `SIGTERM` set `stop_event`; cancel consumer → chờ in-flight tối đa **10s** (hardcoded) → stop metrics → close MQ → close DB. Trong handler, nhánh transaction `PROCESSING` còn lease active chờ tối đa 2s (interruptible bởi `stop_event`) rồi `nack(requeue=True)`; không có bound số lần requeue (`AUD-P1-10`) | `[CODE-VERIFIED]` (`dlq_handler.py:390-468`, `tests/test_dlq_handler.py`) |
| **reaper** | `python -m app.reaper` (không args) | Không có | `9090` (`/metrics`) | **Không có** HTTP health/readiness; chỉ `/metrics` HTTP 200 | DB fail-fast; không dùng RabbitMQ; cần schema/bảng `transactions`, `outbox_events` | `SIGTERM` set `stop_event`; loop chỉ kiểm tra `stop_event` **giữa các cycle** → hoàn tất `reap_once` hiện tại (một câu SQL `INSERT ... SELECT ... LIMIT 100 FOR UPDATE OF t SKIP LOCKED`) rồi stop metrics → close DB; câu SQL có thể chờ lock tới `DB_LOCK_TIMEOUT_MS=10s`, statement timeout chưa có (`AUD-P2-05`) | `[CODE-VERIFIED]` (`reaper.py:26-96`, `db.py:106-111`) |
| **reconciler** | `python -m app.reconciler` (không args) | Không có | `9090` (`/metrics`) | **Không có** HTTP health/readiness; chỉ `/metrics` HTTP 200; gauges invariant chỉ xuất hiện nếu `ENABLE_INVARIANT_COLLECTOR=true` | DB fail-fast; không dùng RabbitMQ; cần schema/`provider_attempts`/`outbox_events`; task invariant collector chạy mỗi 15s **chỉ khi** `ENABLE_INVARIANT_COLLECTOR=true` (compose bật riêng trên reconciler) | `SIGTERM` set `stop_event`; `reconcile_once` lấy tối đa 100 candidate rồi xử lý tuần tự, **không kiểm tra `stop_event` giữa các candidate**; `reconcile_one` là transaction riêng, có `lock_timeout=10s`; chỉ thoát sau khi xong cycle → finally stop metrics → close DB. Worst-case lý thuyết 100×10s ≈ 1000s; `AUD-P2-07` OPEN, test slow-batch SIGTERM BLOCKED | `[CODE-VERIFIED]` (`reconciler.py:50-344`, `metrics.py:105-173`) |

### 1.2 Ràng buộc `replicas`: *cho phép chạy nhiều* vs *đã kiểm chứng an toàn đồng thời*

| Tiến trình | Cơ chế cho phép nhiều replica | **Cho phép chạy nhiều?** | **Đã kiểm chứng an toàn đồng thời?** | Đề xuất local overlay 2.2 | Tag / Bằng chứng |
|---|---|---|---|---|---|
| **api** | Stateless; idempotency chặn bằng UNIQUE `(client_id, idempotency_key)` + CTE một transaction; không session in-memory | Có | **Có (một phần)**: 20-way race probe trong audit cho 1 transaction/1 outbox/1 distinct id; `test_idempotency` 3/3 PASS; chưa có load test nhiều pod thực tế | `replicas: 1` `[PROPOSED]` (có thể scale >1; cần `INSTANCE_ID` unique) | `[CODE-VERIFIED]` `api.py:47-70,183-260`; P1AR §4.2/§15; `[PROPOSED]` |
| **sweeper** | `FOR UPDATE SKIP LOCKED`, batch transaction, `message_id = str(outbox.id)`, retry cùng id | Có theo thiết kế SQL | **Không**: P1AR §13.3.2 ghi “Two concurrent sweepers exclude each other — **BLOCKED** (not re-run; no runtime claim inherited)”; chưa có test đồng thời | `replicas: 1` `[PROPOSED]`; scale >1 `PENDING` | `[CODE-VERIFIED]` `sweeper.py:43-56,86-164`; P1AR §13.3.2; `[UNVERIFIED]` đồng thời |
| **worker** | Claim lease nguyên tử `fencing_token+1`, heartbeat+owner guard, commit kiểm token, UNIQUE ledger entry; `prefetch=10`; `payment.process` quorum queue | Có | **Có một phần**: `test_worker_fencing.py` mô phỏng 2 worker logic (token 1/2), zombie bị fence, đúng 1 cặp DEBIT/CREDIT; `test_bidirectional_transfer` 5 vòng opposite-direction PASS; **chưa** kiểm chứng tải nhiều pod/pool starvation (`AUD-P1-16` BLOCKED) | `replicas: 2` `[PROPOSED]` (giống compose worker-1/worker-2) | `[CODE-VERIFIED]` `worker.py:77-156,280-345`; `tests/test_worker_fencing.py`; P1AR §13.3.1; `[UNVERIFIED]` tải nhiều pod |
| **dlq_handler** | DESIGN cho phép 1-2 instance; `uq_dlm_message_id` + `INSERT ... ON CONFLICT (message_id) DO NOTHING` trong cùng transaction với cập nhật transaction | Có (1-2 theo DESIGN) | **Có một phần**: `test_concurrent_redelivery_stores_one_evidence_row` (2 handler race) PASS, đúng 1 evidence row; chưa test 2 consumer broker thật; `message_id=NULL` không dedup được; `AUD-P1-10` unbounded requeue | `replicas: 1` `[PROPOSED]` | `[CODE-VERIFIED]` `dlq_handler.py:318-380`; `tests/test_dlq_handler.py:331-360`; `001_init.sql` `uq_dlm_message_id`; `[UNVERIFIED]` multi-consumer broker |
| **reaper** | SQL một câu `FOR UPDATE OF t SKIP LOCKED` + `NOT EXISTS` outbox gần 5 phút; không có unique constraint outbox | Có theo thiết kế SQL | **Không**: `test_reaper` chỉ test 1 process; chưa có test 2 reaper đồng thời | `replicas: 1` `[PROPOSED]` | `[CODE-VERIFIED]` `reaper.py:26-48`; `tests/test_reaper.py`; P1AR §13.3.4; `[UNVERIFIED]` đồng thời |
| **reconciler** | Candidate query không lock; từng `reconcile_one` dùng `FOR UPDATE OF t SKIP LOCKED` + kiểm `fencing_token`; comment source nói “safe with several reconcilers” | Có về transaction | **Không đủ**: chưa có test nhiều reconciler đồng thời; `AUD-P2-08` **flag collector static** → scale >1 với `ENABLE_INVARIANT_COLLECTOR=true` sẽ nhân bản collector/race gauge; scale-out test BLOCKED | `replicas: 1` `[PROPOSED]` **bắt buộc** giữ 1 khi collector=true đến khi F-5; nếu scale >1 phải tắt collector trước và vẫn `PENDING` kiểm chứng | `[CODE-VERIFIED]` `reconciler.py:1-18,50-75,276-296`, `metrics.py:45-50,105-173`, `config.py:66-71`; P1AR `AUD-P2-08`; `[UNVERIFIED]` scale-out |

> **Quy tắc 2.2:** Các giá trị `replicas` trên là `[PROPOSED]` cho overlay local; không được tuyên bố “HA đã kiểm chứng” cho sweeper/reaper/reconciler/DLQ chỉ vì SQL có `SKIP LOCKED`/unique index. `[CODE-VERIFIED]` cho cơ chế; `[UNVERIFIED]` cho runtime đồng thời.

### 1.3 `terminationGracePeriodSeconds` đề xuất — đối chiếu lease 30s

| Tiến trình | `terminationGracePeriodSeconds` đề xuất | Căn cứ đối chiếu lease 30s / code | Ghi chú / Tag |
|---|---|---|---|
| **api** | `30` | Không có lease; `uvicorn` drain request + lifespan shutdown; chưa có bằng chứng max request duration | `[PROPOSED]`; **PENDING** đo latency request/k6 để chốt (có thể tăng nếu request >30s) |
| **worker** | `45` | Nội bộ app: cancel consumer rồi drain tối đa **10s** hardcoded; lease `LEASE_SECONDS=30`, heartbeat `HEARTBEAT_SECONDS=10`; `45 = 30 (lease) + 10 (drain) + 5 (margin)` `[CODE-VERIFIED]` tham số, `[PROPOSED]` giá trị. Nếu K8s SIGKILL trước 10s, task chưa commit/ACK sẽ bị kill; message quay lại broker/lease hết hạn (tối đa 30s kể từ heartbeat cuối; reaper còn chờ thêm `+10s` theo SQL `lease_expires_at < now() - 10s` → phát hiện tối đa ~40s) | `[PROPOSED]`; không thay thế `AUD-P2-05`; nếu grace <10s sẽ cắt drain; nếu > lease đảm bảo pod không bị kill trước khi drain app xong |
| **dlq_handler** | `45` | Copy drain timeout 10s hardcoded + lease 30s của hệ thống; trên thực tế DLQ handler không giữ lease nhưng có chờ 2s/nhánh requeue; `45` là biên an toàn đồng nhất | `[PROPOSED]`; handler dùng chung mô hình shutdown |
| **sweeper** | `45` | Drain hiện tại không bound ngoài batch 100 × publish timeout 10s (xấu nhất ~1000s nếu broker half-open, `AUD-P1-08`); 45s **không đủ** cho worst-case đó, chỉ là safety cap để K8s SIGKILL → rollback transaction an toàn nhờ `message_id`/idempotency. Không được xem 45s là fix `AUD-P1-08` | `[PROPOSED]` + `[UNVERIFIED]` slow-broker SIGTERM; fix thật ở F-8/PR riêng |
| **reaper** | `45` | Một câu SQL có thể chờ lock tối đa 10s (`DB_LOCK_TIMEOUT_MS`), statement timeout chưa có (`AUD-P2-05`); 45s đủ cho lock timeout + margin, không đủ nếu query kẹt không phải lock | `[PROPOSED]`; `[UNVERIFIED]` khi `AUD-P2-05` mở |
| **reconciler** | `45` | Cycle hiện tại có thể gồm 100 candidate, mỗi candidate có `lock_timeout=10s` + query; 45s **không đủ** cho worst-case (lý thuyết ~1000s) và **không thay thế** fix `AUD-P2-07`. Phải chọn Phương án A (sửa code kiểm `stop_event` giữa candidate, tốt nhất thêm cancel candidate hiện tại) ở PR 2.1.5 Pre-K8s; nếu chưa fix, K8s sẽ SIGKILL sau 45s, rollback transaction đang mở (an toàn dữ liệu) nhưng shutdown không graceful | `[PROPOSED]` + `[CODE-VERIFIED]` hành vi loop; `[UNVERIFIED]` max batch time (không có bằng chứng đo) |

**Kết luận lease/grace:** `LEASE_SECONDS=30`, `HEARTBEAT_SECONDS=10` `[CONFIG-VERIFIED]` (`config.py:37-39`, `.env.example`, compose). `terminationGracePeriodSeconds=45` cho 5 tiến trình nền là đề xuất hợp lý `[PROPOSED]` vì > drain timeout 10s + > lease 30s, có margin 5s. Tuy nhiên grace **không phải** cơ chế sửa `AUD-P2-07`/`AUD-P1-08`, và không thay thế DB timeouts (`AUD-P2-05`). Không có bằng chứng max thời gian batch reconciler/sweeper trên môi trường thật → mọi con số “worst-case 1000s” chỉ là suy luận từ code (`LIMIT 100` × `lock_timeout 10s`/publish timeout 10s), không phải kết quả đo `[CODE-VERIFIED]` + `[UNVERIFIED]` đo thời gian thực.

### 1.4 Đường dẫn ghi tạm / file hệ thống khi `readOnlyRootFilesystem: true`

| Hạng mục | Bằng chứng | Đề xuất K8s 2.2 |
|---|---|---|
| App code ghi file/temp | Không có lời gọi ghi file trong `services/payment-core/app/**`: grep `open(...,'w')`, `Path.write*`, `tempfile`, `mkstemp`, `NamedTemporaryFile`, `/tmp` → 0; SSR §A.2 cũng ghi “Temp files 0 in application code” `[CODE-VERIFIED]`/`[CONFIG-VERIFIED]` | `readOnlyRootFilesystem: true` cho tất cả container `[PROPOSED]` |
| Log | Log ghi ra **stdout** qua `logging.StreamHandler(sys.stdout)`, JSON/text `[CODE-VERIFIED]` `log_setup.py` | K8s thu log stdout; không cần writable log dir |
| Python bytecode | Dockerfile **không** set `PYTHONDONTWRITEBYTECODE=1` (chỉ `PYTHONUNBUFFERED=1`, `PYTHONPATH=/app`, `PIP_NO_CACHE_DIR=1`) `[CONFIG-VERIFIED]`; khi root filesystem read-only, Python có thể cố tạo `__pycache__` trong `/app` (thường bỏ qua lỗi nhưng gây noise I/O) | Set env `PYTHONDONTWRITEBYTECODE=1` (ConfigMap/Dockerfile pre-K8s) `[PROPOSED]`; dự phòng `PYTHONPYCACHEPREFIX=/tmp/pycache` hoặc mount `emptyDir` `/tmp` |
| Contract JSON schema | Đọc `/app/contracts/payment-event.schema.json` (COPY read-only trong image); fallback schema built-in trong code `[CODE-VERIFIED]` `mq.py:_load_schema`, Dockerfile | Không cần volume writable; giữ file read-only trong image; nếu set `PAYMENT_EVENT_SCHEMA_PATH` trỏ `/app/contracts/payment-event.schema.json` |
| Dependencies / runtime | `psycopg[binary]`, `aio-pika`, FastAPI/uvicorn, Prometheus client chỉ dùng network/DB/broker; không có cache đĩa do app yêu cầu `[CODE-VERIFIED]`/`[CONFIG-VERIFIED]` | Mount `emptyDir` tại `/tmp` (`medium: Memory` tùy chọn, `sizeLimit` `[PROPOSED]`) + env `TMPDIR=/tmp`; không mount `/app` writable |
| `HOME` / user | Image `USER 10001:10001`, `useradd --no-create-home`, `home` không có `[CONFIG-VERIFIED]` Dockerfile | Giữ `runAsUser: 10001`, `runAsGroup: 10001`, `fsGroup: 10001`, `allowPrivilegeEscalation: false`, `capabilities.drop: ["ALL"]`, `seccompProfile: RuntimeDefault` `[PROPOSED]`; **PENDING** kiểm chứng container chạy thật với readOnlyRootFilesystem + emptyDir `/tmp` ở 2.2 |
| Dashboard/static | Không có asset ghi đĩa; API chỉ DB + JSON `[CODE-VERIFIED]` | Không cần writable layer |

---

## 2. Phân loại Env Var & Secret

**Nguồn:** `services/payment-core/app/common/config.py:20-119` (`Settings`, `env_file=".env"`, `env_prefix` mặc định không có, `extra="ignore"`), `mq.py:70-88` đọc trực tiếp `PAYMENT_EVENT_SCHEMA_PATH`, `.env.example`, `infra/local/docker-compose.yml:5-30`, `Dockerfile`, `ci.yml`, `definitions.json` `[CODE-VERIFIED]`/`[CONFIG-VERIFIED]`.

**Quy tắc phân loại đề xuất:** giá trị không nhạy cảm → ConfigMap; DSN/mật khẩu/token/URL có credential → Secret (`secretGenerator` từ file bị `.gitignore`); định danh duy nhất theo pod → Downward API (`metadata.name`) thay vì ConfigMap dùng chung `[PROPOSED]`.

### 2.1 Biến môi trường ứng dụng (Settings)

| Biến | Loại K8s đề xuất | Tiến trình dùng | Default local (không nhạy cảm) | Rủi ro nếu thiếu/sai | Tag |
|---|---|---|---|---|---|
| `DATABASE_URL` | **Secret** (DSN có mật khẩu) | Cả 6 tiến trình + Migration Job | `postgresql://payment:payment@localhost:5432/payment` (có credential local; không đưa vào ConfigMap) | Thiếu → rơi default `localhost` trong pod → `Database.connect()` fail-fast/CrashLoop; sai role có thể dùng superuser thay vì `payment_app`; lộ DSN nếu để ConfigMap | `[CODE-VERIFIED]` `config.py:28`; `[PROPOSED]` Secret |
| `RABBITMQ_URL` | **Secret** | sweeper, worker, dlq_handler (API/reaper/reconciler không dùng) | `amqp://guest:guest@localhost:5672/` (credential local, không đưa ConfigMap) | Thiếu → default localhost → consumer/producer fail; với API không ảnh hưởng khởi động; lộ credential nếu ConfigMap | `[CODE-VERIFIED]` `config.py:29`; `[PROPOSED]` Secret |
| `INSTANCE_ID` | **Downward API** `metadata.name` (hoặc default hostname của pod) | worker (lease_owner/audit actor), tất cả entrypoint (log/actor: `api-<id>`, `worker-<id>`, …) | Mặc định `socket.gethostname()` (trong container là hostname/pod name) | Thiếu vẫn có default; **sai** nếu đặt trùng cùng giá trị cho nhiều replica → lease owner/audit actor trùng, khó truy vết và fencing owner guard có thể trùng logic; dùng chung ConfigMap là lỗi thiết kế | `[CODE-VERIFIED]` `config.py:18-21,34`; `[PROPOSED]` Downward API |
| `ENVIRONMENT` | ConfigMap | Cả 6 | `local` | Thiếu → vẫn `local`, log môi trường sai trong cụm; không ảnh hưởng logic | `[CODE-VERIFIED]` `config.py:37` |
| `LOG_FORMAT` | ConfigMap | Cả 6 | `json` | Thiếu → `json` (tốt cho K8s); giá trị khác `json` hoặc `text` làm Settings validation fail lúc khởi động | `[CODE-VERIFIED]` `config.py:41-42` |
| `LEASE_SECONDS` | ConfigMap | worker (claim/heartbeat), ảnh hưởng vận hành toàn hệ | `30` | Thiếu → 30; quá nhỏ → worker khác/reaper lấy lại khi xử lý chậm; phải > `HEARTBEAT_SECONDS` (validator) | `[CODE-VERIFIED]` `config.py:45,101-110` |
| `HEARTBEAT_SECONDS` | ConfigMap | worker | `10` | Thiếu → 10; `>= LEASE_SECONDS` → ValidationError lúc khởi động; quá lớn → lease hết hạn trước heartbeat | `[CODE-VERIFIED]` `config.py:46,103-107` |
| `OUTBOX_POLL_INTERVAL_MS` | ConfigMap | sweeper | `500` | Thiếu → 500ms; quá cao → trễ publish; quá thấp → polling DB nhiều; `>=1` | `[CODE-VERIFIED]` `config.py:49` |
| `RABBITMQ_PUBLISH_TIMEOUT_SECONDS` | ConfigMap | sweeper, worker | `10.0` | Thiếu → 10s; phải >0; quá lớn kéo dài lock outbox/republish (`AUD-P1-08`/timeout từng message) | `[CODE-VERIFIED]` `config.py:54` |
| `REAPER_INTERVAL_SECONDS` | ConfigMap | reaper | `30` | Thiếu → 30s; quá lớn → chậm re-emit; quá thấp → polling nhiều (không có unique outbox) | `[CODE-VERIFIED]` `config.py:57` |
| `RECONCILER_INTERVAL_SECONDS` | ConfigMap | reconciler | `15` | Thiếu → 15s; quá lớn → UNKNOWN chậm xử lý; quá thấp → tăng tải DB | `[CODE-VERIFIED]` `config.py:58` |
| `METRICS_PORT` | ConfigMap | Cả 6 | `9090` | Thiếu → 9090; **sai** nếu API đặt trùng `API_PORT` (8000) → bind conflict fail | `[CODE-VERIFIED]` `config.py:61`; `start_http_server` bind 0.0.0.0 |
| `ENABLE_INVARIANT_COLLECTOR` | ConfigMap | reconciler (compose bật `true` riêng); mặc định false cho mọi process | `false` (except compose reconciler = `true`) | Thiếu → false: không có invariant gauges; đặt `true` trên mọi pod/replica >1 → `AUD-P2-08` (nhân bản query/gauge race) | `[CODE-VERIFIED]` `config.py:66-71`, `metrics.py:121-158`, compose:139-147 |
| `API_PORT` | ConfigMap | api (chỉ tác dụng với `python -m app.api`) | `8000` | Thiếu → 8000 (nhưng nếu dùng Dockerfile CMD uvicorn hardcode 8000, env này bị bỏ qua) | `[CODE-VERIFIED]` `config.py:74-76`, `api.py:307-312`, Dockerfile CMD |
| `CHAOS_DELAY_MS` | ConfigMap (local test only; **không** bật production) | worker | `0` | Thiếu → 0; bật >0 trong cluster thật → chậm xử lý/giữ lease kéo dài | `[CODE-VERIFIED]` `config.py:79` |
| `CHAOS_CRASH_AFTER_CLAIM` | ConfigMap (local test only) | worker | `false` | Bật `true` trong cluster → `os._exit(1)` sau khi claim, gây crash-loop/DLQ | `[CODE-VERIFIED]` `config.py:80`, `worker.py:421-425` |
| `CHAOS_PROVIDER_TIMEOUT` | ConfigMap (local test only) | worker | `false` | Bật `true` trong cluster → mọi payment đi nhánh mock timeout/UNKNOWN | `[CODE-VERIFIED]` `config.py:81`, `worker.py:428-430` |
| `DB_POOL_MIN_SIZE` | ConfigMap | Cả 6 | `1` | Thiếu → 1; `min > max` → ValidationError; sizing thấp ảnh hưởng throughput | `[CODE-VERIFIED]` `config.py:85-86,94-99` |
| `DB_POOL_MAX_SIZE` | ConfigMap | Cả 6 | `5` | Thiếu → 5; tổng connection = pods × max phải dưới `max_connections` PostgreSQL; mặc định 5 < worker prefetch 10 (`AUD-P1-16`) → nguy cơ đói heartbeat | `[CODE-VERIFIED]` `config.py:87`, compose comment 35 connections; P1AR `AUD-P1-16` |
| `DB_CONNECT_TIMEOUT` | ConfigMap | Cả 6 | `5.0` | Thiếu → 5s; probe khởi động `Database.connect()` dùng budget `max(value,1)+2` = 7s; quá nhỏ với mạng chậm → fail-start | `[CODE-VERIFIED]` `config.py:88`, `db.py:74-90` |
| `DB_LOCK_TIMEOUT_MS` | ConfigMap | Cả 6 | `10000` | Thiếu → 10s; `0` tắt bảo vệ lock timeout → nguy cơ worker chờ lock mãi, mất heartbeat; vẫn không thay thế statement timeout (`AUD-P2-05`) | `[CODE-VERIFIED]` `config.py:94`, `db.py:106-111,150-154` |
| `PAYMENT_EVENT_SCHEMA_PATH` | ConfigMap (optional) / không set | worker, dlq_handler (schema loader `mq.py`); nếu không set tự dò `/app/contracts/...` | Không set (image có `/app/contracts/payment-event.schema.json`); `.env.example` comment ví dụ `/app/contracts/payment-event.schema.json` | Sai đường dẫn → log warning và fallback schema built-in (khác contract file) → có thể chấp nhận payload lệch schema thật; ưu tiên set đúng path trong production `[PROPOSED]` | `[CODE-VERIFIED]` `mq.py:70-111`, `.env.example:25-26` |

### 2.2 Biến môi trường hạ tầng / Secret của Postgres & RabbitMQ

| Biến | Loại K8s đề xuất | Tiến trình dùng | Default local | Rủi ro nếu thiếu/sai | Tag |
|---|---|---|---|---|---|
| `POSTGRES_USER` | ConfigMap/Secret tùy role (local: ConfigMap; production: tách owner/migrator/app) | Postgres init, Migration Job (hiện compose dùng `payment` cho cả app lẫn migrate!) | `payment` | Thiếu → `postgres:16-alpine` mặc định `postgres` superuser; app dùng chung owner/superuser nếu không tách role (`AUD-P1-14`) | `[CONFIG-VERIFIED]` compose:46-51, `Makefile:17`; `[CODE-VERIFIED]` `db.py`; `[PROPOSED]` tách role |
| `POSTGRES_PASSWORD` | **Secret** | Postgres init, DSN của app/migrator | `payment` (local only) | Thiếu → image yêu cầu password/khởi động fail hoặc default yếu; lộ nếu ConfigMap | `[CONFIG-VERIFIED]` compose:47; `[PROPOSED]` Secret |
| `POSTGRES_DB` | ConfigMap | Postgres init, migration | `payment` | Thiếu → mặc định `postgres`/DB sai → app kết nối DB không có schema | `[CONFIG-VERIFIED]` compose:48 |
| `RABBITMQ_DEFAULT_USER` | **Secret** (hoặc entrypoint image) | RabbitMQ container (seed user nếu definitions không tạo) | `guest` (local only) | Thiếu → default user `guest`; không nên dùng admin `guest` ngoài local | `[CONFIG-VERIFIED]` compose:53-55, definitions.json; `[PROPOSED]` Secret |
| `RABBITMQ_DEFAULT_PASS` | **Secret** | RabbitMQ container | `guest` (local only) | Thiếu/admin mặc định yếu; definitions.json hiện hardcode `guest/guest` `[CONFIG-VERIFIED]` → phải tách credential khỏi ConfigMap trong 2.2 `[PROPOSED]` | `[CONFIG-VERIFIED]` definitions.json:4-13; `[PROPOSED]` Secret |
| `RABBITMQ_ERLANG_COOKIE` | **Secret** `[PROPOSED]` | RabbitMQ container (nếu chạy StatefulSet/nhiều node; chưa có trong compose) | Chưa cấu hình (image tự sinh) | Thiếu trong cụm nhiều node → node không join cluster; single-node local không bắt buộc nhưng nên set Secret để reproducible | `[PROPOSED]`; **PENDING** xác minh nhu cầu single-node |

### 2.3 Biến bổ sung đề xuất cho 2.2 (chưa tồn tại trong repo)

| Biến / Secret | Loại | Dùng cho | Lý do / Tag |
|---|---|---|---|
| `TMPDIR=/tmp` | ConfigMap | Cả 6 (nếu base image/lib cần temp) | Hỗ trợ `readOnlyRootFilesystem: true` + `emptyDir /tmp`; app không ghi file `[PROPOSED]` |
| `PYTHONDONTWRITEBYTECODE=1` | ConfigMap | Cả 6 | Tránh Python ghi `__pycache__` vào rootfs read-only `[PROPOSED]`; hiện Dockerfile chưa set `[CONFIG-VERIFIED]` |
| `PYTHONPYCACHEPREFIX=/tmp/pycache` (dự phòng) | ConfigMap | Cả 6 | Chỉ dùng nếu vì lý do vận hành không tắt được bytecode; cần emptyDir `/tmp` `[PROPOSED]` |
| `POSTGRES_OWNER_PASSWORD` / `MIGRATOR_DATABASE_URL` / `PAYMENT_APP_PASSWORD` | **Secret** (file `.gitignore`, `secretGenerator`) | Bootstrap/migration Job (owner/migrator) và runtime app (`payment_app`) | Tách quyền owner/migrator vs `payment_app` (`AUD-P1-14`/F-7) `[PROPOSED]`; chưa có trong code/migration → **PENDING** thực thi ở PR 2.1.5 Pre-K8s |
| `RABBITMQ_APP_URL` / `RABBITMQ_ADMIN_*` | **Secret** | app (non-admin user) vs quản trị/definitions | Tách khỏi `guest/guest` admin; definitions.json hiện admin guest `[CONFIG-VERIFIED]`; topology không nên nằm cùng ConfigMap với mật khẩu `[PROPOSED]`; **PENDING** chốt cơ chế tạo user/apply definitions |

**Ghi chú Secret an toàn:** Các biến Secret phải được tạo bằng Kustomize `secretGenerator` từ file nguồn nằm trong vùng `.gitignore` (`.gitignore` hiện có `.env`, `secrets/`, `*.secret.yaml` `[CONFIG-VERIFIED]`), không commit giá trị thật; file mẫu chỉ dùng `[PROPOSED]`. Không dùng `guest/guest` hay `payment/payment` cho cụm ngoài local; local overlay có thể tạm dùng default nhưng phải ghi rõ local-only `[PROPOSED]`/`PENDING`.

---

## 3. Ánh xạ Release Gate `C-1`→`C-4` và Follow-up `F-1`→`F-10`

### 3.1 Bảng ánh xạ

> Cột **Chặng xử lý** dùng đúng các chặng được yêu cầu: `2.1B` / `PR 2.1.5 Pre-K8s` / `2.2` / `2.3` / `2.4` / `PR riêng`. Một số mục trải qua nhiều chặng được ghi theo thứ tự thực hiện.

| ID | Nội dung gốc (P1AR §16.3 / §16.2e) | Chặng xử lý | Cách xử lý | Bằng chứng đóng gate |
|---|---|---|---|---|
| **C-1** | Add `pip-audit` and `gitleaks` steps to `.github/workflows/ci.yml` with fail-the-job thresholds (`AUD-P4-03`) | **2.1B** | Thêm 2 step bắt buộc, pin version tool (ví dụ pip-audit 2.10.1, gitleaks 8.30.1) và cài theo cách kiểm soát; `pip-audit -r services/payment-core/requirements.txt` + manifest dev/test nếu tách; `gitleaks dir .` (gate working tree) và quyết định riêng history scan/baseline; không `continue-on-error`; không allowlist rộng; xử lý 3 finding hiện tại bằng sửa nguồn hoặc allowlist hẹp exact-fingerprint/regex đã duyệt | Workflow diff; log CI chạy xanh có cả 2 step; bằng chứng fail-job (ví dụ job/PR test cố ý hoặc log exit≠0 trước khi sửa); `[PROPOSED]` kế hoạch, evidence **PENDING** ở 2.1B |
| **C-2** | Schedule base-image refresh and widen Trivy gate to `HIGH,CRITICAL` (`AUD-P4-04`) | **PR riêng (refresh base + hardening + chốt policy unfixed) → 2.1B follow-up patch (bật gate `HIGH,CRITICAL`)** | Refresh/pin digest `python:3.12-slim` (hiện tag trôi, digest audit `sha256:5b5fe805...`), rebuild, chạy lại Trivy; xử lý 9 HIGH có fixed + quyết định policy cho 47 HIGH unfixed (mục 4); 2.1B pin Trivy install và giữ gate `CRITICAL` cho đến khi PR riêng refresh + policy được duyệt, sau đó đổi CI `--severity CRITICAL` → `HIGH,CRITICAL` (kèm `--ignore-unfixed` hoặc allowlist/VEX có thời hạn — cần duyệt; không giả vờ 47 unfixed đã hết) | Digest image mới + output Trivy xác nhận 0 fixable HIGH/CRITICAL (hoặc exception được duyệt); CI log fail khi còn HIGH fixable; diff `ci.yml`; evidence **PENDING** đến khi PR riêng/2.1B follow-up chạy |
| **C-3** | Carry 18-item residual register (§16.2b) and 10 Kubernetes follow-ups (§16.2e) into Phase 2 backlog; `AUD-P1-01` and `AUD-P1-03` release-blocking for any real-traffic exposure | **Xuyên chặng 2.1B → 2.4 + PR riêng (governance/backlog)** | Lập backlog/traceability cho 18 ID + F-1..F-10 (bảng 3.1/3.2 này là nguồn); đánh dấu `AUD-P1-01`/`AUD-P1-03` chặn real traffic; không đóng C-3 bằng tài liệu suông mà đóng từng F theo chặng; 2.2 local chỉ chạy lab/mock, không phơi public API/real PSP trước F-1/F-9 | Backlog/issue link + bảng trạng thái từng ID; review xác nhận không còn mục “forgotten”; evidence **PENDING** ở từng chặng |
| **C-4** | Re-run every BLOCKED check (§16.2c) in Phase 2 environment and append evidence to this report | **2.4 (3 scanner thay thế: 2.1B hoặc 2.4 nếu được cài; real PSP chờ F-9)** | Chạy lại: `safety`/`trufflehog`/`grype` (nếu được phép cài, hoặc ghi rõ thay thế tương đương đã chạy), k6 load, SIGTERM slow 100-row reconciler, invariant-collector scale-out ≥2, real K8s behavior; append kết quả vào báo cáo/phase evidence; real PSP chỉ chạy khi có sandbox + F-9 | Báo cáo/evidence có command + version + output + ngày chạy cho từng mục; các mục còn thiếu credential được ghi `BLOCKED/PENDING` kèm lý do, không đánh PASS suông |
| **F-1** | Authentication/authorization + principal-derived `client_id` before API reachable (`AUD-P1-01`, release-blocking real traffic) | **PR riêng — bắt buộc trước khi mở Ingress ở 2.3 hoặc bất kỳ real-traffic exposure; không chặn lab local 2.2 nếu chỉ port-forward nội bộ** | Thiết kế authn/authz, lấy `client_id` từ principal thay vì body; giữ tương thích idempotency theo principal; cập nhật API contract/tests; thêm test 401/403/tenant isolation; ghi rõ local overlay vẫn chưa an toàn để phơi public | Contract/schema request mới + test authn/authz/negative + test principal-derived `client_id`; threat model/ADR; evidence **PENDING**; Ingress 2.3 phải bị block nếu chưa xong |
| **F-2** | Refresh base image, re-run `trivy`, widen CI gate from CRITICAL to HIGH (`AUD-P4-04`) | **PR riêng (base image + policy unfixed) → 2.1B follow-up patch (CI gate `HIGH,CRITICAL`)** — đồng bộ C-2 | Như C-2: refresh/pin base digest, rebuild, rescan, quyết định policy unfixed, 2.1B pin tool và bật gate `HIGH,CRITICAL` sau khi PR riêng/policy được duyệt; ưu tiên hardening trong mục 4 | Như C-2; evidence **PENDING** |
| **F-3** | Add `pip-audit` + `gitleaks` CI steps (`AUD-P4-03`); add lockfile/hashes (`AUD-P1-25`) | **2.1B (CI steps + tách manifest dev/test) + PR 2.1.5 Pre-K8s hoặc PR riêng (lockfile/hashes + Dockerfile install từ lock)** | 2.1B: thêm scanner fail-job + xử lý allowlist hẹp; tách `requirements-dev.txt`/pin tool dev (hoặc lock gộp có marker) để audit được dev; PR lock: tạo lockfile có hash cho runtime (và dev), build Docker từ lock, CI cài từ lock, kiểm tra hash | Log CI có pip-audit/gitleaks; file lock + hash; `pip install --require-hashes`/build log reproducible; diff requirements/ci/Dockerfile; evidence **PENDING** |
| **F-4** | Readiness/liveness probes (`AUD-P1-23`), pool/prefetch capacity (`AUD-P1-16`), reconciler per-candidate shutdown (`AUD-P2-07`) | **PR 2.1.5 Pre-K8s (code) → 2.2 (manifest probes/grace) → 2.4 (verify trên K8s)** | API: giữ `/healthz` readiness (DB probe), thêm `/livez` không phụ thuộc DB hoặc dùng TCP liveness + startup probe `[PROPOSED]`; 5 tiến trình nền: thêm HTTP health/ready endpoint trên metrics server hoặc probe phù hợp, readiness phản ánh DB/MQ/consumer loop; reconciler: kiểm `stop_event` trước từng candidate (và cancel candidate hiện tại nếu an toàn), bound cycle; sizing pool/prefetch có test capacity (xử lý pool 5 < prefetch 10) | Test probe 200/503 cho từng entrypoint; test SIGTERM slow-batch reconciler PASS; test pool saturation/heartbeat latency; manifest 2.2 dùng probe đã kiểm chứng; evidence **PENDING** |
| **F-5** | Invariant-collector leader election at >1 replica (`AUD-P2-08`) | **2.3 (Observability)**; 2.2 local giữ `reconciler replicas=1` + `ENABLE_INVARIANT_COLLECTOR=true`, hoặc tách collector | Chọn một: PG advisory lock/leader election trong `metrics.py`; hoặc tách invariant collector thành Deployment singleton riêng; hoặc bỏ static flag bằng cơ chế coordination; 2.2 không scale reconciler >1 khi collector bật | Test 2 reconciler replica chỉ 1 collector chạy/query; log/metrics chứng minh; manifest 2.3 cập nhật; evidence **PENDING** |
| **F-6** | Real tracing exporter (`AUD-P1-19`), correlation persistence (`AUD-P1-20`), metrics/alert coverage (`AUD-P1-28`) | **2.3 (Observability)** | Thêm OpenTelemetry SDK/exporter + spans cho API/sweeper/worker/DLQ/reaper/reconciler; persist correlation/trace gốc trên transaction hoặc lookup outbox trước khi reaper/reconciler synthesize; bổ sung bounded-cardinality metrics (outbox age/depth, retry/DLQ, heartbeat loss, pool wait, reaper/reconciler) + PrometheusRule/alerts; 2.3 phải xử lý việc cụm hiện chưa có Prometheus CRD/operator (PENDING) | Trace ID/span khác nhau giữa các stage, parent-child đúng; test reaper/reconciler giữ correlation gốc; test metric exposition + alert rule tests; evidence **PENDING** ở 2.3 |
| **F-7** | Separate migrator/runtime DB roles (`AUD-P1-14`) + statement/idle timeouts (`AUD-P2-05`) | **PR 2.1.5 Pre-K8s (code + role bootstrap/grant) → 2.2 (Migration Job dùng owner/migrator, app dùng `payment_app`) → 2.4 (verify)** | Tạo role owner/migrator (chạy DDL `001_init.sql`) vs `payment_app` non-superuser chỉ DML/no TRUNCATE/ALTER/DDL; cung cấp secret DSN riêng; thêm cấu hình/statement_timeout + idle_in_transaction_session_timeout áp transaction-local (hoặc connection) với giá trị hợp lệ; giữ `lock_timeout`; Migration Job không dùng superuser app | SQL bootstrap/grant + test `payment_app` TRUNCATE/ALTER fail; migration chạy owner idempotent; test `pg_sleep` vượt statement timeout abort + idle tx bị terminate; manifest Job/secret tách; evidence **PENDING** |
| **F-8** | Outbox claim/lease protocol + retention (`AUD-P1-08`, `AUD-P1-24`), DLQ attempt policy (`AUD-P1-10`), `payment.events` owner (`AUD-P1-12`) | **PR riêng (thiết kế/kiến trúc, sau 2.2 local, trước production/tải thật)** | Thiết kế outbox claim/lease hoặc batch nhỏ/publish ngoài lock có idempotent claim; retention/cleanup job cho outbox published; DLQ attempt header/delivery-limit + alert; chọn consumer/owner hoặc retention policy cho `payment.events` (queue hiện không consumer/TTL) | Design/ADR + migration/topology diff + test: lock hold bounded khi broker treo, cleanup chỉ xóa published cũ, DLQ dừng sau N attempt có evidence, queue depth/retention alert; evidence **PENDING** |
| **F-9** | Provider reservation/capture/compensation design before real PSP (`AUD-P1-03`) | **PR riêng — release-blocking cho real PSP/mock production; không chặn lab local 2.2 (mock provider)** | Thiết kế reserve/capture/compensation, khóa/trừ tiền trước khi gọi provider hoặc flow tương đương đảm bảo không charge ngoài mà thiếu ledger; cập nhật state machine, provider_attempts, reconciler, tests chaos; cần PSP sandbox | Design/ADR + test reservation/capture/compensation + chaos/real sandbox evidence; review tài chính; evidence **PENDING** |
| **F-10** | Re-run every BLOCKED check in §16.2c in Phase 2 environment and append results to this report | **2.1B (3 scanner thay thế nếu được duyệt cài) + 2.4 (k6, slow-batch SIGTERM, collector scale-out, real K8s)**; real PSP chờ F-9 | Chạy đủ command + ghi version/exit/output; scanner thay thế chỉ chạy một lần để đóng vestige BLOCKED, không thêm trùng vào CI; 2.4 đo max batch time thực tế và cập nhật grace; append kết quả vào báo cáo Phase 2 | Evidence append có command/version/output/ngày; các check không thể chạy ghi `BLOCKED` + lý do (riêng real PSP chặn bởi F-9); evidence **PENDING** |

### 3.2 Đánh giá dứt khoát `AUD-P2-05`: DB timeout vs K8s grace — có vá trước 2.2 không?

| Khía cạnh | Kết luận | Bằng chứng / Tag |
|---|---|---|
| Hiện trạng | `Database.transaction()`/`connection()` chỉ set `lock_timeout` (mặc định `10s`), **không** set `statement_timeout` hay `idle_in_transaction_session_timeout`; PostgreSQL vì vậy để `0` (disabled) cho hai timeout này. `AUD-P2-05` = Medium, vẫn OPEN | `[CODE-VERIFIED]` `db.py:106-111,150-154`; `config.py:89-94`; P1AR `AUD-P2-05`: probe cho `statement_timeout=0`, `idle_in_transaction_session_timeout=0` |
| K8s `terminationGracePeriodSeconds` có thay thế được không? | **Không.** Grace chỉ quyết định thời điểm K8s gửi `SIGKILL` cho pod khi terminating. Nó không dừng một SQL statement đang chạy, không giải phóng transaction idle trong pod đang Running, không bảo vệ pool 5 connection khi 5 session bị treo/runaway; heartbeat và request vẫn bị block dù pod chưa bị terminate. `lock_timeout` chỉ bắt chờ lock, không bắt query không chờ lock | `[CODE-VERIFIED]` `db.py`/`config.py`; P1AR `AUD-P2-05`; `[PROPOSED]` suy luận vận hành |
| Có nên vá trước 2.2? | **CÓ — vá trong PR 2.1.5 Pre-K8s, trước 2.2.** Đây là gap Medium về liveness/DB resource bound đã xác nhận; mang sang K8s khi worker/api/reconciler dùng chung DB sẽ khó chẩn đoán hơn và có thể treo heartbeat/lease, làm reaper/DLQ churn. Không nên hoãn sang 2.4 hay PR riêng | `[PROPOSED]` quyết định; evidence closure **PENDING** test `pg_sleep`/idle tx như P1AR đề xuất |
| Hướng vá tối thiểu `[PROPOSED]` | Thêm 2 config (ví dụ `DB_STATEMENT_TIMEOUT_MS`, `DB_IDLE_IN_TRANSACTION_TIMEOUT_MS`) và set bằng `set_config(..., true)` transaction-local (hoặc connection-local tùy ngữ cảnh) cùng chỗ `lock_timeout`; đặt mặc định hữu hạn hợp lý và ghi rõ thời gian batch hợp lệ; kiểm tra với `pg_sleep`, transaction bỏ dở, và các batch hợp lệ (sweeper/reconciler) không bị cắt nhầm. Lưu ý: statement timeout không thay thế thiết kế bound batch (`AUD-P1-08`, `AUD-P2-07`) | `[PROPOSED]`; **PENDING** test/evidence ở PR 2.1.5 |

### 3.3 Đánh giá dứt khoát `AUD-P2-07`: Phương án A (sửa reconciler) vs Phương án B (chỉ tăng grace)

| Phương án | Mô tả | Bằng chứng max batch time? | Đánh giá dứt khoát | Tag |
|---|---|---|---|---|
| **A — Sửa code reconciler** | Truyền/kiểm `stop_event` trước **từng candidate** trong `reconcile_once`; dừng vòng lặp khi SIGTERM; tốt nhất cancel candidate hiện tại an toàn (transaction rollback) hoặc chặn trên mỗi candidate bằng timeout hợp lệ; thêm test SIGTERM giữa batch chậm 100 row và assert exit trong deadline | **Có thể kiểm chứng bằng test** (hiện test slow-batch đang BLOCKED); code hiện chỉ đảm bảo kiểm giữa cycle: comment `reconciler.py:339-340`; `reconcile_once` loop 100 candidate không check | **Chọn A.** Sửa ở PR 2.1.5 Pre-K8s; là fix gốc cho graceful shutdown và không phụ thuộc con số grace. Cần phối hợp `AUD-P2-05` để mỗi candidate/query có bound; test cụ thể để đóng gate | `[CODE-VERIFIED]` `reconciler.py:276-344`; P1AR `AUD-P2-07`; `[PROPOSED]` fix + test **PENDING** |
| **B — Chỉ tăng `terminationGracePeriodSeconds`** | Giữ nguyên code, tăng grace đủ lớn (ví dụ 45s hoặc lớn hơn) để chờ batch chạy xong | **Không có bằng chứng max batch time.** Không có measurement trong repo/audit; slow-batch SIGTERM test BLOCKED. Suy luận từ code: tối đa 100 candidate × mỗi transaction có thể chờ `lock_timeout` 10s → xấu nhất lý thuyết ~1000s; chưa kể query không bị statement timeout (`AUD-P2-05`) và provider/DB chậm. Tăng grace tùy ý cũng làm rollout/drain chậm và vẫn bị SIGKILL nếu vượt | **Không chọn B.** Không thể chứng minh một giá trị grace cố định là đủ nếu không đo và không sửa loop; 45s chỉ là safety cap. Grace không thay thế fix code | `[CODE-VERIFIED]` `reconciler.py:276-296`; `[UNVERIFIED]` max batch time; P1AR §16.2c BLOCKED |

**Kết luận chung:** Chọn **Phương án A ở PR 2.1.5 Pre-K8s**, đồng thời giữ `terminationGracePeriodSeconds: 45` `[PROPOSED]` ở 2.2 như lớp bảo vệ; đo lại batch time thực tế ở 2.4 (F-10). Không được đóng `AUD-P2-07` chỉ bằng tài liệu grace.

### 3.4 Ba scanner bị BLOCKED — đánh giá trùng lặp phủ sóng

| Scanner BLOCKED | Thay thế đã chạy | Phủ sóng trùng lặp / khác biệt | Kết luận cho Phase 2 |
|---|---|---|---|
| **`safety`** (`pip install safety && safety check -r requirements.txt`) | `pip-audit 2.10.1` (SSR §B; chạy audit trực tiếp 0 lỗ hổng trong resolved tree) | Cả hai đều quét Python dependency CVE; `safety` dùng DB/advisory khác và có thể cần account/CLI riêng; `pip-audit` đã resolve transitive từ `requirements.txt` nhưng không có lockfile (`AUD-P1-25`). Trùng mục tiêu kiểm tra dependency Python | **Không thêm safety vào CI** (tránh quét trùng/nhiễu); nếu cần đóng BLOCKED evidence, chạy một lần ở 2.4/F-10 nếu được phép cài, ghi là alternative evidence; `pip-audit` là gate chính |
| **`trufflehog`** (`trufflehog git file://$(pwd)`) | `gitleaks 8.30.1` (working tree + git history; có direct read-only run xác nhận 3 working-tree findings) | Cả hai đều dò secret trong filesystem/git history; trufflehog có thêm detector/verify secret (gọi mạng) và quét nhiều nguồn; gitleaks đủ cho secret pattern + history của repo này và đã triage không có true secret. Trùng mục tiêu secret scanning | **Không thêm trufflehog vào CI**; gitleaks là gate; chạy trufflehog một lần ở 2.4/F-10 nếu muốn đóng BLOCKED; lưu ý trufflehog verify có thể gọi mạng và báo false positive/noise |
| **`grype`** (`grype python:3.12-slim && grype payment-core:latest`) | `trivy 0.77.0` (base + final; 0 CRITICAL, 56 HIGH OS, 0 Python-package CVE) | Cả hai đều quét container OS/package vulnerability; dùng vulnerability DB khác nhau nên có thể lệch kết quả; `trivy` đã phủ cả OS lẫn Python package trong image, đồng thời là tool CI hiện tại. Trùng mục tiêu image scan | **Không thêm grype vào CI**; Trivy là gate chính; nếu cần đóng BLOCKED, chạy grype một lần ở 2.4/F-10 và đối chiếu 56 HIGH/0 app CVE; lưu ý kết quả có thể khác do DB/version |

> **Nguyên tắc:** 3 scanner BLOCKED không cần đưa song song vào CI vì trùng lớp phủ sóng; giữ `pip-audit` + `gitleaks` + `trivy` làm authoritative (C-1/C-2/F-2/F-3). Việc chạy lại 3 alternative scanner thuộc F-10/C-4 để đóng vestige BLOCKED, không phải để tạo thêm gate trùng lặp. `[CONFIG-VERIFIED]` SSR §0/§B/§C/§D; `[PROPOSED]` khuyến nghị.

### 3.5 Ghi chú gate `AUD-P1-01` / `AUD-P1-03` (C-3)

- `AUD-P1-01` (auth/tenant + principal-derived `client_id`) và `AUD-P1-03` (provider reservation/capture/compensation) là **release-blocking cho bất kỳ real-traffic/real-PSP exposure** `[CONFIG-VERIFIED]` P1AR §16.3. Lab local 2.2 với mock provider + không phơi Ingress công khai vẫn có thể triển khai để học/kiểm vận hành, nhưng 2.3 không được mở Ingress ra ngoài nếu F-1 chưa xong, và không được nối PSP thật nếu F-9 chưa xong `[PROPOSED]`.

---

## 4. Phân tích 56 `HIGH` OS-base (`C-2` / `AUD-P4-04`)

### 4.1 Base image, final image và phạm vi quét

| Hạng mục | Giá trị | Bằng chứng / Tag |
|---|---|---|
| Base image hiện tại trong `Dockerfile` | `FROM python:3.12-slim` cho **cả** stage `builder` (dòng 9) và `runtime` (dòng 16); **không pin digest** — tag trôi theo upstream | `[CONFIG-VERIFIED]` `services/payment-core/Dockerfile:9,16` |
| Digest base đã quét | `python@sha256:5b5fe805d367f8f5a359ded6ab2652b7f9a206453ee6ee789c0045ba6ec15016`; OS Debian **13.8** | `[CONFIG-VERIFIED]` SSR dòng 13; Trivy JSON base (chạy read-only, output ngoài repo) |
| Final image đã quét | `payment-core:latest`, image ID `sha256:77ba16ae040686404acb6f8712a854c7a98500d5947bc664028bf7425aee436f`; OS Debian **13.8** | `[CONFIG-VERIFIED]` SSR dòng 13/112; Trivy JSON final (output ngoài repo) |
| Tool / chế độ quét | Trivy `0.77.0`, `--skip-db-update --offline-scan --severity HIGH,CRITICAL` (base + final; output JSON ngoài repo). SSR chạy `trivy image --severity HIGH,CRITICAL` cùng kết luận | `[CONFIG-VERIFIED]` SSR §0/§D; lệnh read-only lúc audit |
| Độ mới vulnerability DB / khả năng có advisory mới sau thời điểm quét | Chưa xác minh online vì audit dùng DB offline; con số 56 phản ánh snapshot DB local lúc quét, có thể lệch khi CI dùng DB online mới hơn | `[UNVERIFIED]` — **PENDING** ở 2.1B chạy lại với DB online/version ghi rõ |
| Kết quả chung base & final | **0 CRITICAL, 56 HIGH**, toàn bộ là **Debian OS packages** (`os-pkgs`/`debian`), **0 CVE Python package** (`lang-pkgs`/`python-pkg`: 0) — base và final có tập 56 finding giống nhau; build không thêm CVE Python | `[CONFIG-VERIFIED]` SSR §D bảng dòng 115-123; Trivy JSON base/final |

**Thống kê chi tiết (base và final giống nhau):** 56 finding = 24 package Debian × 15 CVE duy nhất; tất cả `Severity=HIGH`; **9 finding có `FixedVersion`** và **47 finding chưa có `FixedVersion`** trong DB local lúc quét. `[CONFIG-VERIFIED]` Trivy JSON base/final; `[UNVERIFIED]` khả năng thay đổi khi refresh DB/online.

### 4.2 Nhóm gói: OS vs Python, fixed vs unfixed

> **Không có nhóm Python trong 56 finding:** cả 56 đều là OS package. Bảng dưới ghi đúng `InstalledVersion → FixedVersion` theo Trivy JSON; “finding” là cặp package–CVE, không phải số CVE duy nhất.

| Nhóm / package | Số package | Installed → Fixed | Số finding | CVE | Trạng thái |
|---|---:|---|---:|---|---|
| **util-linux family** (`bsdutils`, `libblkid1`, `liblastlog2-2`, `libmount1`, `libsmartcols1`, `libuuid1`, `login`, `mount`, `util-linux`) | 9 | `1:2.41.5-0+deb13u1` / `login: 1:4.16.0-2+really2.41.5-0+deb13u1` → **không có** | 36 (9×4) | `CVE-2026-76642`, `CVE-2026-78408`, `CVE-2026-78409`, `CVE-2026-78410` | **Unfixed** |
| **libsqlite3-0** | 1 | `3.46.1-7+deb13u2` → **không có** | 3 | `CVE-2026-119373`, `CVE-2026-119374`, `CVE-2026-119379` | **Unfixed** |
| **libacl1** | 1 | `2.3.2-2+b1` → **không có** | 1 | `CVE-2026-54369` | **Unfixed** |
| **ncurses family** (`libncursesw6`, `libtinfo6`, `ncurses-base`, `ncurses-bin`) | 4 | `6.5+20250216-2` → **không có** | 4 | `CVE-2025-69720` | **Unfixed** |
| **systemd libraries** (`libsystemd0`, `libudev1`) | 2 | `257.13-1~deb13u1` → **không có** | 2 | `CVE-2026-16742` | **Unfixed** |
| **perl-base** | 1 | `5.40.1-6+deb13u1` → **không có** | 1 | `CVE-2026-9538` | **Unfixed** |
| *Tổng unfixed* | *18* | | **47** | | |
| **OpenSSL family** (`libssl3t64`, `openssl`, `openssl-provider-legacy`) | 3 | `3.5.9-1~deb13u1` → `3.5.10-1~deb13u1` | 6 (3×2) | `CVE-2026-107494`, `CVE-2026-124709` | **Fixed** (có bản vá trong repo Debian) |
| **glibc** (`libc6`, `libc-bin`) | 2 | `2.41-12+deb13u5` → `2.41-12+deb13u6` | 2 | `CVE-2026-136270` | **Fixed** |
| **libzstd1** | 1 | `1.5.7+dfsg-1` → `1.5.7+dfsg-1+deb13u1` | 1 | `CVE-2026-124851` | **Fixed** |
| *Tổng fixed* | *6* | | **9** | | |
| **TỔNG** | **24** | | **56** | **15 CVE duy nhất** | **9 fixed / 47 unfixed** |

**Ghi chú đánh giá:**
- 9 finding **fixed** là phần có thể giảm bằng cách refresh base image/rebuild apt trong PR riêng; đây là mục tiêu đầu tiên (không phải sửa code app). Phải quét lại sau rebuild để xác nhận thực tế giảm được 9 hay ít hơn tùy repo snapshot/digest mới. `[PROPOSED]`/`[UNVERIFIED]` cho kết quả sau refresh.
- 47 finding **unfixed** chưa có bản vá trong DB Trivy hiện tại; không thể “fix bằng code app”. Trạng thái unfixed có thể đổi theo Debian point release/base digest mới; không được ghi “đã xử lý” nếu chưa có bằng chứng scan mới. `[CONFIG-VERIFIED]` trạng thái trong DB snapshot; `[UNVERIFIED]` tương lai.
- **Chưa có phân tích reachability/exploitability** cho 24 package OS (ví dụ nhóm util-linux/mount/login, ncurses, perl-base có thể nằm ngoài đường xử lý payment nhưng chưa được kiểm chứng trong runtime image). Không miễn trừ nhóm nào chỉ vì tên gói. `[UNVERIFIED]` — **PENDING** nếu muốn xin exception hẹp/VEX.

### 4.3 Thứ tự ưu tiên hardening cho PR riêng (`C-2` / `F-2`)

| Ưu tiên | Việc cần làm trong PR riêng | Kết quả mong đợi / Bằng chứng đóng | Tag |
|---|---|---|---|
| **1** | **Refresh + pin base image digest:** chọn digest mới cho `python:3.12-slim` (giữ Debian 13.x trừ khi có quyết định đổi distro), pin cùng digest cho cả stage `builder` và `runtime`; rebuild `payment-core`. Không dùng `:latest`/tag trôi. | Dockerfile diff có `@sha256:...`; Trivy base + final chứng minh 0 CRITICAL và xác nhận 9 HIGH fixed (openssl/glibc/zstd) đã giảm/không còn; ghi lại danh sách HIGH còn lại + digest + DB version | `[PROPOSED]`; evidence **PENDING** |
| **2** | **Quyết định policy cho 47 unfixed khi mở gate `HIGH,CRITICAL`:** ưu tiên gate `trivy image --severity HIGH,CRITICAL --ignore-unfixed --exit-code 1` để chặn mọi HIGH/CRITICAL **có bản vá** mà không tạo CI đỏ vĩnh viễn vì Debian chưa vá; song song lưu báo cáo đầy đủ (SARIF/JSON artifact) và ticket/exception có owner + ngày hết hạn cho 47 unfixed. Phương án thay thế: baseline chính xác 47 CVE/package có expiry (không dùng ignore rộng). | CI bật gate `HIGH,CRITICAL`; test fail-job với bản vá giả lập hoặc bằng chứng fail trước khi refresh; báo cáo unfixed vẫn được lưu/track; quyết định policy được duyệt rõ | `[PROPOSED]`; policy **PENDING** user duyệt |
| **3** | **Giảm attack surface runtime (đánh giá trong cùng PR hoặc PR nối tiếp):** cân nhắc runtime base tối giản (distroless/minimal hoặc bỏ package không cần), nhưng phải giữ tương thích wheel `psycopg[binary]`, OpenSSL/glibc, Python stdlib và kiểm chứng bằng full pytest + smoke + chạy thật 6 entrypoint. Riêng `postgres:16-alpine` / `rabbitmq:3.13-management-alpine` (image phụ trợ) cũng cần pin digest + quét bổ sung ở 2.2. | Không regression test; Trivy xác nhận giảm thêm nhóm HIGH (nếu có); nếu không khả thi ghi rõ lý do và quay lại policy bước 2 | `[PROPOSED]`; **PENDING** khả thi kỹ thuật |
| **4** | **Pin & kiểm soát chuỗi cung ứng công cụ scan:** thay `curl .../trivy/main/install.sh` trong `ci.yml:240` bằng version/checksum cố định (ví dụ Trivy `0.77.0` hoặc version được duyệt); pin `pip-audit`/`gitleaks`; ghi version DB/Tool vào log/artifact. | `ci.yml` không còn tải `main`; log CI có version tool; artifact JSON/SARIF lưu theo run | `[PROPOSED]`; evidence **PENDING** ở 2.1B/PR riêng |
| **5** | **Lịch refresh base định kỳ + theo dõi unfixed:** tạo quy trình/schedule (hoặc PR định kỳ) rebuild + rescan base/final; theo dõi 47 unfixed theo Debian advisory; chỉ đóng `AUD-P4-04`/C-2 khi có gate `HIGH,CRITICAL` hoạt động và policy unfixed được duyệt. | Lịch/owner rõ; lịch sử scan/digest; gate CI xanh và fail đúng khi có HIGH fixable | `[PROPOSED]`; evidence **PENDING** |

**Kết luận mở cho user duyệt tại `C-2`/F-2:** (a) digest base mới + có chấp nhận đổi runtime base tối giản không; (b) policy `--ignore-unfixed` hay baseline 47 unfixed có expiry; (c) thời điểm bật gate `HIGH,CRITICAL` (sau refresh + policy, không bật sớm khiến CI đỏ triền miên). **Không sửa 56 HIGH trong Chặng 2.1B bằng tay; 2.1B chỉ chuẩn bị CI/tool/pin và ghi nhận decision, PR riêng thực thi refresh/hardening.**

---

## 5. Đầu vào chính xác cho Chặng 2.1B (CI Security)

### 5.1 Authoritative dependency manifests (prod vs dev/test)

| Manifest / nguồn | Trạng thái hiện tại | Thành phần / pin | Được audit bởi | Tag |
|---|---|---|---|---|
| `services/payment-core/requirements.txt` | **Manifest runtime duy nhất trong repo** (8 direct dependencies, range-pinned `>=x,<y`, không hash, không lock transitive) | `fastapi>=0.115,<1`; `uvicorn>=0.30,<1`; `pydantic>=2,<3`; `pydantic-settings>=2.5,<3`; `psycopg[binary,pool]>=3.2,<4`; `aio-pika>=9.4,<10`; `prometheus-client>=0.20,<1`; `jsonschema>=4.23,<5` | `pip-audit -r services/payment-core/requirements.txt` (resolved tại thời điểm chạy; transitive audited khi resolve) | `[CONFIG-VERIFIED]` `requirements.txt:1-8`; SSR §B; `AUD-P1-25` |
| `pyproject.toml` / `setup.py` / `Pipfile` / lockfile (`requirements*.lock`, `uv.lock`, `poetry.lock`) | **Không tồn tại** trong repo | Không có nguồn dependency nào khác cho runtime | — | `[CONFIG-VERIFIED]` inventory/`find`; SSR §B dòng 74 |
| **Dev/test dependencies hiện tại** | **Không nằm trong manifest nào**; cài trực tiếp không pin trong CI và `make test` | CI Step 2 (`ci.yml:231`): `pytest pytest-asyncio httpx ruff`; `Makefile:72`: `pytest pytest-asyncio httpx`; `pytest.ini` chỉ là cấu hình pytest, không phải dependency | **Không được `pip-audit -r requirements.txt` phủ** ở hiện trạng; **PENDING** tạo manifest dev/test riêng ở 2.1B | `[CONFIG-VERIFIED]` `ci.yml:231`, `Makefile:72`, `pytest.ini`; SSR §B |
| **Đề xuất 2.1B: `services/payment-core/requirements-dev.txt`** (chưa tạo) | Tách riêng `pytest`, `pytest-asyncio`, `httpx`, `ruff` (pin exact version sau khi chốt; không ghi `-r requirements.txt` nếu audit riêng để tránh resolve lặp) | CI cài cả hai: `pip install -r requirements.txt -r requirements-dev.txt`; audit **mỗi manifest đúng một lần** | `pip-audit -r services/payment-core/requirements-dev.txt` (một lần, sau khi tạo file) | `[PROPOSED]`; version pin **PENDING** ở 2.1B |
| **Tool CI (đề xuất)** | Không trộn vào runtime manifest | Pin riêng `pip-audit==<version>` (ví dụ version đã quan sát `2.10.1`), gitleaks binary version, Trivy version; cài bằng version/checksum cố định | Không phải app dependency; pin/kiểm tra version tool riêng | `[PROPOSED]`; exact version/checksum **PENDING** |

**Quy tắc tránh quét trùng dependency:**
1. **Không thêm `safety`** (trùng mục tiêu Python dependency với `pip-audit` — §3.4).
2. **Một manifest = một lần audit:** chạy `pip-audit -r requirements.txt` và (khi có) `pip-audit -r requirements-dev.txt`; không audit lại toàn bộ environment đã cài cả hai (tránh mỗi package bị báo 2 lần), không audit cùng một manifest ở cả step riêng và step khác.
3. **Phân chia ownership với Trivy:** `pip-audit` là gate cho dependency Python khai báo trong manifest; Trivy là gate cho **OS/base image** (và có thể giữ báo cáo Python packages trong image như defense-in-depth, nhưng không tính trùng thành hai gate độc lập cho cùng advisory). Khi thêm lockfile ở PR riêng, lockfile/installed-tree phải khớp nhau giữa CI và Docker build.
4. **Không thêm `trufflehog`/`grype`** vào CI (lần lượt trùng `gitleaks`/Trivy — §3.4).

**Các nguồn KHÔNG audit được bởi cấu hình hiện tại (phải ghi rõ trong evidence 2.1B):**

| Nguồn không được audit / rủi ro | Chi tiết | Xử lý đề xuất | Tag |
|---|---|---|---|
| Dev/test tools | `pytest`, `pytest-asyncio`, `httpx`, `ruff` unpinned, không có manifest; `pip-audit -r requirements.txt` không thấy | Tạo `requirements-dev.txt` pin exact + audit một lần; ghi rõ nếu chưa làm thì đây là gap có chủ đích | `[CONFIG-VERIFIED]` hiện trạng; `[PROPOSED]` xử lý |
| Transitive dependencies & hash | Range-pinned, resolve tại thời điểm cài; CI audit và Docker build có thể resolve version khác nhau; không integrity hash (`AUD-P1-25`) | Lockfile + hash + Docker install từ lock ở PR riêng (F-3); chỉ khi đó mới tuyên bố reproducible | `[CONFIG-VERIFIED]`; SSR §B; `[PROPOSED]` |
| OS/base image packages | `python:3.12-slim` có 56 HIGH Debian; `pip-audit` không quét OS | Thuộc Trivy/C-2 (mục 4); không gộp vào pip-audit | `[CONFIG-VERIFIED]` SSR §D; `[PROPOSED]` |
| Image phụ trợ & CI services | `postgres:16-alpine` (`ci.yml:22`), `rabbitmq:3.13-management-alpine` (`ci.yml:36`) tag không digest, chưa có Trivy scan; `postgresql-client` apt (`ci.yml:70`) không pin | Pin digest/version + đưa vào scan ở PR riêng/2.2; ghi là ngoài phạm vi Trivy image hiện tại | `[CONFIG-VERIFIED]` `ci.yml`; `[PROPOSED]` |
| GitHub Actions & installer Trivy | `actions/checkout@v4`, `actions/setup-python@v5` là tag major (không SHA); runner `ubuntu-latest` trôi; Trivy tải từ `main` không version/checksum | Pin action SHA/version, pin Trivy release + checksum, ghi rõ version tool trong log | `[CONFIG-VERIFIED]` `ci.yml:18,52,55,240`; `[PROPOSED]` |
| Secret/credential trong workflow | `guest:guest`, `payment:payment` là credential localhost tạm cho service container nhưng hardcoded ở env/curl/Python/psql: `ci.yml:12-13,158,163,172,221,224,226`; không phải secret thật nhưng gitleaks fail CI nếu bật gate | Xử lý nguồn (secret/variable/credential sinh per-run) hoặc allowlist hẹp đã duyệt; xem §5.4 | `[CONFIG-VERIFIED]` `ci.yml`; `[PROPOSED]` |
| Công cụ ngoài Python (shell/psql/Makefile/chaos) | Không có dependency manifest; audit hiện tại là static review/test, không phải vulnerability scan | Ghi rõ scope hẹp của 2.1B; không tuyên bố phủ runtime ngoài Python/image | `[CONFIG-VERIFIED]` repo inventory; `[PROPOSED]` |

### 5.2 Action / version đang pin trong `.github/workflows/ci.yml`

| Thành phần | Giá trị hiện tại trong `ci.yml` | Mức pin | Ghi chú / Tag |
|---|---|---|---|
| Workflow triggers / permissions | `push`, `pull_request`, `workflow_dispatch`; `permissions: contents: read` | N/A | Dòng 3-9; `[CONFIG-VERIFIED]` |
| Runner | `ubuntu-latest` | **Không pin version** | Dòng 18; `[CONFIG-VERIFIED]` |
| Checkout action | `actions/checkout@v4` | Major tag, **không SHA** | Dòng 52; `[CONFIG-VERIFIED]` |
| Python setup action | `actions/setup-python@v5` | Major tag, **không SHA** | Dòng 55; `[CONFIG-VERIFIED]` |
| Python runtime | `python-version: "3.12"`; cache `pip` keyed `services/payment-core/requirements.txt` | Pin minor 3.12 (không patch) | Dòng 57-59; `[CONFIG-VERIFIED]` |
| Postgres service | `postgres:16-alpine` | Tag, **không digest** | Dòng 21-22; healthcheck `pg_isready` dòng 30; `[CONFIG-VERIFIED]` |
| RabbitMQ service | `rabbitmq:3.13-management-alpine` | Tag, **không digest** | Dòng 35-36; healthcheck `rabbitmq-diagnostics -q ping` dòng 44; `[CONFIG-VERIFIED]` |
| Postgres client | `sudo apt-get install -y -qq postgresql-client` | **Không pin** | Dòng 70; `[CONFIG-VERIFIED]` |
| Runtime deps | `pip install -r services/payment-core/requirements.txt` | Range-pinned trong file, không lock/hash | Dòng 231; `[CONFIG-VERIFIED]` |
| Dev/test tools | `pytest pytest-asyncio httpx ruff` (cài cùng lệnh pip) | **Không pin** | Dòng 231; `[CONFIG-VERIFIED]` |
| Trivy install | `curl -sfL https://raw.githubusercontent.com/aquasecurity/trivy/main/contrib/install.sh \| sh -s -- -b "$HOME/.local/bin"` | **Floating `main`, không version/checksum** | Dòng 240; `[CONFIG-VERIFIED]`; rủi ro supply chain |
| Trivy scan | `trivy image --exit-code 1 --severity CRITICAL payment-core:ci` | Binary version không ghi trong workflow; severity gate **chỉ CRITICAL** | Dòng 238,242; `[CONFIG-VERIFIED]`; SSR §E |
| `pip-audit` | **Không có** | — | SSR §E; `[CONFIG-VERIFIED]` |
| `gitleaks` | **Không có** | — | SSR §E; `[CONFIG-VERIFIED]` |
| `continue-on-error` | **Không có** ở bất kỳ step nào | Fail-job mặc định | SSR §E; `[CONFIG-VERIFIED]` |
| Image build | `docker build -f services/payment-core/Dockerfile -t payment-core:ci .` | Tag local, không push | Dòng 238; `[CONFIG-VERIFIED]` |

### 5.3 Gitleaks — 3 finding working tree và đối chiếu lịch sử

**Lệnh read-only đã chạy lúc audit:** `gitleaks 8.30.1` với `gitleaks dir . --report-format json` (working tree) và `gitleaks git . --report-format json` (lịch sử); output ghi ngoài repo. SSR §C là nguồn phân loại ban đầu; dữ liệu dưới đây bổ sung trực tiếp từ JSON read-only. `[CONFIG-VERIFIED]`

#### 5.3.1 Ba finding working tree (chính xác từng trường)

| # | RuleID | File : Line (cols) | Fingerprint (`dir` scan) | Commit (`dir` scan) | Match / Secret | Entropy | Tag |
|---|---|---|---|---|---|---|---:|
| 1 | `curl-auth-user` | `.github/workflows/ci.yml:158` (StartColumn 17 → EndColumn 40, StartLine=EndLine=158) | `.github/workflows/ci.yml:curl-auth-user:158` | `""` (rỗng — working-tree scan không có commit) | Match `curl -sf -u guest:guest `; Secret `guest:guest` | 2.5503407 | `[CONFIG-VERIFIED]` |
| 2 | `curl-auth-user` | `.github/workflows/ci.yml:163` (StartColumn 12 → EndColumn 35, StartLine=EndLine=163) | `.github/workflows/ci.yml:curl-auth-user:163` | `""` (rỗng) | Match `curl -sf -u guest:guest `; Secret `guest:guest` | 2.5503407 | `[CONFIG-VERIFIED]` |
| 3 | `generic-api-key` | `services/payment-core/tests/test_reaper.py:124` (StartColumn 10 → EndColumn 37, StartLine=EndLine=124) | `services/payment-core/tests/test_reaper.py:generic-api-key:124` | `""` (rỗng) | Match `key="test-reaper-pending-01"`; Secret `test-reaper-pending-01` | 3.5160277 | `[CONFIG-VERIFIED]` |

**Phân loại và đủ/thiếu định danh hẹp cho allowlist:**

| # | Phân loại SSR §C | Đủ dữ liệu định danh hẹp? | Kết luận cho 2.1B |
|---|---|---|---|
| 1, 2 | RabbitMQ default credential `guest:guest` dùng với service container ephemeral trên `localhost`; **không phải secret thật**, Low; optional hardening sinh credential per-run hoặc dùng GitHub secret/variable | **Có** với dữ liệu direct scan (Rule + path + line/cols + fingerprint); **Không đủ** nếu chỉ dựa vào SSR gốc (SSR không có fingerprint/columns). `Commit=""` là đặc trưng `dir` scan, không phải thiếu file/line | Ưu tiên **sửa nguồn**: đưa credential CI localhost ra biến/secret, bỏ literal `guest:guest` (chú ý thêm `ci.yml:172` base64 `guest:guest` trong Python; hardening nên xử lý đồng bộ). Nếu user duyệt miễn trừ: chỉ allowlist **đúng fingerprint/rule/path/line đã duyệt** cho working-tree mode; **không** allowlist cả rule `curl-auth-user` hoặc path rộng |
| 3 | False positive — chuỗi fixture idempotency-key xác định trong test `test_reaper.py:124`; không phải credential | **Có** với dữ liệu direct scan; **Không đủ** nếu chỉ dựa vào SSR gốc (SSR chỉ ghi rule + location) | Ưu tiên sửa nguồn (đổi fixture/không dùng từ khóa trigger rule) hoặc allowlist **đúng fingerprint/rule/path/line** kèm lý do false-positive; không allowlist cả rule `generic-api-key` |

> **Kết luận quan trọng:** SSR gốc chỉ có Rule + Location, **không có fingerprint/commit** cho cả 3 finding; vì vậy không được tự viết allowlist từ SSR. Sau khi chạy read-only, **3 finding working-tree đã đủ định danh hẹp** để xử lý/allowlist chính xác nếu được duyệt. Tuy nhiên **các hit lịch sử (`gitleaks git`) chưa đủ định danh hẹp từ báo cáo gốc** để tạo baseline lịch sử (xem 5.3.2) — không viết allowlist rộng theo rule/path/glob.

#### 5.3.2 Đối chiếu lịch sử — ghi nhận khác biệt SSR, không tự tạo history allowlist

| Nguồn | Kết quả | Dữ liệu định danh | Đánh giá |
|---|---|---|---|
| SSR §C (baseline `b39fbd4`, 6 commit `master`) | **3 working-tree**, **5 history hits** (cùng 2 rule class lặp qua nhiều commit) | Chỉ nêu rule/path/line; **không có commit/fingerprint từng hit** | **Chưa đủ định danh hẹp cho history**; không dùng con số 5 để viết baseline |
| Read-only `gitleaks git .` hiện tại trên repo | **15 hits** trên **8 commit khác nhau** | Fingerprint lịch sử có dạng `<commit>:<file>:<rule>:<line>`; đầy đủ trong JSON ngoài repo | Khác số hit báo cáo gốc (5 → 15); không che khác biệt; cần 2.1B chạy lại và chốt scope |

Chi tiết 15 hit hiện tại (từ JSON read-only):
- `.github/workflows/ci.yml:158` (`curl-auth-user`): 1 hit ở **mỗi** commit trong 7 commit: `11182a825c4553650aef40bce27b2acfdd584a94`, `1b1b52a86291229e540acc13dabb272c47a80c92`, `1f772eb9558074817bdaf7821e2ff4bc60dd4660`, `2459b69468bdaed1bdac596e404613dbaf438392`, `5f326ea5571685cc9461a2d4201959f724ffe8a1`, `947ab738b1ead6ba91670a667078523afb5101de`, `fbbf77bd9a7c88e0002cc06769be7784cff93123`.
- `.github/workflows/ci.yml:163` (`curl-auth-user`): 1 hit ở **mỗi** commit trong cùng 7 commit trên.
- `services/payment-core/tests/test_reaper.py:124` (`generic-api-key`): 1 hit ở commit `b39fbd4a81b40872f2ce40839f1e3ed3699881fc`.
- Tổng: `7 + 7 + 1 = 15`; fingerprint từng hit dạng `<commit>:.github/workflows/ci.yml:curl-auth-user:158`, `<commit>:.github/workflows/ci.yml:curl-auth-user:163`, `b39fbd4a81b40872f2ce40839f1e3ed3699881fc:services/payment-core/tests/test_reaper.py:generic-api-key:124`.

**Quyết định cần duyệt ở 2.1B:** (a) gate CI chạy `gitleaks dir .` (working tree) hay thêm `gitleaks git .` (history); nếu chạy history, cần quyết định xử lý lịch sử (không rewrite lịch sử trong 2.1B nếu chưa được duyệt) và baseline theo đúng fingerprint lịch sử + expiry; (b) 3 finding working-tree xử lý bằng sửa nguồn hay allowlist hẹp đã duyệt; (c) có chấp nhận hardening `ci.yml` để sinh credential per-run/secret thay `guest:guest` (bao gồm `ci.yml:172`) hay giữ tạm cho CI localhost. **Không tạo `.gitleaks.toml` trong Chặng 2.1A.**

### 5.4 Checklist đầu vào bắt buộc cho Chặng 2.1B

| Hạng mục | Nội dung chính xác cần thực hiện/ghi evidence | Tag / Trạng thái |
|---|---|---|
| **C-1a — `pip-audit`** | Cài/pin `pip-audit` (version đã quan sát `2.10.1` — chốt version trong workflow/requirements-ci); chạy trên `services/payment-core/requirements.txt`; thêm `requirements-dev.txt` pin exact cho `pytest pytest-asyncio httpx ruff` và audit riêng nếu được duyệt; fail job khi có vuln, không `continue-on-error`; lưu output/version; test fail-job bằng fixture/evidence trước khi xanh | `[PROPOSED]`; evidence **PENDING** |
| **C-1b — `gitleaks`** | Pin `gitleaks` (version đã quan sát `8.30.1` — dùng release + checksum/verify thay cài trôi nổi); chạy `gitleaks dir .` với report JSON (và chốt có chạy `git` hay không); xử lý 3 finding theo §5.3 (ưu tiên sửa nguồn hoặc allowlist hẹp được duyệt); fail job khi leak; không log raw secret; test fail-job | `[PROPOSED]`; evidence **PENDING** |
| **C-2 / F-2 — Trivy** | Pin Trivy release/checksum thay `ci.yml:240` (`main`); ghi version DB/tool; **không tự đổi gate sang `HIGH,CRITICAL`** khi PR riêng refresh base + policy unfixed chưa xong (nếu chưa xong, giữ gate `CRITICAL` và ghi `PENDING` cho C-2); sau khi refresh, bật `HIGH,CRITICAL` theo policy đã duyệt; lưu artifact SARIF/JSON | `[PROPOSED]`; decision **PENDING** user duyệt |
| **Pin supply chain khác** | Pin action SHA/version (`actions/checkout@v4`, `actions/setup-python@v5`), cân nhắc pin digest `postgres:16-alpine`, `rabbitmq:3.13-management-alpine`; `ubuntu-latest`/`postgresql-client` ghi rõ là floating; có thể làm trong 2.1B hoặc PR riêng | `[PROPOSED]`; evidence **PENDING** |
| **Manifest/lock** | Không trộn lockfile vào 2.1B nếu chưa duyệt; lockfile/hash (`AUD-P1-25`) thuộc F-3/PR riêng, nhưng 2.1B phải ghi rõ gap range-pinned/transitive drift | `[CONFIG-VERIFIED]` gap; `[PROPOSED]` xử lý sau |
| **Bằng chứng đóng C-1/C-2** | Diff `ci.yml` + log CI xanh cho `pip-audit`/`gitleaks` + bằng chứng fail khi vi phạm + version tools + trạng thái C-2 (base digest/policy/gate). Chưa đủ bằng chứng thì C-1/C-2 vẫn `OPEN/PENDING` trong Phase 2 | `[PROPOSED]`; evidence **PENDING** |

---

## 6. Cây thư mục đề xuất & Traceability Matrix cho `deploy/k8s/`

> **Trạng thái:** Toàn bộ mục 6 là **`[PROPOSED]`** cho Chặng 2.2 (và hook 2.3); **chưa có file nào trong `deploy/k8s/` được tạo trong Chặng 2.1A**. Cluster đích quan sát read-only: context `orbstack`, node `v1.36.5+orb1`, storageClass mặc định `local-path` (`rancher.io/local-path`), có CoreDNS; **chưa thấy** Ingress controller, Prometheus operator/CRD, hay bằng chứng CNI enforce NetworkPolicy (`[UNVERIFIED]`/`PENDING`). Không sửa/không tạo manifest ở bước này.

### 6.1 Cây thư mục đề xuất (`base/` + `overlays/local/`)

```text
deploy/k8s/
├── base/
│   ├── kustomization.yaml                    # namespace, commonLabels, resources base
│   ├── namespace.yaml                        # Namespace payment-platform + labels [PROPOSED]
│   ├── configmaps/
│   │   ├── app-config.yaml                   # env không nhạy cảm (mục 2.1/2.3)
│   │   ├── rabbitmq-config.yaml              # rabbitmq.conf (definitions path)
│   │   └── db-migrations.yaml                # 001_init.sql (configMapGenerator/from-file) [PENDING cơ chế path]
│   ├── postgres/
│   │   ├── statefulset.yaml                  # postgres:16-alpine, 1 replica, PVC, env secret bootstrap
│   │   ├── service.yaml                      # ClusterIP postgres:5432
│   │   └── service-headless.yaml             # headless cho StatefulSet
│   ├── rabbitmq/
│   │   ├── statefulset.yaml                  # rabbitmq:3.13-management-alpine, 1 replica, PVC
│   │   ├── service.yaml                      # ClusterIP rabbitmq:5672, 15672
│   │   └── service-headless.yaml             # headless cho StatefulSet
│   ├── jobs/
│   │   ├── role-bootstrap-job.yaml           # admin tạo owner/migrator + payment_app + grants [PENDING SQL 2.1.5]
│   │   └── migration-job.yaml                # chạy 001_init.sql bằng owner/migrator (không dùng payment_app)
│   ├── workloads/
│   │   ├── api-deployment.yaml
│   │   ├── sweeper-deployment.yaml
│   │   ├── worker-deployment.yaml
│   │   ├── dlq-handler-deployment.yaml
│   │   ├── reaper-deployment.yaml
│   │   └── reconciler-deployment.yaml
│   ├── services/
│   │   ├── api-service.yaml                  # 8000 http + 9090 metrics
│   │   ├── sweeper-service.yaml              # 9090 metrics
│   │   ├── worker-service.yaml               # 9090 metrics
│   │   ├── dlq-handler-service.yaml          # 9090 metrics
│   │   ├── reaper-service.yaml               # 9090 metrics
│   │   └── reconciler-service.yaml           # 9090 metrics
│   ├── pdb/
│   │   ├── api-pdb.yaml                      # base minAvailable:1 (giả định replicas>=2)
│   │   └── worker-pdb.yaml                   # minAvailable:1 cho worker local replicas=2
│   └── networkpolicies/
│       ├── default-deny.yaml                 # deny ingress+egress toàn namespace
│       ├── allow-dns.yaml                    # egress DNS 53 UDP/TCP tới kube-system
│       ├── postgres-netpol.yaml
│       ├── rabbitmq-netpol.yaml
│       ├── migration-netpol.yaml
│       ├── api-netpol.yaml
│       ├── sweeper-netpol.yaml
│       ├── worker-netpol.yaml
│       ├── dlq-handler-netpol.yaml
│       ├── reaper-netpol.yaml
│       └── reconciler-netpol.yaml
└── overlays/
    └── local/
        ├── kustomization.yaml                # gọi ../../base; images: payment-core:local; secretGenerator
        ├── configmaps/
        │   └── seed-local-config.yaml        # 002_seed_local.sql (chỉ local)
        ├── jobs/
        │   └── seed-local-job.yaml           # local-only seed sau migration, không đưa base/prod
        ├── patches/
        │   ├── replicas-local.yaml           # api 1, worker 2, sweeper/dlq/reaper/reconciler 1
        │   ├── pdb-local.yaml                # API replicas=1 -> maxUnavailable:1 (local không HA)
        │   └── image-local.yaml              # image payment-core:local, policy [PENDING load vào OrbStack]
        ├── secrets/                          # BỊ .gitignore (`secrets/`, `*.secret.yaml`) — KHÔNG commit
        │   ├── postgres-bootstrap.env        # POSTGRES_USER/PASSWORD/DB (admin local)
        │   ├── migration-db.env              # MIGRATOR_DATABASE_URL (owner/migrator)
        │   ├── payment-app.env               # DATABASE_URL (payment_app)
        │   ├── rabbitmq.env                  # RABBITMQ_DEFAULT_USER/PASS, RABBITMQ_ERLANG_COOKIE, RABBITMQ_URL
        │   └── definitions.json              # topology + users (copy/sinh từ infra/local/rabbitmq/definitions.json, local-only)
        ├── observability/                    # HOOK 2.3 — chưa tạo/enable ở 2.2
        │   └── (2.3: scrape config/ServiceMonitor/PrometheusRule/alerts; phụ thuộc Prometheus stack)
        └── ingress/                          # HOOK 2.3 — chưa tạo/enable ở 2.2; BLOCKED bởi F-1
            └── (2.3: Ingress + TLS + ingress controller; không mở public trước auth)
```

**Ghi chú cấu trúc/triển khai:**
- **Secret:** local overlay dùng `secretGenerator` trỏ tới các file trong `overlays/local/secrets/` (đã được `.gitignore` ignore bởi mẫu `secrets/` và `*.secret.yaml` `[CONFIG-VERIFIED]`); không có giá trị thật trong git. Base Deployment tham chiếu tên Secret logic (`payment-app-secret`, `rabbitmq-secret`, `migration-db-secret`, `postgres-bootstrap-secret`); overlay/environment phải cung cấp chúng. Kustomize hash suffix (mặc định) được phép; nếu dùng `disableNameSuffixHash` phải xác nhận refs. `[PROPOSED]`
- **RabbitMQ + `definitions.json`:** `rabbitmq-config` ConfigMap mount `rabbitmq.conf` (`definitions.import_backend=local_filesystem`, `definitions.local.path=/etc/rabbitmq/definitions.json` `[CONFIG-VERIFIED]` từ `infra/local/rabbitmq/rabbitmq.conf`) vào `/etc/rabbitmq/rabbitmq.conf`; `definitions.json` chứa user/password nên đặt trong **Secret** `rabbitmq-secret` (từ file ignored) mount đọc-only tại `/etc/rabbitmq/definitions.json`, giữ nguyên topology queues/exchanges/bindings/arguments của repo `[CONFIG-VERIFIED]` (xem §6.2.3). Không đưa `definitions.json` có credential vào ConfigMap. `[PROPOSED]`
- **Migrations Job:** image `payment-core` hiện **không có `psql`** (base `python:3.12-slim`, `Dockerfile` không cài postgres client) và repo không có Python migration runner; vì vậy Job đề xuất dùng image `postgres:16-alpine` (psql có sẵn, khớp compose/CI) mount ConfigMap SQL, hoặc image migration riêng nếu 2.1.5 quyết định khác — **PENDING** chốt và pin digest/scan image này. `[CONFIG-VERIFIED]` `Dockerfile`; `[PROPOSED]`/`PENDING`
- **Thứ tự áp dụng local (dự kiến, chưa viết script ở 2.1A):** build image local → apply namespace/config/secrets/Postgres+RabbitMQ → wait Ready → apply role-bootstrap Job → apply migration Job (rồi seed-local Job nếu muốn) → wait Complete → apply 6 app Deployments/Services/PDB/NetworkPolicies. K8s không tự đảm bảo Job xong trước Deployment; app fail-fast DB sẽ CrashLoop/restart đến khi schema sẵn nếu apply đồng loạt. DESIGN.md nêu Argo `PreSync` hook nhưng cluster OrbStack hiện không có Argo/controller tương ứng → không dựa vào hook này ở 2.2; **PENDING** cơ chế sequencing/README local. `[CONFIG-VERIFIED]` `docs/DESIGN.md:14`; `[PROPOSED]`/`[UNVERIFIED]`
- **Hooks 2.3:** thư mục `observability/` và `ingress/` là chỗ gắn sau; không thêm vào `kustomization.yaml` của 2.2. `Ingress` bị chặn bởi F-1/F-6 cho đến khi auth/observability sẵn sàng; Prometheus stack/Ingress controller chưa có trong cluster quan sát → **PENDING**. `[PROPOSED]`

### 6.2 Thiết kế workload, service, PDB, NetworkPolicy và hooks

#### 6.2.1 Quyết định chung cho 6 app Deployments

| Hạng mục | Thiết kế 2.2 đề xuất | Căn cứ / Tag |
|---|---|---|
| Image / command | Một image `payment-core:local` (build từ repo Dockerfile, context repo root); mỗi Deployment override `command: ["python","-m","app.<entrypoint>"]` cho đúng 6 tiến trình — **không** dùng CMD uvicorn hardcode cho tiến trình khác | `[CONFIG-VERIFIED]` compose command cho 6 services; `[PROPOSED]` Deployment |
| Replicas local | `api: 1`, `sweeper: 1`, `worker: 2`, `dlq_handler: 1`, `reaper: 1`, `reconciler: 1`; reconciler giữ 1 khi `ENABLE_INVARIANT_COLLECTOR=true` | `[PROPOSED]`; ràng buộc từ §1.2/AUD-P2-08 |
| Common config | `envFrom` từ ConfigMap `payment-app-config`; `INSTANCE_ID` = Downward API `metadata.name` (duy nhất mỗi pod); `ENABLE_INVARIANT_COLLECTOR=false` mặc định; riêng reconciler env override `"true"` | `[CODE-VERIFIED]` `config.py`; `[PROPOSED]` K8s |
| Secrets | Tất cả app: `DATABASE_URL` (role `payment_app`) từ Secret `payment-app-secret`; chỉ sweeper/worker/dlq thêm `RABBITMQ_URL` từ Secret `rabbitmq-secret`; API/reaper/reconciler **không** nhận `RABBITMQ_URL` | `[CODE-VERIFIED]` phụ thuộc khởi động mục 1; `[PROPOSED]` least privilege |
| Security context | `runAsNonRoot: true`, `runAsUser: 10001`, `runAsGroup: 10001`, `fsGroup: 10001`, `allowPrivilegeEscalation: false`, `readOnlyRootFilesystem: true`, `capabilities.drop: ["ALL"]`, `seccompProfile.type: RuntimeDefault`; mount `emptyDir` (`medium: Memory` tùy chọn) tại `/tmp`; env `PYTHONDONTWRITEBYTECODE=1`, `TMPDIR=/tmp` (dự phòng `PYTHONPYCACHEPREFIX=/tmp/pycache`) | `[CONFIG-VERIFIED]` Dockerfile USER 10001, không ghi file app; `[PROPOSED]`; **PENDING** test rootfs read-only thật trên OrbStack |
| Probes — API | `readinessProbe httpGet /healthz:8000` (thực tế kiểm DB `SELECT 1`); `livenessProbe` tạm `tcpSocket:8000` cho 2.2 (không có `/livez`); sau F-4 thay bằng `/livez`/`/readyz` theo code mới. `startupProbe` có thể dùng `httpGet /healthz` để tránh restart khi DB chậm (budget `Database.connect()` mặc định ~7s) `[PROPOSED]` | `[CODE-VERIFIED]` `api.py:290-301`, `db.py`; `[PROPOSED]` |
| Probes — 5 tiến trình nền | **Không có HTTP health/readiness thực tế** (chỉ `/metrics:9090`). 2.2 có thể dùng tạm `tcpSocket:9090` liveness/readiness để phát hiện process chết, **ghi rõ không phải business readiness** (metrics thread không chứng minh DB/MQ/loop khỏe); F-4 phải thêm endpoint/health thật trước production. Nếu không muốn tạo cảm giác ready giả, để trống probe và ghi `PENDING F-4`; đề xuất chọn **tạm `tcpSocket:9090` + annotation/doc cảnh báo** | `[CODE-VERIFIED]` §1.1; `[PROPOSED]`; **PENDING F-4** |
| Graceful termination | `terminationGracePeriodSeconds: 30` cho API; `45` cho sweeper/worker/dlq_handler/reaper/reconciler. Không có `preStop` bắt buộc; app tự bắt SIGTERM. Lưu ý 45s **không sửa** `AUD-P2-07` reconciler; fix code ở 2.1.5 | `[PROPOSED]`; `[CODE-VERIFIED]` hành vi §1 |
| Resources | Chưa có số liệu CPU/RAM thực tế; đặt request/limit ban đầu chỉ khi đo ở 2.4/k6, hiện ghi **PENDING** (không bịa số) | `[UNVERIFIED]`/`PENDING` |
| Pod security / labels | Labels chung `app.kubernetes.io/name: payment-core`, `app.kubernetes.io/part-of: payment-platform`, `app.kubernetes.io/component: <api / sweeper / worker / dlq-handler / reaper / reconciler>`; dùng selector Service/NetworkPolicy/PDB. Namespace labels Pod Security `restricted` đề xuất nhưng phải kiểm chứng với image Postgres/RabbitMQ và OrbStack trước khi `enforce` (`[UNVERIFIED]`) | `[PROPOSED]` |
| Metrics label/port | Container port name `metrics` = 9090 cho mọi tiến trình; API thêm `http` = 8000; Service tương ứng expose port named `metrics` để 2.3 scrape bằng ServiceMonitor/Prometheus config | `[CODE-VERIFIED]` `metrics.py` port 9090; `[PROPOSED]` |

#### 6.2.2 Sáu Deployment local — ma trận ngắn

| Deployment | Replicas `[PROPOSED]` | Command | App port / metrics | Probe 2.2 đề xuất | Secret cần | Grace (s) | PDB local | NetPol ingress/egress chính | Tag nguồn |
|---|---|---:|---|---|---|---:|---|---|---|
| `api` | 1 | `python -m app.api` | `8000` / `9090` | readi `/healthz:8000`; live TCP 8000 | `DATABASE_URL` (payment_app) | 30 | `maxUnavailable:1` (local 1 pod, không HA); base `minAvailable:1` cho >=2 | Ingress 8000 chỉ từ Ingress 2.3 (local: none/documented); egress Postgres 5432 + DNS | `[CODE-VERIFIED]` |
| `sweeper` | 1 | `python -m app.sweeper` | — / `9090` | tạm TCP 9090 (không business readiness) | `DATABASE_URL`, `RABBITMQ_URL` | 45 | Không (singleton local; chưa chứng minh multi) | Ingress metrics 9090 từ monitoring 2.3; egress Postgres 5432 + RabbitMQ 5672 + DNS | `[CODE-VERIFIED]`; multi **PENDING** |
| `worker` | 2 | `python -m app.worker` | — / `9090` | tạm TCP 9090 | `DATABASE_URL`, `RABBITMQ_URL` | 45 | `minAvailable:1` (2 pod) | Ingress metrics 9090 từ monitoring 2.3; egress Postgres 5432 + RabbitMQ 5672 + DNS | `[CODE-VERIFIED]`; fencing 1 phần, tải pod **PENDING** |
| `dlq-handler` | 1 | `python -m app.dlq_handler` | — / `9090` | tạm TCP 9090 | `DATABASE_URL`, `RABBITMQ_URL` | 45 | Không | Ingress metrics 9090 từ monitoring 2.3; egress Postgres 5432 + RabbitMQ 5672 + DNS | `[CODE-VERIFIED]`; multi broker **PENDING** |
| `reaper` | 1 | `python -m app.reaper` | — / `9090` | tạm TCP 9090 | `DATABASE_URL` | 45 | Không | Ingress metrics 9090 từ monitoring 2.3; egress Postgres 5432 + DNS | `[CODE-VERIFIED]`; concurrent **PENDING** |
| `reconciler` | 1 | `python -m app.reconciler` | — / `9090` | tạm TCP 9090 | `DATABASE_URL` | 45 | Không | Ingress metrics 9090 từ monitoring 2.3; egress Postgres 5432 + DNS | `[CODE-VERIFIED]`; `ENABLE_INVARIANT_COLLECTOR=true`, **không scale >1 trước F-5** |

#### 6.2.3 Postgres, RabbitMQ, Migration Job và phân tách quyền DB

| Đối tượng (file đề xuất) | Thiết kế 2.2 `[PROPOSED]` | Nguồn / ràng buộc `[CONFIG-VERIFIED]`/`[CODE-VERIFIED]` | PENDING / Tag |
|---|---|---|---|
| `postgres/statefulset.yaml` + services + PVC | `StatefulSet` 1 replica; image `postgres:16-alpine` (tag khớp compose; **pin digest + scan bổ sung PENDING**); PVC mount `/var/lib/postgresql/data`, `storageClassName: local-path` (quan sát mặc định trên OrbStack), dung lượng **PENDING**; Service `postgres` ClusterIP 5432 + headless `postgres-headless`; env `POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_DB` từ Secret `postgres-bootstrap-secret`; probes `exec pg_isready -U $POSTGRES_USER -d $POSTGRES_DB`; readOnlyRootFS cho Postgres chưa kiểm chứng → **PENDING** (chỉ áp dụng khi test pass) | Compose: image `postgres:16-alpine`, env mặc định `payment`, healthcheck `pg_isready`; `db/migrations/001_init.sql` idempotent nhưng không tạo role; Postgres **không** mount `/docker-entrypoint-initdb.d` trong K8s để migration chỉ chạy qua Job | Storage size, resource, rootfs, digest image **PENDING**; `[PROPOSED]` |
| `rabbitmq/statefulset.yaml` + services + PVC | `StatefulSet` 1 replica; image `rabbitmq:3.13-management-alpine` (pin digest + scan **PENDING**); PVC `/var/lib/rabbitmq`, `storageClassName: local-path`, size **PENDING**; Service `rabbitmq` ClusterIP 5672/15672 + headless `rabbitmq-headless`; env `RABBITMQ_DEFAULT_USER/PASS` + `RABBITMQ_ERLANG_COOKIE` từ Secret `rabbitmq-secret`; mount ConfigMap `rabbitmq-config` → `/etc/rabbitmq/rabbitmq.conf`; mount Secret `rabbitmq-secret` key `definitions.json` → `/etc/rabbitmq/definitions.json`; probes `exec rabbitmq-diagnostics -q ping` (interval 5s/timeout 5s/retries 20/startup 15-20s theo compose) | `infra/local/rabbitmq/rabbitmq.conf` (`definitions.import_backend=local_filesystem`, path `/etc/rabbitmq/definitions.json`); `definitions.json`: user `guest` admin (local), vhost `/`, 4 queues, 2 direct durable exchanges, 3 bindings. Queue chi tiết: `payment.process` quorum `x-delivery-limit=3` DLX `payment.dlx` key `dead`; `payment.retry` TTL 10000 DLX `payment.exchange` key `payment.process`; `payment.dlq` quorum; `payment.events` quorum (chưa có consumer/retention — `AUD-P1-12`) | Credential non-admin cho app/definitions production, digest image, rootfs/RabbitMQ HA cluster (chỉ 1 node local), retention `payment.events` **PENDING** |
| `jobs/role-bootstrap-job.yaml` | Job dùng image `postgres:16-alpine` + `psql`, kết nối bằng credential admin local (`postgres-bootstrap-secret`); tạo/chỉnh role owner/migrator (`payment_owner` đề xuất) và role runtime `payment_app` (LOGIN, **non-superuser**); grant quyền DDL/owner cho migrator, grant DML/usage cho `payment_app` (không `TRUNCATE`/`ALTER`/`CREATE` ngoài phạm vi); idempotent. **Chưa có SQL role/grants trong repo** → bổ sung ở PR 2.1.5 Pre-K8s (`AUD-P1-14`/F-7) | `db/migrations/001_init.sql` không có `CREATE ROLE`/`GRANT`; compose và CI dùng superuser `payment`; P1AR `AUD-P1-14`: app role hiện là superuser/owns guards | Exact SQL/role names/grants, image digest, job ordering/idempotency **PENDING**; `[CODE-VERIFIED]` gap |
| `jobs/migration-job.yaml` | Job dùng image `postgres:16-alpine`, env `MIGRATOR_DATABASE_URL` từ `migration-db-secret` (role owner/migrator, **không** phải `payment_app`, không phải superuser bootstrap nếu role bootstrap đã tạo); chạy `psql -X -v ON_ERROR_STOP=1 -f /migrations/001_init.sql`; mount ConfigMap `db-migrations` (từ `db/migrations/001_init.sql`) tại `/migrations`; `001_init.sql` idempotent nên retry an toàn; không chạy seed trong base | `001_init.sql` header xác nhận idempotent; compose/CI chạy file này; DESIGN.md nói Migration qua K8s Job (`PreSync`) nhưng chưa có Argo controller trong cluster orbstack → local apply tuần tự/wait Job | Cơ chế đóng gói SQL vào ConfigMap (`configMapGenerator` ngoài root/load-restrictor) + thứ tự Job → Deployment + digest image + SQL grants **PENDING**; `[PROPOSED]` |
| `overlays/local/jobs/seed-local-job.yaml` | Chỉ local overlay: Job/step chạy `002_seed_local.sql` (mount `seed-local-config`) sau migration Job, dùng owner/migrator hoặc role có quyền DML; idempotent; không đưa vào base/production | `db/migrations/002_seed_local.sql` seed 4 tài khoản + transaction funding, idempotent; comment compose nói `001` rồi `002` chạy khi fresh volume | Không commit production seed; sequencing local **PENDING**; `[PROPOSED]` |
| Quyền DB mong đợi | `payment`/admin bootstrap: chỉ init cluster + role bootstrap; `payment_owner`/migrator: chạy DDL `001_init`, sở hữu bảng/view/trigger/function; `payment_app`: chỉ DML cần thiết (SELECT/INSERT/UPDATE/DELETE trên bảng, SELECT/USAGE sequence), không SUPERUSER/CREATEDB/CREATEROLE, không TRUNCATE/ALTER/DROP; migration Job dùng `MIGRATOR_DATABASE_URL`, app dùng `DATABASE_URL` (`payment_app`) | P1AR `AUD-P1-14` (release follow-up F-7); code dùng `SET LOCAL app.actor` và triggers; chưa có test negative `payment_app` bị từ chối DDL/TRUNCATE | Bộ grant chính xác + test `payment_app` bị từ chối DDL/TRUNCATE + bootstrap idempotent **PENDING** ở 2.1.5/2.2 |

#### 6.2.4 ConfigMap & Secret mapping cho 2.2

| Tên manifest (đề xuất) | Loại | Nguồn / key chính | Workload dùng | Tag / Lưu ý |
|---|---|---|---|---|
| `payment-app-config` | ConfigMap | Từ `Settings` (mục 2.1) các giá trị không nhạy cảm: `ENVIRONMENT`, `LOG_FORMAT`, `LEASE_SECONDS`, `HEARTBEAT_SECONDS`, `OUTBOX_POLL_INTERVAL_MS`, `RABBITMQ_PUBLISH_TIMEOUT_SECONDS`, `REAPER_INTERVAL_SECONDS`, `RECONCILER_INTERVAL_SECONDS`, `METRICS_PORT=9090`, `ENABLE_INVARIANT_COLLECTOR=false` (reconciler override `true`), `API_PORT=8000`, `DB_POOL_MIN_SIZE=1`, `DB_POOL_MAX_SIZE=5`, `DB_CONNECT_TIMEOUT=5`, `DB_LOCK_TIMEOUT_MS=10000`, `CHAOS_*` mặc định tắt; bổ sung `PYTHONDONTWRITEBYTECODE=1`, `TMPDIR=/tmp`, `PAYMENT_EVENT_SCHEMA_PATH=/app/contracts/payment-event.schema.json` (đề xuất) | 6 Deployments (`envFrom`), reconciler override collector | `[CONFIG-VERIFIED]` defaults `config.py`; `[PROPOSED]` K8s/rootfs |
| `postgres-bootstrap-secret` | Secret (`secretGenerator` từ `secrets/postgres-bootstrap.env` ignored) | `POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_DB` (local default `payment/payment/payment`, chỉ lab; không dùng cho app runtime); có thể chứa mật khẩu khởi tạo owner/app nếu bootstrap Job cần | Postgres StatefulSet, role-bootstrap Job | `[PROPOSED]`; secret file ignored; không commit value; production dùng secret manager/ngoài repo **PENDING** |
| `migration-db-secret` | Secret (`secretGenerator` từ `secrets/migration-db.env`) | `MIGRATOR_DATABASE_URL` của owner/migrator | Migration Job (local cả seed-local nếu dùng) | `[PROPOSED]`; SQL role **PENDING** |
| `payment-app-secret` | Secret (`secretGenerator` từ `secrets/payment-app.env`) | `DATABASE_URL` của `payment_app` trỏ `postgres:5432/payment` | 6 app Deployments | `[PROPOSED]`; app không dùng superuser; `AUD-P1-14` gap |
| `rabbitmq-secret` | Secret (`secretGenerator` envs `secrets/rabbitmq.env` + files `definitions.json`) | Env: `RABBITMQ_DEFAULT_USER`, `RABBITMQ_DEFAULT_PASS`, `RABBITMQ_ERLANG_COOKIE`, `RABBITMQ_URL`; file key `definitions.json` (topology + users/passwords; local copy/generated from repo definitions, ưu tiên non-admin app user ở 2.1.5) | RabbitMQ StatefulSet (default user/pass/cookie + file), sweeper/worker/dlq (`RABBITMQ_URL` keyRef) | `[PROPOSED]`; local-only guest/guest; production credential/user tách riêng **PENDING** |
| `rabbitmq-config` | ConfigMap | `rabbitmq.conf` từ `infra/local/rabbitmq/rabbitmq.conf` | RabbitMQ StatefulSet | `[CONFIG-VERIFIED]` file nguồn; mount read-only |
| `db-migrations` | ConfigMap | `001_init.sql` (configMapGenerator/from-file) | Migration Job | `[CONFIG-VERIFIED]` file nguồn; cơ chế path Kustomize **PENDING** |
| `seed-local-config` | ConfigMap local overlay | `002_seed_local.sql` | seed-local Job | `[CONFIG-VERIFIED]` file nguồn; chỉ local |

#### 6.2.5 Service, PDB và NetworkPolicy

| Resource (file đề xuất) | Cấu hình 2.2 `[PROPOSED]` | Nguồn / Tag | PENDING / Lưu ý |
|---|---|---|---|
| Services cho 6 app (`services/*-service.yaml`) | `api`: ClusterIP, port `http` 8000 → targetPort 8000, port `metrics` 9090 → 9090; `sweeper`, `worker`, `dlq-handler`, `reaper`, `reconciler`: ClusterIP chỉ port `metrics` 9090 → 9090. Selector theo label `app.kubernetes.io/component` | `[CODE-VERIFIED]` `api.py` API_PORT 8000, `metrics.py` 9090; `[PROPOSED]` | 2.2 local **không** tạo NodePort/LoadBalancer/Ingress; truy cập lab qua `kubectl port-forward` (tương tác NetworkPolicy/CNI **PENDING**) |
| Services hạ tầng | `postgres` ClusterIP 5432 + `postgres-headless`; `rabbitmq` ClusterIP 5672/15672 + `rabbitmq-headless` | `[CONFIG-VERIFIED]` compose port mapping; `[PROPOSED]` | Management 15672 không mở public; local debug **PENDING** |
| `pdb/api-pdb.yaml` | Base `minAvailable: 1` (giả định deployment production ≥2 replica); local overlay patch `maxUnavailable: 1` vì `api replicas=1` để drain local không bị treo | `[PROPOSED]`; replicas evidence §1.2 | PDB chỉ bảo vệ voluntary disruption, **không chứng minh HA**; local 1 replica vẫn downtime khi eviction |
| `pdb/worker-pdb.yaml` | `minAvailable: 1` khớp `worker replicas=2` local; selector component `worker` | `[PROPOSED]`; fencing test 1 phần §1.2 | Không đảm bảo zero-downtime nếu chưa có tải test nhiều pod (`AUD-P1-16`/`PENDING`) |
| PDB cho singleton (sweeper/dlq/reaper/reconciler/Postgres/RabbitMQ) | **Không tạo PDB** trong 2.2 local vì replicas=1, multi-replica chưa kiểm chứng; thêm PDB chỉ sau khi có test đồng thời/F-5 và replica≥2 | `[CODE-VERIFIED]` ràng buộc §1.2; `[PROPOSED]` | Không tuyên bố HA cho các thành phần singleton |

**NetworkPolicy (namespace `payment-platform`, mặc định deny cả ingress/egress):**

| File policy | Pod áp dụng | Ingress cho phép | Egress cho phép | Tag / Ghi chú |
|---|---|---|---|---|
| `default-deny.yaml` | Tất cả pod trong namespace | Không (deny all) | Không (deny all) | `[PROPOSED]`; cần CNI enforce — **PENDING** kiểm chứng OrbStack |
| `allow-dns.yaml` | Tất cả pod trong namespace | — | UDP/TCP **53** tới namespace `kube-system` (label `kubernetes.io/metadata.name: kube-system`; cân nhắc thêm pod label CoreDNS nếu verify được) | `[PROPOSED]`; **bắt buộc DNS 53**; label CoreDNS **PENDING** verify trong 2.2 |
| `postgres-netpol.yaml` | Pod `postgres` | TCP 5432 từ các pod app components (`api`, `sweeper`, `worker`, `dlq-handler`, `reaper`, `reconciler`) và Job labels (`role-bootstrap`, `migration`, `seed-local`) trong cùng namespace | DNS (qua policy DNS chung); không egress khác | `[CODE-VERIFIED]` app/Job dependencies; `[PROPOSED]` |
| `rabbitmq-netpol.yaml` | Pod `rabbitmq` | TCP 5672 từ `sweeper`, `worker`, `dlq-handler`; **không** mở 15672 mặc định | DNS; không mở port cluster Erlang 4369/25672 (single node) | `[CODE-VERIFIED]` `mq.py`/compose; `[PROPOSED]`; `AUD-P1-12`/cluster HA **PENDING** |
| `migration-netpol.yaml` | Pod Job `role-bootstrap`, `migration`, `seed-local` | Không | TCP 5432 tới `postgres` + DNS 53 | `[PROPOSED]` |
| `api-netpol.yaml` | Pod `api` | TCP 8000 từ namespace Ingress controller (**2.3 hook**; local 2.2 không có rule external) + TCP 9090 metrics từ namespace monitoring (**2.3 hook**; local chưa có) | TCP 5432 tới `postgres` + DNS 53 | `[CODE-VERIFIED]` API chỉ DB, không MQ; `[PROPOSED]`; ingress/metrics hook **PENDING** |
| `sweeper-netpol.yaml` / `worker-netpol.yaml` / `dlq-handler-netpol.yaml` | Pod tương ứng | TCP 9090 metrics từ namespace monitoring (2.3 hook) | TCP 5432 tới `postgres`, TCP 5672 tới `rabbitmq`, DNS 53 | `[CODE-VERIFIED]` phụ thuộc; `[PROPOSED]` |
| `reaper-netpol.yaml` / `reconciler-netpol.yaml` | Pod tương ứng | TCP 9090 metrics từ namespace monitoring (2.3 hook) | TCP 5432 tới `postgres`, DNS 53 | `[CODE-VERIFIED]` không dùng MQ; `[PROPOSED]` |

> **Chưa xác minh:** OrbStack CNI có enforce NetworkPolicy hay không; hành vi kubelet probe / `kubectl port-forward` khi default-deny bật; cách đánh địa chỉ/label CoreDNS. 2.2 phải test cả chiều allow và deny (ví dụ pod không có label gọi Postgres/RabbitMQ phải bị chặn) rồi ghi evidence; nếu CNI không enforce phải báo rõ `[UNVERIFIED]`, không tuyên bố đã cô lập mạng. `[UNVERIFIED]`/`PENDING`

#### 6.2.6 Hook Observability & Ingress cho Chặng 2.3

| Hook | Vị trí dự kiến | Nội dung 2.3 | Điều kiện / Phụ thuộc |
|---|---|---|---|
| Metrics scraping | `overlays/local/observability/` (chưa tạo ở 2.2); Service port đã đặt tên `metrics:9090`; pod container port `metrics` | Cấu hình scrape 6 Service metrics 9090 (Prometheus config hoặc ServiceMonitor nếu cài prometheus-operator); dashboard/alert PrometheusRule cho invariant/outbox/DLQ/heartbeat/pool; thuộc F-6/`AUD-P1-19/20/28` | Cluster hiện **chưa có** Prometheus CRD/operator/pod monitoring → chọn stack và cài ở 2.3 (**PENDING**); metric collector hiện chỉ reconciler khi flag true; `ENABLE_INVARIANT_COLLECTOR` không nhân bản |
| Collector singleton | Không tạo thêm Deployment collector ở 2.2; giữ reconciler=1 | Leader election/advisory lock hoặc tách collector (F-5/`AUD-P2-08`) trước khi scale reconciler >1 | Chưa có bằng chứng scale-out; 2.2 giữ 1 replica |
| Ingress | `overlays/local/ingress/` (chưa tạo ở 2.2) | Ingress resource + ingress controller + TLS + auth integration (F-1); mở NetworkPolicy ingress TCP 8000 tới API từ namespace ingress controller; cập nhật Service type nếu cần | **BLOCKED bởi F-1** (authn/authz + principal-derived `client_id` chưa có); cluster chưa có Ingress controller (`PENDING`); **không mở API ra ngoài ở 2.2 local** |
| Tracing/correlation | Code/app + observability 2.3 | Real OTel exporter + correlation persistence/metrics/alert coverage (F-6) | Ngoài scope 2.2; `PENDING` code changes + stack |

### 6.3 Traceability Matrix: `Nguồn code/config → Blueprint + Tag → Cấu hình K8s 2.2`

| Nguồn code/config (file:dòng / ID) | Thuộc tính / hành vi được ánh xạ | Blueprint + Tag | Cấu hình K8s 2.2 đề xuất | Trạng thái / PENDING |
|---|---|---|---|---|
| `services/payment-core/Dockerfile:9,16,25-27,32-36` | Một image `payment-core`; runtime Python 3.12-slim; copy app + `contracts/payment-event.schema.json`; `USER 10001:10001`; `EXPOSE 8000 9090`; CMD uvicorn (không dùng cho background) | §1.1, §1.4, §6.1, §6.2.1 — `[CONFIG-VERIFIED]`/`[CODE-VERIFIED]` | `overlays/local/patches/image-local.yaml` (`payment-core:local`); securityContext non-root cho 6 Deployment; env `PAYMENT_EVENT_SCHEMA_PATH`; `/app/contracts` read-only trong image | Pin digest base, test OrbStack image load, readOnlyRootFS **PENDING** (`C-2`/PR riêng) |
| `services/payment-core/app/common/config.py:20-119`, `.env.example` | Toàn bộ env, default, validator (`heartbeat < lease`, ports, pool, chaos flags); `INSTANCE_ID` hostname | §2.1, §2.2, §6.2.4 — `[CODE-VERIFIED]`/`[CONFIG-VERIFIED]` | ConfigMap `payment-app-config`; Secret `payment-app-secret`, `rabbitmq-secret`; `INSTANCE_ID` Downward API `metadata.name`; reconciler override `ENABLE_INVARIANT_COLLECTOR=true` | Env statement/idle timeout mới của `AUD-P2-05` **PENDING** 2.1.5 |
| `services/payment-core/app/common/db.py:59-111,150-154` | `Database.connect()` fail-fast + `SELECT 1`; pool min/max; chỉ set `lock_timeout`; thiếu statement/idle timeout | §1.1, §3.2, §6.2.1, §6.2.4 — `[CODE-VERIFIED]` | `DB_POOL_MIN_SIZE/MAX_SIZE`, `DB_CONNECT_TIMEOUT`, `DB_LOCK_TIMEOUT_MS` trong `payment-app-config`; `DATABASE_URL` Secret; NetworkPolicy app → Postgres 5432; startup budget cho probes | `AUD-P2-05` closure + test timeout **PENDING** 2.1.5 |
| `services/payment-core/app/api.py:120-144,290-324` | FastAPI lifespan start metrics/DB; `/healthz` = `SELECT 1` (503 khi DB lỗi); SIGTERM uvicorn + lifespan shutdown; không có `/livez`/`/readyz` | §1.1, §1.3, §3.1 F-4, §6.2.1/6.2.2 — `[CODE-VERIFIED]` | `api-deployment.yaml`: command `python -m app.api`; port 8000/9090; readiness `httpGet /healthz:8000`; liveness tạm `tcpSocket:8000`; grace 30; Service `api`; NetPol ingress 2.3 hook / egress Postgres | `/livez` thật, max request duration, auth F-1 **PENDING** |
| `services/payment-core/app/sweeper.py:86-210`, `app/common/mq.py:166-243` | Poll outbox batch 100 transaction; publisher confirm; timeout 10s; SIGTERM hoàn tất batch; không health endpoint; cần DB + RabbitMQ | §1.1, §1.2, §1.3, §3.1 F-4/F-8, §6.2.2 — `[CODE-VERIFIED]` | `sweeper-deployment.yaml`: `python -m app.sweeper`, metrics 9090, replicas 1, grace 45, secrets DB+MQ; NetPol egress Postgres+RabbitMQ; metrics Service | Probe readiness thật, concurrent test `SKIP LOCKED`, bound batch/shutdown `AUD-P1-08` **PENDING**/F-4/F-8 |
| `services/payment-core/app/worker.py:77-156,530-603`, `tests/test_worker_fencing.py` | Lease 30s/heartbeat 10s; claim+fencing; prefetch 10; commit-before-ACK; SIGTERM cancel consumer + drain 10s hardcoded; không health endpoint | §1.1, §1.2, §1.3, §6.2.1/6.2.2 — `[CODE-VERIFIED]` | `worker-deployment.yaml`: replicas 2 local; `terminationGracePeriodSeconds: 45`; `worker-pdb` minAvailable 1; secrets DB+MQ; NetPol Postgres+RabbitMQ; metrics Service 9090 | Health probe thật, pool/prefetch capacity test, tải nhiều pod (`AUD-P1-16`) **PENDING**/F-4 |
| `services/payment-core/app/dlq_handler.py:209-223,318-468`, `tests/test_dlq_handler.py` | Consume `payment.dlq`; evidence table idempotent `ON CONFLICT`; SIGTERM cancel + drain 10s; requeue vô hạn khi lease còn sống (`AUD-P1-10`); không health endpoint | §1.1, §1.2, §1.3, §3.1 F-8, §6.2.2 — `[CODE-VERIFIED]` | `dlq-handler-deployment.yaml`: replicas 1, grace 45, secrets DB+MQ, NetPol Postgres+RabbitMQ; metrics Service | Health probe thật, attempt policy `AUD-P1-10`, multi-consumer broker test **PENDING**/F-4/F-8 |
| `services/payment-core/app/reaper.py:26-96`, `tests/test_reaper.py` | Một câu SQL re-emit stuck work `LIMIT 100 FOR UPDATE ... SKIP LOCKED`; không dùng MQ; không health endpoint; SIGTERM giữa cycle | §1.1, §1.2, §1.3, §6.2.2 — `[CODE-VERIFIED]` | `reaper-deployment.yaml`: replicas 1, grace 45, secret DB only, egress Postgres; metrics Service | Concurrent reaper test, statement timeout `AUD-P2-05`, health probe **PENDING**/F-4/F-7 |
| `services/payment-core/app/reconciler.py:1-18,50-75,270-348`, `app/common/metrics.py:45-50,105-173` | Reconcile UNKNOWN candidate batch 100 không check `stop_event` giữa candidate; collector optional static flag; SIGTERM chỉ giữa cycle; không MQ | §1.1, §1.2, §3.3, §3.1 F-4/F-5, §6.2.2 — `[CODE-VERIFIED]` | `reconciler-deployment.yaml`: replicas 1 **bắt buộc** khi collector bật; env override `ENABLE_INVARIANT_COLLECTOR=true`; grace 45; secret DB only; egress Postgres | Phương án A `AUD-P2-07` (2.1.5), leader election/F-5, health probe, scale-out test **PENDING** |
| `db/migrations/001_init.sql`, `002_seed_local.sql` | Schema idempotent; constraints/triggers/views; **không tạo role/grant**; seed local idempotent | §3.1 F-7, §6.2.3, §6.2.4 — `[CODE-VERIFIED]`/`[CONFIG-VERIFIED]` | ConfigMap `db-migrations` (001) + local `seed-local-config` (002); `jobs/migration-job.yaml` chạy 001 bằng owner/migrator; `jobs/role-bootstrap-job.yaml` tách role; local `seed-local-job.yaml`; **không mount initdb** vào Postgres | Role bootstrap SQL/grants + `payment_app` negative tests + Job sequencing/ConfigMap path + image `postgres:16-alpine` digest **PENDING** 2.1.5/2.2 |
| `infra/local/docker-compose.yml:46-147` | Image Postgres 16-alpine/RabbitMQ 3.13-management; env defaults; healthchecks; 6 command `python -m app.*`; worker 2; collector chỉ reconciler=true; pool sizing; ports 8000/9090 | §1.1, §2, §6.2.2/6.2.3/6.2.5 — `[CONFIG-VERIFIED]` | StatefulSets Postgres/RabbitMQ + services + PVC; 6 Deployments replicas/commands; probes chuyển healthcheck compose sang K8s; ConfigMaps/Secrets; NetworkPolicies | Image digest pin + scan `postgres`/`rabbitmq` **PENDING**; rootfs/securityContext cho infra **PENDING** |
| `infra/local/rabbitmq/rabbitmq.conf`, `definitions.json:1-121` | `definitions.import_backend=local_filesystem`, path `/etc/rabbitmq/definitions.json`; user guest admin; vhost `/`; queues quorum/TTL/DLX/delivery-limit; exchanges/bindings; `payment.events` không consumer/retention | §6.1, §6.2.3, §6.2.4 — `[CONFIG-VERIFIED]` | ConfigMap `rabbitmq-config`; Secret `rabbitmq-secret` key `definitions.json` từ file ignored; RabbitMQ StatefulSet mount conf + definitions; NetPol AMQP 5672 từ sweeper/worker/dlq | Non-admin app user/tách credential khỏi definitions + `AUD-P1-12` owner **PENDING** 2.1.5/PR riêng |
| `.gitignore:1-7`, `.env.example`, `.dockerignore` | `.env`, `*.secret.yaml`, `secrets/` bị ignore; `.dockerignore` loại tests/docs/.git/khỏi image context | §2.3, §6.1, §6.2.4 — `[CONFIG-VERIFIED]` | `secretGenerator` local từ `overlays/local/secrets/*.env` và `definitions.json`; không commit secret; image build context repo root giữ contract schema + app | Secret production source/secret manager ngoài repo **PENDING**; local file phải tạo thủ công (không tạo ở 2.1A) |
| `docs/DESIGN.md:14`, `docs/audit/PHASE_1_AUDIT_REPORT.md` (`AUD-P1-14`, `AUD-P1-23`, `AUD-P1-16`, `AUD-P2-05/07/08`, `AUD-P1-01/03`) | Migration K8s Job (`PreSync`); các gap role/timeout/probe/shutdown/collector/auth/provider là điều kiện thiết kế | §3.1–§3.5, §6.1, §6.2, §6.4 — `[CONFIG-VERIFIED]`/`[PROPOSED]` | Jobs/NetworkPolicy/replicas/grace/probes flags trong manifests; không mở Ingress trước F-1; không coi PDB/grace là fix code; portable sang controller hook khi có controller | Argo/PreSync controller chưa có trong OrbStack (**PENDING**); F-1/F-9 gate real traffic; F-4/F-5/F-6/F-7/F-8/F-10 backlog |
| `.github/workflows/ci.yml` | CI hiện test/build image nhưng **không validate manifests K8s**, không có `pip-audit`/`gitleaks`; Trivy pin floating | §3.1 C-1/C-2/F-2/F-3, §5 — `[CONFIG-VERIFIED]` | Không đưa K8s manifest validation vào 2.2 local trừ khi được duyệt; 2.1B chỉ sửa CI security theo §5; 2.2 verification thực hiện thủ công trên OrbStack | Manifest lint/dry-run (`kubectl kustomize`/`--dry-run`) evidence **PENDING** 2.2; image digest/scans **PENDING** |

### 6.4 Danh sách `PENDING` / `[UNVERIFIED]` bắt buộc theo dõi ở 2.2 và sau

| ID | Mục chưa có bằng chứng | Ảnh hưởng | Cách xác minh/đóng |
|---|---|---|---|
| K-P1 | Cách đưa image `payment-core:local` vào runtime K8s của OrbStack (Docker image store có chia sẻ với cluster không) | Deployment `ImagePullBackOff` nếu không load được | Thử build + deploy local, ghi command/evidence; nếu cần registry/load (`orb`/containerd) ghi rõ ở README 2.2 |
| K-P2 | CNI OrbStack có enforce `NetworkPolicy` không; label CoreDNS; hành vi kubelet probe/`kubectl port-forward` khi default-deny | Cô lập mạng có thể không hiệu lực hoặc probe/port-forward bị chặn | Test allow/deny thực tế (pod test gọi Postgres/RabbitMQ/metrics), kiểm tra DNS 53; ghi `[UNVERIFIED]` nếu CNI không enforce |
| K-P3 | Kích thước PVC Postgres/RabbitMQ, `local-path` behavior, backup/restore | Hết đĩa/mất dữ liệu local; local-path không HA | Đo nhu cầu lab, ghi size; test pod restart giữ PVC; ghi rõ local-only |
| K-P4 | Image digest + scan cho `postgres:16-alpine`, `rabbitmq:3.13-management-alpine`, image migration; `postgresql-client` | Chuỗi cung ứng/chưa quét CVE ảnh phụ trợ | Pin digest/version + Trivy scan ở 2.2/PR riêng; không tuyên bố đã quét khi chưa |
| K-P5 | Cơ chế đưa `001_init.sql`/`002_seed_local.sql` vào ConfigMap (Kustomize path/load-restrictor) và thứ tự Job trước Deployment; Argo `PreSync` không có trong cluster | Migration chưa chạy hoặc app CrashLoop; seed lỗi | Chạy `kubectl kustomize`/apply thử, wait Job Complete; nếu không dùng Argo ghi rõ apply sequence |
| K-P6 | SQL role-bootstrap/grants tách `payment_owner`/migrator vs `payment_app`; test `payment_app` bị từ chối TRUNCATE/ALTER/CREATE | `AUD-P1-14` chưa đóng; app có thể dùng superuser | PR 2.1.5 bổ sung SQL/grants + negative tests + migration Job dùng đúng/quyền; 2.2 verify thực tế |
| K-P7 | Credential RabbitMQ non-admin + tách user/password khỏi `definitions.json`; `payment.events` retention/consumer | Bảo mật admin guest + queue tích tụ (`AUD-P1-12`) | 2.1.5/PR riêng thiết kế user/grants/topology; 2.2 local có thể tạm guest/guest local-only, ghi rõ |
| K-P8 | Resource requests/limits CPU/RAM; capacity DB pool 5 < worker prefetch 10; max connection Postgres | OOM/throttle/đói connection hoặc heartbeat starvation (`AUD-P1-16`) | Đo k6/load ở 2.4; đặt request/limit theo số đo + test capacity; hiện ghi **PENDING** |
| K-P9 | `readOnlyRootFilesystem: true` + `emptyDir /tmp` + `PYTHONDONTWRITEBYTECODE` chạy thật với 6 entrypoint; securityContext cho Postgres/RabbitMQ; Pod Security `restricted` trên OrbStack | Pod startup lỗi hoặc vi phạm PSA | Chạy thử từng workload, đọc log/events; chỉ bật `enforce: restricted` khi tất cả pass |
| K-P10 | Health/readiness endpoint thật cho 5 tiến trình nền; `/livez`/`/readyz` cho API; max request duration cho grace API 30s | Readiness tạm TCP 9090 có thể báo ready giả; shutdown API có thể vượt 30s | Thực hiện F-4 ở 2.1.5; đo request/batch time ở 2.4 rồi chốt probe/grace |
| K-P11 | Max batch time reconciler/sweeper, hành vi SIGTERM slow batch; 45s grace chưa có measurement | `AUD-P2-07`/`AUD-P1-08`; shutdown không graceful/SIGKILL | Phương án A + test slow batch ở 2.1.5; k6/chaos 2.4; ghi rõ grace không phải fix |
| K-P12 | Concurrent safety sweeper/reaper/reconciler/dlq nhiều replica; scale reconciler với collector | Có thể nhân bản outbox/reaper/collector race | Giữ replicas=1 (worker=2 theo fencing); test đồng thời ở 2.4/F-4/F-5 trước khi scale |
| K-P13 | Prometheus stack/CRD/operator + Ingress controller chưa có trong cluster | Không thể tạo ServiceMonitor/PrometheusRule/Ingress ở 2.2 | Chọn stack/controller ở 2.3; giữ hooks `observability/`, `ingress/`; không bật public API trước F-1 |
| K-P14 | Secret production/ngoài local (secret manager, rotation, RBAC đọc Secret) | Local secret file không phải giải pháp production | Thiết kế secret delivery/RBAC ở 2.2/2.3; không commit secret; ghi rõ local-only |
| K-P15 | Manifest validation/test tự động trong CI; `kubectl` version client 1.33.9 vs cluster 1.36.5 | Drift schema/lint không được CI bắt | Chạy `kubectl kustomize`/dry-run trong 2.2 thủ công; cân nhắc thêm CI validation ở PR sau (không tự sửa CI ở 2.1A) |
| K-P16 | F-1 authn/authz/principal-derived `client_id`, F-9 provider reservation/capture, F-6 tracing/correlation, F-10 blocked checks | Release-blocking real traffic/real PSP; observability chưa đầy đủ | Giữ open trong backlog; không mở Ingress/real PSP; đóng theo lộ trình §3 |

---

**Hết Blueprint Chặng 2.1A.** Mọi đề xuất K8s trong tài liệu này chỉ là blueprint để duyệt, chưa phải hạ tầng đã triển khai; Chặng 2.1B chờ quyết định của user trước khi thực hiện thay đổi CI.

# Chaos tests — Payment Reliability Lab

Bộ kiểm thử hỗn loạn (chaos test) đối ứng mục 8 (bất biến) và mục 11
(kịch bản sự cố) của [`docs/DESIGN.md`](../docs/DESIGN.md). Mỗi kịch bản
**gây đúng một lỗi** vào hệ thống đang chạy thật (PostgreSQL + RabbitMQ +
7 container `payment-core`), rồi khẳng định:

1. hành vi quan sát được từ bên ngoài (HTTP status, trạng thái giao dịch), và
2. cả 5 bất biến ở mục 8 vẫn đúng sau khi hệ thống ổn định trở lại.

## Yêu cầu trước khi chạy

- Docker với Compose v2 và `make` (để lên stack). Các script cần thêm
  `curl` và `python3` (chỉ dùng để dựng JSON/body và đọc field của response).
- Stack phải đang chạy: `make up` từ thư mục gốc của repo. Các script tự
  gọi `make up` nếu API chưa trả lời ở `/healthz`, nhưng nên lên stack trước
  để lỗi hiện rõ ràng.

## Chạy toàn bộ (khuyến nghị)

```bash
make chaos
```

Target này lên stack (`docker compose up -d --wait`) rồi chạy tuần tự cả
5 kịch bản; kịch bản nào fail thì `make` dừng ngay với mã lỗi khác 0.
Tổng thời gian khoảng **2–3 phút**, phần lớn là kịch bản 03 (đóng băng
thật 35s + chờ lease 30s hết hạn).

Hoặc chạy từng kịch bản độc lập (script nào cũng tự reset dữ liệu seed
sạch ở đầu và tự kiểm tra bất biến ở cuối):

```bash
./chaos-tests/scenarios/01_network_retry.sh
./chaos-tests/scenarios/02_rabbitmq_outage.sh
./chaos-tests/scenarios/03_zombie_worker.sh
./chaos-tests/scenarios/04_poison_message.sh
./chaos-tests/scenarios/05_provider_timeout.sh
```

> Mỗi kịch bản **xoá toàn bộ dữ liệu nghiệp vụ hiện tại** và nạp lại seed
> (`a1` = 10.000.000 VND qua giao dịch funding `...00ff`). Đừng chạy khi
> đang có dữ liệu cần giữ trong DB local.

## Kiểm tra bất biến — `scenarios/assert_invariants.sh`

```bash
./chaos-tests/scenarios/assert_invariants.sh            # 5 bất biến, mục 8
./chaos-tests/scenarios/assert_invariants.sh --allow-dlq
```

Truy vấn PostgreSQL (qua `docker compose exec postgres psql`) và in rõ
PASS/FAIL cho từng tiêu chí; thoát mã `1` nếu bất kỳ bất biến nào vi
phạm (hoặc không truy vấn được DB).

| # | Bất biến | Truy vấn | Kỳ vọng |
| --- | --- | --- | --- |
| 1 | Số dư cache = Σ CREDIT − Σ DEBIT của từng tài khoản | `SELECT count(*) FROM v_account_balance_mismatch` | `0` |
| 2 | Tổng số dư toàn hệ thống = 0 | `SELECT COALESCE(sum(balance_minor), 0) FROM accounts` | `0` |
| 3 | `COMPLETED` ⇔ có đúng 2 bút toán | `SELECT count(*) FROM v_ledger_orphans` | `0` |
| 4 | Không giao dịch nào kẹt quá ngưỡng | `SELECT count(*) FROM v_stuck_transactions` | `0` |
| 5 | Không outbox nào chưa publish quá lâu | `SELECT count(*) FROM outbox_events WHERE published_at IS NULL AND created_at < now() - interval '1 minute'` | `0` |

Lưu ý về từng bất biến:

- **#4 và `--allow-dlq`**: view `v_stuck_transactions` kể cả `DEAD_LETTERED`
  là "kẹt" theo chính sách (cần SRE xử lý, xem mục 2/5). Với kịch bản
  poison message (04), giao dịch bị đưa vào DLQ là kết quả *đúng*, nên
  script được gọi với `--allow-dlq`: #4 khi đó đếm
  `v_stuck_transactions WHERE status <> 'DEAD_LETTERED'` — các trạng thái
  kẹt thật (`PENDING` quá 5 phút, lease `PROCESSING` đã hết hạn, `UNKNOWN`)
  vẫn FAIL như thường.
- **#5 dùng ngưỡng 1 phút** (chặt hơn 5 phút trong bảng mục 8 của
  DESIGN.md) vì đây là test trên máy local: outbox còn chưa publish sau
  1 phút là dấu hiệu sweeper/broker đang có vấn đề thật.

#4 cũng chính là nội dung của `make invariants` ở thư mục gốc (bản gốc
dùng ngưỡng 5 phút cho #5 theo đúng bảng mục 8).

## Các kịch bản

Thư mục: `chaos-tests/scenarios/`. Cả năm script dùng chung
`scenarios/lib.sh` (reset seed: truncate mọi bảng nghiệp vụ + nạp lại
4 tài khoản và giao dịch funding, xoá nội dung 4 queue `payment.process`,
`payment.retry`, `payment.dlq`, `payment.events`; helper gọi API, poll DB,
tạo lại worker với cờ chaos). Mọi script đều cài `trap` khôi phục trạng
thái (bật lại RabbitMQ, `SIGCONT` worker đang đóng băng, trả worker về
`CHAOS_*=0/false`) kể cả khi test fail giữa chừng.

### 01 — `01_network_retry.sh` (mục 4.1, bảng mục 11 #1)

- **Lỗi:** client mất response và bấm lại liên tục — bắn **20 request
  song song** (`xargs -P 20`, cùng `Idempotency-Key`, cùng body), cộng
  **1 request dùng lại key với số tiền khác**.
- **Khẳng định:** DB chỉ có đúng **1 giao dịch** cho key đó
  (`UNIQUE (client_id, idempotency_key)`); cả 20 request giống hệt đều
  nhận **202 cùng một `transaction_id`** (1 request gốc + 19 replay);
  request sai số tiền nhận **422** kèm mã `IDEMPOTENCY_KEY_REUSED`;
  giao dịch `COMPLETED` với đúng 2 bút toán sổ cái.
- **Thời gian:** ~5s.

### 02 — `02_rabbitmq_outage.sh` (mục 4.2, bảng mục 11 #2)

- **Lỗi:** `docker compose stop rabbitmq`, tạo **50 giao dịch** qua API
  trong lúc broker sập, rồi bật lại RabbitMQ.
- **Khẳng định:** cả 50 request đều nhận **202** ngay khi broker đang sập
  (API chỉ ghi DB + outbox, không đụng RabbitMQ — không còn dual-write);
  cả 50 dòng outbox ở trạng thái chưa publish; sau khi broker sống lại,
  trong tối đa 30s sweeper đẩy hết outbox và **100% giao dịch về
  `COMPLETED`**, không còn outbox chưa publish.
- **Thời gian:** ~15s.

### 03 — `03_zombie_worker.sh` (mục 4.3, bảng mục 11 #3b)

- **Lỗi:** `worker-1` được tạo lại với `CHAOS_DELAY_MS=35000` (claim xong
  ngủ 35s, heartbeat giữ lease), `worker-2` chạy bình thường
  (`CHAOS_DELAY_MS=0`) nhưng tạm dừng để `worker-1` claim trước. Bắn 1
  giao dịch; ngay khi thấy `fencing_token=1, lease_owner=worker-1` thì
  `docker kill -s STOP` đóng băng `worker-1`.
- **Cướp lease:** đóng băng 35s khiến heartbeat dừng → lease 30s hết hạn.
  Sau đó script phát bản tin `payment.requested` trùng cho cùng
  `transaction_id` qua RabbitMQ HTTP API — đây là delivery trùng mà
  broker giao lại / reaper phát lại sau khi lease bị thu hồi (mục 4.3).
  (Riêng reaper thật có điều kiện chống bơm trùng trong 5 phút đầu —
  mục 5 — nên test bơm delivery trùng trực tiếp thay vì chờ reaper.)
  Vì worker zombie vẫn giữ prefetch credit, broker có thể giao bản tin
  trùng cho chính nó; script phát lặp lại tới khi một bản tin tới được
  `worker-2`, worker này claim lại với **`fencing_token=2`** và hoàn tất
  giao dịch.
- **Khẳng định:** sau `docker kill -s CONT`, zombie tỉnh dậy nhưng bị
  fencing từ chối (heartbeat/commit với token 1 không khớp): trạng thái
  vẫn `COMPLETED`, vẫn đúng **1 cặp bút toán**, và `transaction_events`
  ghi nhận đủ **2 lần claim** (`to_status = 'PROCESSING'` ≥ 2).
- **Thời gian:** ~70–90s (35s đóng băng + 30s lease + thời gian tạo lại
  container). Các worker được khôi phục `CHAOS_DELAY_MS=0` khi kết thúc.

### 04 — `04_poison_message.sh` (mục 4.4, bảng mục 11 #4)

- **Lỗi:** bơm thẳng vào broker qua RabbitMQ HTTP API
  (`POST /api/exchanges/%2F/payment.exchange/publish`, routing key
  `payment.process`), bỏ qua API/outbox:
  1. bản tin JSON hỏng cú pháp: `{this-is-not-json`;
  2. bản tin JSON hợp lệ nhưng thiếu field bắt buộc: `{"v":1}` (không có
     `transaction_id`).
- **Khẳng định:** worker validate kích thước + schema **trước** mọi việc
  khác và `reject(requeue=false)` ngay lần đầu → bản tin vào
  `payment.dlq` → DLQ handler lưu vào `dead_letter_messages` với trạng thái
  **`OPEN`** (đủ 2 dòng, payload khớp đúng nội dung độc). Bắn thêm
  **5 giao dịch hợp lệ** đều `COMPLETED` chứng minh luồng chính không bị
  nghẽn. Bất biến được kiểm tra với `--allow-dlq`.
- **Thời gian:** ~10s.

### 05 — `05_provider_timeout.sh` (mục 6, bảng mục 11 #5)

- **Lỗi:** tạo lại cả 2 worker với `CHAOS_PROVIDER_TIMEOUT=true`, bắn
  1 giao dịch.
- **Khẳng định:** giao dịch chuyển sang **`UNKNOWN`** (không bao giờ đoán
  là `FAILED`) kèm đúng **1 bản ghi `TIMEOUT`** trong `provider_attempts`
  — provider ghi nhận charge đúng 1 lần theo `provider_request_id =
  transaction_id`. Sau đó khôi phục worker về bình thường và đợi
  `reconciler` đối soát: giao dịch về **`COMPLETED`** (trạng thái kết thúc
  hợp lệ, kèm đúng 1 cặp bút toán), số bản ghi provider vẫn là 1.
- **Thời gian:** ~30–60s (reconciler tick mỗi 15s).

## Tải đồng thời — `k6/load_test.js`

```bash
k6 run chaos-tests/k6/load_test.js
# hoặc không có k6 trên máy (macOS: dùng host.docker.internal):
docker run --rm -v "$PWD/chaos-tests/k6:/scripts" \
  -e BASE_URL=http://host.docker.internal:8000 \
  grafana/k6 run /scripts/load_test.js
```

Hồ sơ tải: **10 VU hằng số trong 30s** (`constant-vus`), mỗi VU bắn
`POST /payments` (`a1 → b1`, 1.000 VND/request). Khoảng **20% request cố
tình gửi lại `Idempotency-Key` đã dùng** (kèm đúng body gốc) để kiểm tra
độ ổn định của idempotency dưới tải: mọi replay phải nhận `202` với
**cùng `transaction_id`** như request gốc. File đặt ngưỡng
`http_req_failed < 5%`, `p(95) < 2s`, tỉ lệ checks đạt > 95%.

Trước khi chạy k6 nên reset DB về seed sạch, ví dụ:

```bash
bash -c 'source chaos-tests/scenarios/lib.sh; reset_database'
```

Chạy xong đợi vài giây cho worker xử lý nốt backlog rồi kiểm tra:

```bash
make invariants
```

Lưu ý: k6 không nằm trong `make chaos` vì máy chạy local không phải lúc
nào cũng có k6; 5 kịch bản trong `make chaos` không cần k6.

## Biến môi trường (ghi đè khi cần)

| Biến | Mặc định | Ý nghĩa |
| --- | --- | --- |
| `API_BASE_URL` | `http://localhost:8000` | Địa chỉ Payment API |
| `RABBITMQ_HTTP_URL` | `http://localhost:15672` | RabbitMQ Management API |
| `RABBITMQ_USER` / `RABBITMQ_PASS` | `guest` / `guest` | Tài khoản management |
| `POSTGRES_USER` / `POSTGRES_DB` | `payment` / `payment` | DB đích khi truy vấn kiểm tra |
| `COMPOSE_FILE` | `infra/local/docker-compose.yml` | File compose dùng cho mọi lệnh `docker compose` |
| `BASE_URL` (chỉ k6) | `http://localhost:8000` | Địa chỉ API từ nơi k6 chạy |

## Xử lý khi test fail

- Xem log container: `make logs` hoặc
  `docker compose -f infra/local/docker-compose.yml logs <service>`
  (`worker-1`, `worker-2`, `sweeper`, `dlq-handler`, `reconciler`…).
- Tra trạng thái DB: `make invariants`,
  `./chaos-tests/scenarios/assert_invariants.sh`, hoặc psql trực tiếp vào
  các view `v_account_balance_mismatch`, `v_ledger_orphans`,
  `v_stuck_transactions` và bảng `dead_letter_messages`,
  `provider_attempts`, `transaction_events`.
- Nếu một kịch bản chết giữa chừng (Ctrl-C, mất mạng…), các `trap` trong
  script sẽ khôi phục RabbitMQ/worker, nhưng chắc chắn nhất là chạy lại
  `make chaos` từ đầu (mỗi kịch bản tự reset seed), hoặc
  `docker compose -f infra/local/docker-compose.yml up -d --force-recreate worker-1 worker-2 rabbitmq`
  để đưa môi trường về bình thường.
- Kiểm tra cổng: API `8000`, PostgreSQL `5432`, RabbitMQ AMQP `5672`,
  Management `15672` phải trống trước khi `make up`.

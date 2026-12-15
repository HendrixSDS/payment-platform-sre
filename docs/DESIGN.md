# Payment Reliability Lab — Thiết kế nghiệp vụ & schema

> Tài liệu đi kèm `db/001_init.sql` (DDL) và `db/smoke_test.sql` (kiểm chứng các cơ chế).
> Stack giả định: **PostgreSQL 13+**, **RabbitMQ 3.12+ (quorum queue)**. Schema và smoke test đã được chạy thử trên PostgreSQL 16.
> Các sơ đồ dùng Mermaid, GitHub render trực tiếp.

## 0. Nguyên tắc thiết kế

1. **DB là nguồn sự thật, RabbitMQ chỉ là "chuông báo".** Mất bản tin thì Reaper tạo lại từ DB; không bao giờ để trạng thái nghiệp vụ nằm duy nhất trong queue.
2. **At-least-once ở mọi chặng + consumer idempotent = hiệu ứng exactly-once.** Hệ thống chấp nhận bản tin trùng, nhưng không chấp nhận tiền bị trừ trùng.
3. **Mỗi cơ chế ở tầng ứng dụng đều có một chốt chặn ở tầng DB** (UNIQUE, CHECK, trigger). Code có bug thì DB vẫn từ chối.
4. **Bản tin chỉ mang `transaction_id`.** Worker luôn đọc lại trạng thái từ DB, nên bản tin không bao giờ "cũ", nhỏ, khó gây OOM, và ít khả năng thành poison message.
5. **Mọi so sánh thời gian của lease dùng** `now()` **của DB**, không dùng đồng hồ của worker (tránh clock skew).
6.  **\*\*Đóng gói thống nhất, tách tiến trình vận hành:**\*\* Toàn bộ codebase Python dùng chung \*\*1 multi-arch image (`payment-core`)\*\* nhưng tách thành các Deployment/entrypoint độc lập (`api`, `sweeper`, `reaper`, `worker`, `dlq_handler`, `reconciler`) để scale và cô lập lỗi riêng biệt. Migration chạy qua Kubernetes `Job` (`PreSync` hook), không nhúng vào lúc app khởi động.

## 1. Kiến trúc & thành phần

```mermaid
flowchart LR
    C(["Client"]) -->|"POST /payments<br/>Idempotency-Key"| API["Payment API"]
    API -->|"1 tx: INSERT transactions<br/>+ outbox_events"| PG[("PostgreSQL")]

    SW["Outbox Sweeper"] -->|"poll published_at IS NULL<br/>FOR UPDATE SKIP LOCKED"| PG
    SW -->|"publish + confirm"| X{{"payment.exchange"}}
    X --> Q[["payment.process<br/>quorum, delivery-limit=3"]]
    Q --> W["Worker xN"]
    W -->|"claim lease, ghi sổ cái"| PG

    W -->|"lỗi tạm thời"| R[["payment.retry<br/>TTL 10s"]]
    R -->|"DLX quay lại"| X

    Q -->|"reject hoặc vượt delivery-limit"| DLX{{"payment.dlx"}}
    DLX --> DLQ[["payment.dlq"]]
    DLQ --> DH["DLQ Handler"]
    DH -->|"DEAD_LETTERED + dead_letter_messages"| PG
    DH -.->|"cảnh báo"| SRE(["SRE on-call"])

    RP["Reaper / Reconciler"] -->|"quét giao dịch kẹt<br/>tạo lại outbox event"| PG
```




| Thành phần              | Entrypoint (`payment-core`)               | Trách nhiệm                                                                                                                     | Chạy nhiều instance?  |
| ----------------------- | ----------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------- | --------------------- |
| **Payment API**         | `uvicorn app.api:app`                     | Nhận request, kiểm tra idempotency, ghi `transactions` + `outbox_events` trong 1 transaction DB, trả `202`. Không gọi RabbitMQ. | Có                    |
| **Outbox Sweeper**      | `python -m app.sweeper`                   | Đọc `outbox_events` chưa publish, đẩy lên RabbitMQ (publisher confirm), đánh dấu `published_at`.                                | Có, nhờ `SKIP LOCKED` |
| **Worker**              | `python -m app.worker`                    | Claim lease, (gọi provider), ghi sổ cái, ACK. Gia hạn lease bằng heartbeat.                                                     | Có                    |
| **DLQ Handler**         | `python -m app.dlq_handler`               | Tiêu thụ `payment.dlq`, lưu bản tin vào DB, chuyển giao dịch sang `DEAD_LETTERED`, bắn cảnh báo.                                | 1–2                   |
| **Reaper / Reconciler** | `python -m app.reaper` / `app.reconciler` | Lưới an toàn ở tầng DB: tìm giao dịch kẹt, tạo lại event, đối soát với provider.                                                | Có, nhờ `SKIP LOCKED` |


## 2. Máy trạng thái giao dịch

```mermaid
stateDiagram-v2
    [*] --> PENDING: API tạo giao dịch
    PENDING --> PROCESSING: Worker claim lease
    PROCESSING --> PROCESSING: Lease hết hạn, worker khác claim lại và tăng fencing token
    PROCESSING --> COMPLETED: Ghi sổ cái thành công
    PROCESSING --> FAILED: Lỗi nghiệp vụ như không đủ tiền
    PROCESSING --> UNKNOWN: Provider timeout
    UNKNOWN --> COMPLETED: Đối soát cho thấy provider đã xử lý
    UNKNOWN --> FAILED: Đối soát cho thấy provider từ chối
    UNKNOWN --> PENDING: Đối soát cho thấy chưa xảy ra, thử lại
    PENDING --> FAILED: Huỷ thủ công
    PENDING --> DEAD_LETTERED: Bản tin vào DLQ
    PROCESSING --> DEAD_LETTERED: Bản tin vào DLQ, lease đã hết hạn
    DEAD_LETTERED --> PENDING: Redrive sau khi sửa lỗi
    DEAD_LETTERED --> FAILED: Huỷ thủ công
    COMPLETED --> [*]
    FAILED --> [*]
```


| Trạng thái      | Ý nghĩa                                            | Kết thúc? |
| --------------- | -------------------------------------------------- | --------- |
| `PENDING`       | Đã nhận, chờ worker                                | Không     |
| `PROCESSING`    | Một worker đang giữ lease                          | Không     |
| `COMPLETED`     | Đã ghi sổ cái, tiền đã chuyển                      | **Có**    |
| `FAILED`        | Thất bại nghiệp vụ, không bao giờ đổi nữa          | **Có**    |
| `UNKNOWN`       | Không biết provider đã trừ tiền chưa, chờ đối soát | Không     |
| `DEAD_LETTERED` | Bản tin vào DLQ, cần người/job xử lý               | Không     |


Các chuyển trạng thái hợp lệ được **ép bằng trigger `transactions_guard`**; field nghiệp vụ (số tiền, tài khoản, key...) là bất biến; `fencing_token` không bao giờ giảm.

## 3. Luồng chính (happy path)

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant A as Payment API
    participant DB as PostgreSQL
    participant S as Outbox Sweeper
    participant MQ as RabbitMQ
    participant W as Worker

    C->>A: POST /payments, Idempotency-Key K
    A->>DB: BEGIN, INSERT transactions PENDING, INSERT outbox_events, COMMIT
    A-->>C: 202 Accepted, transaction_id, status PENDING

    S->>DB: SELECT outbox chưa publish FOR UPDATE SKIP LOCKED
    S->>MQ: publish, message_id = outbox.id, persistent
    MQ-->>S: publisher confirm
    S->>DB: UPDATE outbox_events SET published_at = now()

    MQ->>W: deliver payment.requested
    W->>DB: CLAIM lease, status PROCESSING, fencing_token + 1
    DB-->>W: fencing_token = F
    loop mỗi 10 giây
        W->>DB: heartbeat gia hạn lease, kèm fencing_token F
    end
    W->>DB: BEGIN, khoá giao dịch kiểm tra F, trừ và cộng số dư, INSERT 2 ledger_entries, COMPLETED, INSERT outbox payment.completed, COMMIT
    W->>MQ: ACK

    C->>A: GET /payments/id
    A-->>C: 200, status COMPLETED
```

**Thứ tự bắt buộc ở worker: commit DB trước, ACK sau.** Crash giữa hai bước chỉ gây giao lại; lần giao lại sẽ thấy `COMPLETED` và ACK ngay.

## 4. Bốn tình huống sự cố

### 4.1 Client mất mạng, bấm "Thanh toán" nhiều lần

```mermaid
sequenceDiagram
    participant C as Client
    participant A as Payment API
    participant DB as PostgreSQL

    C->>A: POST /payments, Key K, body B
    A->>DB: INSERT ... ON CONFLICT DO NOTHING RETURNING id
    DB-->>A: 1 dòng, đã tạo
    A--xC: Response bị mất do rớt mạng

    C->>A: POST lại, Key K, body B
    A->>DB: INSERT ... ON CONFLICT DO NOTHING
    DB-->>A: 0 dòng, đã tồn tại
    A->>DB: SELECT giao dịch theo client_id và key
    alt request_hash trùng
        A-->>C: 202 với cùng transaction_id và trạng thái hiện tại
    else request_hash khác
        A-->>C: 422 IDEMPOTENCY_KEY_REUSED
    end
```

**Điểm then chốt**

- Ràng buộc là `UNIQUE (client_id, idempotency_key)`. Scope theo `client_id` để hai khách hàng khác nhau không đụng key của nhau.
- Tạo giao dịch và outbox bằng **một câu lệnh duy nhất**, nên outbox chỉ được sinh khi giao dịch thật sự mới:

```sql
WITH ins AS (
  INSERT INTO transactions (client_id, idempotency_key, request_hash,
                            source_account_id, destination_account_id, amount_minor, currency)
  VALUES ($1, $2, $3, $4, $5, $6, $7)
  ON CONFLICT (client_id, idempotency_key) DO NOTHING
  RETURNING id
)
INSERT INTO outbox_events (aggregate_id, event_type, routing_key, payload)
SELECT id, 'payment.requested', 'payment.process',
       jsonb_build_object('transaction_id', id, 'v', 1)
FROM ins;
-- Sau đó: SELECT ... FROM transactions WHERE client_id=$1 AND idempotency_key=$2;
-- so sánh request_hash để quyết định 202 hay 422.
```

- **Câu hỏi "request 1 đang chạy dở thì request 2 tới?"** được giải quyết tự nhiên: phần việc đồng bộ của API chỉ là một transaction DB rất ngắn. Nếu request 1 chưa commit, `INSERT` của request 2 **tự chờ** trên unique index cho tới khi request 1 commit/rollback. Vì vậy không cần trạng thái "in-flight" riêng. Giữ isolation mặc định `READ COMMITTED` cho đoạn này.
- `request_hash` = SHA-256 của body đã chuẩn hoá (sắp xếp key, bỏ khoảng trắng).
- Key sống cùng giao dịch nên **không hết hạn** (xem `docs/adr/` nếu muốn tách bảng TTL)

### 4.2 DB lưu xong nhưng RabbitMQ sập (dual-write)

```mermaid
sequenceDiagram
    participant A as Payment API
    participant DB as PostgreSQL
    participant S as Outbox Sweeper
    participant MQ as RabbitMQ

    A->>DB: COMMIT giao dịch + outbox_events, published_at NULL
    A-->>A: Trả 202 cho client, không đụng RabbitMQ
    Note over MQ: RabbitMQ đang sập

    S->>DB: poll outbox chưa publish
    S->>MQ: publish
    MQ--xS: lỗi kết nối hoặc không có confirm
    S->>DB: publish_attempts + 1, next_attempt_at = now() + backoff, last_error

    Note over MQ: RabbitMQ sống lại
    S->>DB: poll lại
    S->>MQ: publish
    MQ-->>S: confirm
    S->>DB: UPDATE published_at = now()

    Note over S,DB: Nếu sweeper chết giữa confirm và UPDATE, bản tin sẽ được publish lần nữa. Worker idempotent nên an toàn.
```

**Điểm then chốt**

- Không còn "dual-write": API chỉ ghi **một** nơi là DB. Việc phát bản tin là bước bất đồng bộ, có thể thử lại vô hạn.
- Poll an toàn với nhiều sweeper:

```sql
BEGIN;
SELECT id, routing_key, payload
FROM outbox_events
WHERE published_at IS NULL AND next_attempt_at <= now()
ORDER BY created_at
LIMIT 100
FOR UPDATE SKIP LOCKED;
-- publish từng bản tin (message_id = id), chờ publisher confirm
UPDATE outbox_events SET published_at = now(), publish_attempts = publish_attempts + 1
WHERE id = ANY($confirmed);
UPDATE outbox_events
SET publish_attempts = publish_attempts + 1, last_error = $err,
    next_attempt_at = now() + LEAST(interval '1 minute', interval '1 second' * power(2, publish_attempts))
WHERE id = ANY($failed);
COMMIT;
```

- Bật **publisher confirms**, `mandatory=true`, `delivery_mode=2` (persistent), queue `durable`. Thiếu một trong các thứ này thì "đã publish" chưa chắc là "đã an toàn".
- `idx_outbox_unpublished` là **partial index** (`WHERE published_at IS NULL`), nên luôn nhỏ dù bảng có hàng triệu dòng. Nên có job dọn outbox đã publish quá N ngày.
- Với nhiều sweeper, thứ tự giao không được đảm bảo. Vì vậy worker không dựa vào thứ tự: luôn quyết định theo **trạng thái hiện tại trong DB**.

### 4.3 Worker crash giữa chừng (OOMKill, GC pause, treo mạng)

```mermaid
sequenceDiagram
    participant MQ as RabbitMQ
    participant A as Worker A
    participant B as Worker B
    participant DB as PostgreSQL

    MQ->>A: deliver
    A->>DB: claim, lease 30s, fencing_token = 1
    Note over A: Bị OOMKill hoặc treo mạng hơn 30s
    Note over DB: lease_expires_at < now()

    MQ->>B: giao lại, hoặc qua payment.retry nếu lease chưa hết
    B->>DB: claim, status PROCESSING đã hết lease nên claim được, fencing_token = 2
    B->>DB: commit sổ cái và COMPLETED, điều kiện fencing_token = 2
    B->>MQ: ACK

    Note over A: A tỉnh dậy, vẫn tin mình giữ giao dịch
    A->>DB: khoá giao dịch với fencing_token = 1
    DB-->>A: 0 dòng, token không khớp
    A->>DB: ROLLBACK, không ghi gì
    A->>MQ: ACK hoặc bỏ

    Note over DB: Chốt chặn cuối: UNIQUE (transaction_id, entry_type) trên ledger_entries
```

**Claim lease** (nguyên tử, nhiều worker cùng gọi chỉ một người thắng):

```sql
UPDATE transactions
SET status = 'PROCESSING',
    lease_owner = $worker,
    lease_expires_at = now() + interval '30 seconds',
    fencing_token = fencing_token + 1,
    attempt_count = attempt_count + 1
WHERE id = $tx
  AND (status = 'PENDING'
       OR (status = 'PROCESSING' AND lease_expires_at < now()))
RETURNING fencing_token;
```

Nếu trả về 0 dòng, worker đọc trạng thái hiện tại để quyết định:


| Trạng thái đọc được         | Hành động                                          |
| --------------------------- | -------------------------------------------------- |
| `COMPLETED` / `FAILED`      | ACK, đây là bản tin trùng                          |
| `PROCESSING`, lease còn hạn | Đẩy sang `payment.retry` (chờ 10s) rồi ACK bản gốc |
| `UNKNOWN` / `DEAD_LETTERED` | ACK, Reconciler/SRE lo                             |
| Không tồn tại               | Reject, vào DLQ                                    |


**Heartbeat** (giao dịch chậm hợp lệ không bị cướp oan; chu kỳ khuyến nghị = lease/3):

```sql
UPDATE transactions SET lease_expires_at = now() + interval '30 seconds'
WHERE id = $tx AND status = 'PROCESSING' AND fencing_token = $F AND lease_owner = $worker;
-- 0 dòng => đã mất lease: dừng ngay, không commit gì
```

**Commit sổ cái** (một transaction DB duy nhất):

```sql
BEGIN;
SET LOCAL app.actor = 'worker-1';           -- để trigger audit ghi đúng người thực hiện

-- 1) Fencing: khoá dòng giao dịch và xác nhận vẫn là chủ lease.
--    0 dòng => ROLLBACK, bỏ. Khoá này cũng chặn worker khác claim giữa chừng.
SELECT source_account_id, destination_account_id, amount_minor, currency
FROM transactions
WHERE id = $tx AND status = 'PROCESSING' AND fencing_token =$F
FOR UPDATE;

-- 2) Khoá 2 tài khoản THEO THỨ TỰ id (tránh deadlock khi 2 giao dịch đi ngược chiều)
SELECT id FROM accounts WHERE id IN ($src,$dst) ORDER BY id FOR UPDATE;

-- 3) Trừ tiền có điều kiện. 0 dòng => không đủ tiền / tài khoản bị khoá => nhánh FAILED
UPDATE accounts SET balance_minor = balance_minor - $amt, version = version + 1
WHERE id = $src AND status = 'ACTIVE' AND (allow_negative OR balance_minor >=$amt)
RETURNING balance_minor;                    -- = src_after
UPDATE accounts SET balance_minor = balance_minor + $amt, version = version + 1
WHERE id = $dst AND status = 'ACTIVE'
RETURNING balance_minor;                    -- = dst_after

-- 4) Sổ cái: đúng 1 DEBIT + 1 CREDIT
INSERT INTO ledger_entries (transaction_id, entry_type, account_id, currency, amount_minor, balance_after)
VALUES ($tx, 'DEBIT',  $src,$cur, $amt,$src_after),
       ($tx, 'CREDIT', $dst,$cur, $amt,$dst_after);

-- 5) Chốt trạng thái + phát sự kiện cho hệ thống phía sau (webhook, thông báo...)
UPDATE transactions
SET status = 'COMPLETED', lease_owner = NULL, lease_expires_at = NULL, finished_at = now()
WHERE id = $tx AND fencing_token =$F;
INSERT INTO outbox_events (aggregate_id, event_type, routing_key, payload)
VALUES ($tx, 'payment.completed', 'payment.events', jsonb_build_object('transaction_id',$tx));
COMMIT;
```

**Nhánh không đủ tiền:** ở bước 3 nếu `UPDATE` trả 0 dòng thì chưa có thay đổi số dư nào, nên có thể `UPDATE transactions SET status='FAILED', failure_code='INSUFFICIENT_FUNDS', finished_at=now() WHERE id=$tx AND fencing_token=$F` rồi `COMMIT`. Nếu lỗi ở bước cộng tiền (sau khi đã trừ) thì `ROLLBACK` rồi đánh dấu `FAILED` trong transaction mới.

**Ba lớp chặn trừ tiền hai lần**, từ trên xuống:

1. **Fencing token**: worker cũ không commit được vì `WHERE fencing_token = $F` không còn khớp.
2. **Trạng thái**: giao dịch đã `COMPLETED` thì không claim lại được.
3. **DB**: `UNIQUE (transaction_id, entry_type)` + constraint trigger `ledger_assert_balanced` (kiểm tra lúc COMMIT: đủ 2 bút toán, debit = credit = amount, đúng tài khoản nguồn/đích).

> Nếu worker gọi **hệ thống bên ngoài** (provider/ngân hàng) thì 3 lớp trên **không bảo vệ được side-effect đó**. Phải truyền `transaction_id` làm idempotency key cho provider. Xem mục 6.

### 4.4 Poison message làm worker crash liên tục

Có **ba loại lỗi** cần xử lý khác nhau; đây là chỗ `delivery-limit` một mình không đủ:


| Loại lỗi            | Ví dụ                                                      | Xử lý                                                                                                                      | Đích                                         |
| ------------------- | ---------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------- |
| **Vĩnh viễn**       | JSON hỏng, thiếu field, vượt 64KB, giao dịch không tồn tại | `basic.reject(requeue=false)` ngay lần đầu                                                                                 | `payment.dlq`                                |
| **Tạm thời**        | DB mất kết nối, lease đang bận, provider chậm              | Publish sang `payment.retry` (TTL 10s, header `x-retry-count + 1`), ACK bản gốc. Quá 5 lần thì reject                      | quay lại `payment.process`, hết lượt thì DLQ |
| **Làm chết worker** | Bug gây panic, OOM                                         | Worker chết trước khi ACK, broker giao lại, `x-delivery-count` tăng. Vượt `delivery-limit = 3` thì RabbitMQ tự dead-letter | `payment.dlq`                                |


```mermaid
flowchart TD
    M(["Nhận bản tin từ payment.process"]) --> V{"Parse + validate schema<br/>kích thước tối đa 64KB?"}
    V -- "Sai" --> REJ["basic.reject requeue=false<br/>lỗi vĩnh viễn"]
    V -- "Đúng" --> CL["Claim lease trong DB"]
    CL --> R{"Kết quả claim"}
    R -- "Claim được" --> PR["Xử lý và commit sổ cái"]
    R -- "Đã COMPLETED hoặc FAILED" --> ACK1["ACK, bỏ bản tin trùng"]
    R -- "Lease còn hạn, worker khác đang làm" --> RT{"x-retry-count nhỏ hơn 5?"}
    R -- "Không tìm thấy giao dịch" --> REJ
    PR -- "Thành công" --> ACK2["ACK"]
    PR -- "Lỗi nghiệp vụ, ví dụ không đủ tiền" --> FAIL["Ghi FAILED rồi ACK"]
    PR -- "Lỗi tạm thời: DB, mạng" --> RT
    RT -- "Còn lượt" --> RQ["Publish sang payment.retry, TTL 10s<br/>rồi ACK bản gốc"]
    RT -- "Hết lượt" --> REJ
    PR -- "Crash, OOMKill, không kịp ACK" --> RD["Broker giao lại<br/>x-delivery-count tăng"]
    RD --> LIM{"Vượt delivery-limit 3?"}
    LIM -- "Chưa" --> M
    LIM -- "Rồi" --> DLX
    REJ --> DLX["payment.dlx → payment.dlq"]
    DLX --> H["DLQ Handler: lưu dead_letter_messages,<br/>giao dịch → DEAD_LETTERED, bắn cảnh báo"]
```

**Topology RabbitMQ**


| Thành phần         | Loại         | Tham số chính                                                                                                 |
| ------------------ | ------------ | ------------------------------------------------------------------------------------------------------------- |
| `payment.exchange` | direct       | durable                                                                                                       |
| `payment.process`  | quorum queue | `x-delivery-limit=3`, `x-dead-letter-exchange=payment.dlx`, `x-dead-letter-routing-key=dead`                  |
| `payment.retry`    | queue        | `x-message-ttl=10000`, `x-dead-letter-exchange=payment.exchange`, `x-dead-letter-routing-key=payment.process` |
| `payment.dlx`      | direct       | durable                                                                                                       |
| `payment.dlq`      | quorum queue | bind `payment.dlx` với key `dead`, không có consumer xử lý nghiệp vụ, chỉ DLQ Handler                         |


- Cân nhắc `x-dead-letter-strategy=at-least-once` (kèm `x-overflow=reject-publish`) trên `payment.process` để việc chuyển sang DLQ không bị mất khi DLX tạm thời không route được. Kiểm tra tài liệu của phiên bản RabbitMQ bạn dùng.
- `delivery-limit` chỉ đếm số lần **giao lại cùng một bản tin**. Bản tin được publish lại qua `payment.retry` là bản tin mới, nên cần header `x-retry-count` riêng để chặn vòng lặp vô hạn.
- Consumer: `manual ack`, `prefetch` nhỏ (ví dụ 10), validate schema và kích thước **trước khi** làm bất kỳ việc nào khác.

**DLQ Handler** lưu bằng chứng và cập nhật trạng thái (chỉ đụng giao dịch khi không ai đang xử lý hợp lệ; nếu bản tin vào DLQ quá nhanh trước khi lease cũ hết hạn, handler tạm NACK/delay cho tới khi `lease_expires_at < now()` rồi mới chốt `DEAD_LETTERED` và tăng `fencing_token`):

```sql
BEGIN;
SET LOCAL app.actor = 'dlq-handler';

INSERT INTO dead_letter_messages (message_id, transaction_id, reason, delivery_count, payload, headers)
VALUES ($msg_id,$tx_or_null, $reason,$delivery_count, $raw_bytes,$headers_json);

UPDATE transactions
SET status = 'DEAD_LETTERED', failure_code = 'DEAD_LETTERED', failure_message = $reason,
    lease_owner = NULL, lease_expires_at = NULL, fencing_token = fencing_token + 1
WHERE id = $tx
  AND (status = 'PENDING' OR (status = 'PROCESSING' AND lease_expires_at < now()));
COMMIT;
-- rồi bắn cảnh báo (Alertmanager / Slack / PagerDuty)
```

**Redrive** (sau khi sửa lỗi), đi qua outbox để giữ tính nhất quán:

```sql
BEGIN;
SET LOCAL app.actor = 'sre-on-call';
UPDATE transactions SET status = 'PENDING', failure_code = NULL, failure_message = NULL
WHERE id = $tx AND status = 'DEAD_LETTERED';
INSERT INTO outbox_events (aggregate_id, event_type, routing_key, payload)
VALUES ($tx, 'payment.requested', 'payment.process', '{"reason":"redrive"}');
UPDATE dead_letter_messages
SET status = 'REDRIVEN', resolved_at = now(), resolved_by = $who WHERE id =$dlq_id;
COMMIT;
```

## 5. Reaper / Reconciler — lưới an toàn ở tầng DB

Queue có thể mất bản tin (sự cố broker, lỡ purge, bug). Reaper đảm bảo **mọi giao dịch chưa kết thúc rồi cũng được xử lý**, không phụ thuộc vào queue:


| Quét cái gì                      | Điều kiện                                                 | Hành động                                                                              |
| -------------------------------- | --------------------------------------------------------- | -------------------------------------------------------------------------------------- |
| `PROCESSING` bị bỏ rơi           | `lease_expires_at < now() - 10s` và chưa có event gần đây | Tạo lại `payment.requested` trong outbox                                               |
| `PENDING` quá lâu                | `created_at < now() - 5 phút` và chưa có event gần đây    | Tạo lại `payment.requested` trong outbox                                               |
| `UNKNOWN`                        | mọi dòng                                                  | Hỏi provider theo `provider_request_id`, rồi chuyển `COMPLETED` / `FAILED` / `PENDING` |
| `DEAD_LETTERED` / quá hạn tối đa | tuỳ ngưỡng                                                | Chỉ cảnh báo, không tự xử lý                                                           |


```sql
INSERT INTO outbox_events (aggregate_id, event_type, routing_key, payload)
SELECT t.id, 'payment.requested', 'payment.process',
       jsonb_build_object('transaction_id', t.id, 'reason', 'reaper')
FROM transactions t
WHERE ((t.status = 'PROCESSING' AND t.lease_expires_at < now() - interval '10 seconds')
    OR (t.status = 'PENDING'    AND t.updated_at       < now() - interval '5 minutes'))
  AND NOT EXISTS (SELECT 1 FROM outbox_events o
                   WHERE o.aggregate_id = t.id
                     AND (o.published_at IS NULL OR o.published_at > now() - interval '5 minutes'))
ORDER BY t.created_at
LIMIT 100
FOR UPDATE OF t SKIP LOCKED;
```

Mệnh đề `NOT EXISTS` ngăn Reaper "bơm" thêm bản tin khi hệ thống chỉ đang backlog bình thường. Event trùng nếu có vẫn an toàn nhờ worker idempotent.Mệnh đề `NOT EXISTS` ngăn Reaper "bơm" thêm bản tin khi hệ thống chỉ đang backlog bình thường, và dùng `t.updated_at` để không kích hoạt nhầm trên giao dịch vừa được redrive. Event trùng nếu có vẫn an toàn nhờ worker idempotent.

## 6. Mở rộng: gọi provider bên ngoài & trạng thái `UNKNOWN`

Trong dự án này, bước gọi cổng thanh toán/ngân hàng bên ngoài được giả lập bằng một **mock adapter ngay bên trong** `payment-worker` (điều khiển qua biến môi trường `CHAOS_PROVIDER_TIMEOUT=true`, không phát sinh thêm container rời) để kiểm chứng tình huống "trừ tiền hay chưa" không xác định được:

```mermaid
sequenceDiagram
    participant W as Worker
    participant DB as PostgreSQL
    participant P as Provider
    participant R as Reconciler

    W->>DB: INSERT provider_attempts SENT, fencing_token F
    W->>P: charge, Idempotency-Key = transaction_id, timeout 5s
    alt Provider trả lời thành công
        P-->>W: 200 OK
        W->>DB: attempt SUCCEEDED, rồi commit sổ cái như mục 4.3
    else Provider từ chối rõ ràng
        P-->>W: declined
        W->>DB: attempt DECLINED, giao dịch FAILED
    else Timeout, không biết kết quả
        P--xW: không phản hồi
        W->>DB: attempt TIMEOUT, giao dịch UNKNOWN, rồi ACK
        R->>P: truy vấn theo provider_request_id
        P-->>R: trạng thái thật
        R->>DB: chuyển COMPLETED, FAILED hoặc PENDING
    end
```

- `provider_request_id = transaction_id` để provider tự khử trùng lặp khi retry hoặc khi zombie worker gọi lại.
- **Không bao giờ coi timeout là thất bại.** Timeout là `UNKNOWN`, chỉ đối soát ([`reconciler.py`](http://reconciler.py)) mới kết luận.
- Kiểm tra số dư và khóa tài khoản **trước** khi gọi provider để tránh trường hợp provider đã trừ tiền thật nhưng ví nội bộ không đủ số dư.

## 7. Schema

```mermaid
erDiagram
    accounts ||--o{ transactions : "source và destination"
    accounts ||--o{ ledger_entries : "bút toán"
    transactions ||--o{ ledger_entries : "2 bút toán khi COMPLETED"
    transactions ||--o{ outbox_events : "phát sự kiện"
    transactions ||--o{ transaction_events : "lịch sử trạng thái"
    transactions ||--o{ dead_letter_messages : "bản tin chết"
    transactions ||--o{ provider_attempts : "gọi provider"

    accounts {
        uuid id PK
        text kind
        char currency
        bigint balance_minor
        boolean allow_negative
        text status
    }
    transactions {
        uuid id PK
        text client_id
        text idempotency_key
        char request_hash
        uuid source_account_id FK
        uuid destination_account_id FK
        bigint amount_minor
        text status
        text lease_owner
        timestamptz lease_expires_at
        bigint fencing_token
    }
    ledger_entries {
        bigint id PK
        uuid transaction_id FK
        text entry_type
        uuid account_id FK
        bigint amount_minor
        bigint balance_after
    }
    outbox_events {
        uuid id PK
        uuid aggregate_id FK
        text event_type
        jsonb payload
        timestamptz published_at
        timestamptz next_attempt_at
    }
    dead_letter_messages {
        bigint id PK
        uuid transaction_id FK
        text reason
        bytea payload
        text status
    }
```


| Bảng                   | Vai trò                                       | Chốt chặn ở DB                                                                                                                                                    |
| ---------------------- | --------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `accounts`             | Tài khoản + số dư **cache**                   | `CHECK (allow_negative OR balance_minor >= 0)`; `UNIQUE (id, currency)` để FK tổng hợp ép cùng loại tiền                                                          |
| `transactions`         | Idempotency + state machine + lease + fencing | `UNIQUE (client_id, idempotency_key)`; `CHECK` trạng thái/lease/finished; trigger `transactions_guard` (chuyển trạng thái hợp lệ, field bất biến, token chỉ tăng) |
| `transaction_events`   | Lịch sử trạng thái, kể cả lần thu hồi lease   | Append-only; tự ghi bằng trigger `transactions_audit`                                                                                                             |
| `ledger_entries`       | Sổ cái double-entry                           | `UNIQUE (transaction_id, entry_type)`; append-only (UPDATE/DELETE/TRUNCATE bị chặn); constraint trigger kiểm tra cân bằng lúc COMMIT                              |
| `outbox_events`        | Transactional Outbox                          | Partial index chưa publish; payload tối đa 64KB                                                                                                                   |
| `dead_letter_messages` | Lưu bằng chứng + quản lý redrive              | `CHECK` trạng thái `OPEN` ⇔ chưa có `resolved_at`                                                                                                                 |
| `provider_attempts`    | (Mở rộng) Nhật ký gọi provider                | `UNIQUE (transaction_id, fencing_token)`                                                                                                                          |


**Một số quyết định đáng nói khi bảo vệ thiết kế**

- **Outbox là bảng riêng, không phải cột trong `transactions`**: một giao dịch có thể phát nhiều event (requested, completed, redrive, reaper) và bảng giao dịch không bị phình/tranh chấp bởi việc poll.
- **`UNIQUE (client_id, idempotency_key)` thay vì chỉ `idempotency_key`**: tránh khách này vô tình/cố ý chiếm key của khách kia.
- **Số dư là cache, sổ cái là sự thật**: `balance_minor` luôn cập nhật cùng transaction với `ledger_entries`; view `v_account_balance_mismatch` phát hiện lệch.
- **Mô hình hai chân (1 DEBIT + 1 CREDIT)** đúng với ràng buộc `UNIQUE (transaction_id, entry_type)`. Muốn hỗ trợ phí/nhiều chân thì thay bằng `UNIQUE (transaction_id, leg_no)` và kiểm tra tổng debit = tổng credit.
- **Hoàn tiền (refund) là giao dịch mới** đi ngược chiều, tham chiếu giao dịch gốc, không bao giờ sửa/xoá sổ cái.

## 8. Bất biến cần luôn đúng (và cách kiểm tra)


| #   | Bất biến                                            | Kiểm tra                                                                                                          |
| --- | --------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------- |
| 1   | Số dư cache = Σ CREDIT − Σ DEBIT của từng tài khoản | `SELECT * FROM v_account_balance_mismatch;` → rỗng                                                                |
| 2   | Tổng số dư toàn hệ thống = 0                        | `SELECT sum(balance_minor) FROM accounts;` → 0                                                                    |
| 3   | `COMPLETED` ⇔ có đúng 2 bút toán                    | `SELECT * FROM v_ledger_orphans;` → rỗng                                                                          |
| 4   | Không giao dịch nào kẹt quá ngưỡng                  | `SELECT * FROM v_stuck_transactions;` → rỗng sau khi hệ thống ổn định                                             |
| 5   | Không outbox nào chưa publish quá lâu               | `ELECT count(*) FROM outbox_events WHERE published_at IS NULL AND created_at < now() - interval '5 minutes';` → 0 |


Các truy vấn này được export thành **Prometheus metrics** (trong `deploy/observability/`) và cấu hình `PrometheusRule` bắn cảnh báo ngay lập tức nếu #1, #2 hoặc #3 khác 0.

## 9. Tham số khuyến nghị


| Tham số            | Giá trị gợi ý         | Ghi chú                                                              |
| ------------------ | --------------------- | -------------------------------------------------------------------- |
| Lease              | 30s                   | Phải lớn hơn p99 thời gian xử lý nhiều lần, hoặc dựa vào heartbeat   |
| Heartbeat          | 10s (= lease / 3)     | Mất 1–2 nhịp vẫn chưa bị cướp lease                                  |
| Outbox poll        | 500ms–1s, batch 100   | Quyết định độ trễ phát bản tin trong trường hợp bình thường          |
| Outbox backoff     | 2^n giây, tối đa 60s  | Theo `publish_attempts`                                              |
| `delivery-limit`   | 3                     | Chỉ cho lỗi "làm chết worker"                                        |
| Retry              | TTL 10s, tối đa 5 lần | Phải lớn hơn thời gian chờ lease bận                                 |
| Kích thước bản tin | ≤ 64KB                | Ép ở CHECK outbox và ở consumer                                      |
| Reaper             | chạy mỗi 30s          | Ngưỡng `PENDING` 5 phút (`updated_at`), `PROCESSING` hết lease + 10s |
| Consumer prefetch  | 10                    | Prefetch lớn làm bản tin chờ lâu trong bộ nhớ worker                 |


## 10. Giới hạn đã biết & đánh đổi

- **Không có exactly-once thật.** Hệ thống là at-least-once + idempotent. Đây là lựa chọn có chủ đích.
- **Polling thay vì CDC (Debezium).** Đơn giản, dễ demo, nhưng thêm độ trễ ~poll interval và tải đọc lên DB. CDC là hướng nâng cấp khi lưu lượng lớn (xem `docs/adr/`).
- **Key idempotency không có TTL** vì nằm trên bảng giao dịch. Muốn TTL thì tách bảng `idempotency_keys` (kèm `response_snapshot`) và dọn định kỳ.
- **Thứ tự bản tin không được đảm bảo**, nên toàn bộ quyết định dựa vào trạng thái trong DB, không dựa vào thứ tự đến.
- **Một DB duy nhất cho sổ cái.** Chia shard/đa vùng sẽ cần thiết kế khác (saga, 2PC, hoặc ledger chuyên dụng).
- **Hot account** (ví merchant nhận rất nhiều giao dịch) bị tuần tự hoá bởi `FOR UPDATE`. Nếu cần thì sharding số dư thành nhiều sub-account.
- **Reaper có thể tạo event trùng** khi hệ thống đang rất chậm; chấp nhận được vì worker idempotent, nhưng cần ngưỡng hợp lý.

## 11. Chaos test tương ứng (gợi ý)


| #        | Kịch bản           | Cách gây lỗi                                                                           | Khẳng định                                                                                   |
| -------- | ------------------ | -------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------- |
| 1        | Retry khi mất mạng | Gửi 20 request song song cùng key, thêm 1 request cùng key khác body                   | Đúng 1 giao dịch, 1 cặp bút toán; 19 replay cùng `transaction_id`; 1 lần `422`               |
| 2        | RabbitMQ sập       | `docker stop rabbitmq`, tạo 100 giao dịch, bật lại                                     | Cả 100 giao dịch `COMPLETED`; không còn outbox `published_at IS NULL`                        |
| 3a       | Worker bị giết     | `kill -9` worker giữa lúc xử lý (thêm sleep có điều khiển)                             | `COMPLETED` đúng 1 lần; `transaction_events` ghi lần claim thứ 2                             |
| 3b       | Zombie worker      | `kill -STOP` worker A hơn 30s rồi `kill -CONT`                                         | A bị từ chối bởi fencing; số dư đúng                                                         |
| 4        | Poison message     | Publish JSON hỏng, bản tin thiếu field, bản tin cố tình gây panic                      | ≤ 3 lần giao; vào `payment.dlq`; `dead_letter_messages` có dòng `OPEN`; queue chính vẫn chạy |
| 5        | Provider timeout   | Bật `CHAOS_PROVIDER_TIMEOUT=true` (mock provider ngủ/timeout)                          | Giao dịch `UNKNOWN`, sau đối soát về trạng thái đúng, provider chỉ ghi nhận 1 lần            |
| Mọi test | Bất biến           | Chạy `chaos-tests/scenarios/assert_[invariants.sh](http://invariants.sh)` sau mỗi test | Tất cả rỗng / bằng 0                                                                         |


## 12. Chạy thử schema

```bash
docker run -d --name pg -e POSTGRES_PASSWORD=pw -p 5432:5432 postgres:16-alpine
psql "postgresql://postgres:pw@localhost:5432/postgres" -v ON_ERROR_STOP=1 -f db/migrations/001_init.sql
psql "postgresql://postgres:pw@localhost:5432/postgres" -f db/tests/smoke_test.sql
```

`smoke_test.sql` in ra các dòng `EXPECTED OK` / `EXPECTED ERROR`; mọi dòng `EXPECTED ERROR` phải thật sự báo lỗi đúng ràng buộc.
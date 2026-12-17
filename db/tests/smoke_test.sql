-- =====================================================================
-- Smoke test: chạy sau 001_init.sql trên DB trống
--   psql -v ON_ERROR_STOP=0 -f db/tests/smoke_test.sql
-- Các dòng "EXPECTED ERROR" PHẢI báo lỗi; các dòng "EXPECTED OK" phải chạy được.
-- =====================================================================
\set ON_ERROR_STOP off
\pset pager off

\echo '--- Seed: 1 tài khoản SYSTEM, 1 khách, 1 merchant'
INSERT INTO accounts (id, owner_ref, kind, currency, allow_negative) VALUES
  ('00000000-0000-0000-0000-00000000000f', 'funding',  'SYSTEM',   'VND', true),
  ('00000000-0000-0000-0000-0000000000a1', 'alice',    'CUSTOMER', 'VND', false),
  ('00000000-0000-0000-0000-0000000000b1', 'shop-b',   'MERCHANT', 'VND', false),
  ('00000000-0000-0000-0000-0000000000c1', 'usd-user', 'CUSTOMER', 'USD', false);

-- ---------------------------------------------------------------------
-- Gán actor cho các bước đầu (T1/T2) để sự kiện tạo giao dịch không bị
-- ghi thành 'unknown' (fallback của transactions_audit khi thiếu app.actor);
-- các bước sau tự SET lại worker-A/worker-B như cũ.
SET app.actor = 'smoke-seed';

\echo '--- [T1] Idempotency: tạo giao dịch + outbox trong 1 câu lệnh (EXPECTED OK: 1 outbox row)'
WITH ins AS (
  INSERT INTO transactions (client_id, idempotency_key, request_hash,
                            source_account_id, destination_account_id, amount_minor, currency)
  VALUES ('shop-b', 'key-0000-0001', repeat('a', 64),
          '00000000-0000-0000-0000-00000000000f', '00000000-0000-0000-0000-0000000000a1',
          500000, 'VND')
  ON CONFLICT (client_id, idempotency_key) DO NOTHING
  RETURNING id
)
INSERT INTO outbox_events (aggregate_id, event_type, routing_key, payload)
SELECT id, 'payment.requested', 'payment.process', jsonb_build_object('transaction_id', id, 'v', 1) FROM ins;

\echo '--- [T1] Gửi lại cùng key (EXPECTED OK: INSERT 0 0, KHÔNG thêm outbox)'
WITH ins AS (
  INSERT INTO transactions (client_id, idempotency_key, request_hash,
                            source_account_id, destination_account_id, amount_minor, currency)
  VALUES ('shop-b', 'key-0000-0001', repeat('a', 64),
          '00000000-0000-0000-0000-00000000000f', '00000000-0000-0000-0000-0000000000a1',
          500000, 'VND')
  ON CONFLICT (client_id, idempotency_key) DO NOTHING
  RETURNING id
)
INSERT INTO outbox_events (aggregate_id, event_type, routing_key, payload)
SELECT id, 'payment.requested', 'payment.process', jsonb_build_object('transaction_id', id) FROM ins;
SELECT count(*) AS transactions, (SELECT count(*) FROM outbox_events) AS outbox FROM transactions;

-- ---------------------------------------------------------------------
\echo '--- [T2] Outbox poll bằng SKIP LOCKED (EXPECTED OK: 1 dòng)'
SELECT id, routing_key FROM outbox_events
WHERE published_at IS NULL AND next_attempt_at <= now()
ORDER BY created_at LIMIT 100 FOR UPDATE SKIP LOCKED;
UPDATE outbox_events SET published_at = now(), publish_attempts = publish_attempts + 1;

-- ---------------------------------------------------------------------
\echo '--- [T3] Worker A claim (EXPECTED OK: fencing_token = 1)'
SET app.actor = 'worker-A';
UPDATE transactions
SET status = 'PROCESSING', lease_owner = 'worker-A',
    lease_expires_at = now() + interval '30 seconds',
    fencing_token = fencing_token + 1, attempt_count = attempt_count + 1
WHERE client_id = 'shop-b' AND idempotency_key = 'key-0000-0001'
  AND (status = 'PENDING' OR (status = 'PROCESSING' AND lease_expires_at < now()))
RETURNING id, status, fencing_token;

\echo '--- [T3] Worker B claim khi lease còn hạn (EXPECTED OK: UPDATE 0)'
SET app.actor = 'worker-B';
UPDATE transactions
SET status = 'PROCESSING', lease_owner = 'worker-B',
    lease_expires_at = now() + interval '30 seconds',
    fencing_token = fencing_token + 1, attempt_count = attempt_count + 1
WHERE client_id = 'shop-b' AND idempotency_key = 'key-0000-0001'
  AND (status = 'PENDING' OR (status = 'PROCESSING' AND lease_expires_at < now()));

\echo '--- [T3] Giả lập A treo > 30s: lease hết hạn, B claim lại (EXPECTED OK: fencing_token = 2)'
UPDATE transactions SET lease_expires_at = now() - interval '1 second'
WHERE idempotency_key = 'key-0000-0001';
UPDATE transactions
SET status = 'PROCESSING', lease_owner = 'worker-B',
    lease_expires_at = now() + interval '30 seconds',
    fencing_token = fencing_token + 1, attempt_count = attempt_count + 1
WHERE client_id = 'shop-b' AND idempotency_key = 'key-0000-0001'
  AND (status = 'PENDING' OR (status = 'PROCESSING' AND lease_expires_at < now()))
RETURNING id, status, fencing_token;

\echo '--- [T3] Zombie A (token=1) cố commit (EXPECTED OK: 0 row => A phải ROLLBACK, không ghi gì)'
BEGIN;
SELECT id FROM transactions
WHERE idempotency_key = 'key-0000-0001' AND status = 'PROCESSING' AND fencing_token = 1 FOR UPDATE;
ROLLBACK;

\echo '--- [T3] B (token=2) commit ledger đúng quy trình (EXPECTED OK)'
BEGIN;
SET LOCAL app.actor = 'worker-B';
SELECT id FROM transactions
WHERE idempotency_key = 'key-0000-0001' AND status = 'PROCESSING' AND fencing_token = 2 FOR UPDATE;
SELECT id FROM accounts
WHERE id IN ('00000000-0000-0000-0000-00000000000f','00000000-0000-0000-0000-0000000000a1')
ORDER BY id FOR UPDATE;
UPDATE accounts SET balance_minor = balance_minor - 500000, version = version + 1
WHERE id = '00000000-0000-0000-0000-00000000000f' AND status = 'ACTIVE'
  AND (allow_negative OR balance_minor >= 500000) RETURNING balance_minor AS src_after;
UPDATE accounts SET balance_minor = balance_minor + 500000, version = version + 1
WHERE id = '00000000-0000-0000-0000-0000000000a1' AND status = 'ACTIVE' RETURNING balance_minor AS dst_after;
INSERT INTO ledger_entries (transaction_id, entry_type, account_id, currency, amount_minor, balance_after)
SELECT id, 'DEBIT',  source_account_id,      currency, amount_minor, -500000 FROM transactions WHERE idempotency_key = 'key-0000-0001'
UNION ALL
SELECT id, 'CREDIT', destination_account_id, currency, amount_minor,  500000 FROM transactions WHERE idempotency_key = 'key-0000-0001';
UPDATE transactions SET status = 'COMPLETED', lease_owner = NULL, lease_expires_at = NULL, finished_at = now()
WHERE idempotency_key = 'key-0000-0001' AND fencing_token = 2;
COMMIT;

\echo '--- [T3] Ghi sổ cái lần 2 cho cùng giao dịch (EXPECTED ERROR: uq_ledger_tx_entry_type)'
INSERT INTO ledger_entries (transaction_id, entry_type, account_id, currency, amount_minor, balance_after)
SELECT id, 'DEBIT', source_account_id, currency, amount_minor, 0 FROM transactions WHERE idempotency_key = 'key-0000-0001';

\echo '--- [Ledger] Append-only (EXPECTED ERROR x3)'
UPDATE ledger_entries SET amount_minor = 1;
DELETE FROM ledger_entries;
TRUNCATE ledger_entries;

\echo '--- [Ledger] Chuyển COMPLETED -> PROCESSING (EXPECTED ERROR: illegal status transition)'
UPDATE transactions SET status = 'PROCESSING', lease_owner = 'x', lease_expires_at = now() WHERE idempotency_key = 'key-0000-0001';

\echo '--- [Ledger] Sửa số tiền giao dịch (EXPECTED ERROR: business fields are immutable)'
UPDATE transactions SET amount_minor = 1 WHERE idempotency_key = 'key-0000-0001';

\echo '--- [Ledger] Khách khác loại tiền (EXPECTED ERROR: fk_tx_destination)'
INSERT INTO transactions (client_id, idempotency_key, request_hash, source_account_id, destination_account_id, amount_minor, currency)
VALUES ('shop-b', 'key-0000-0002', repeat('b', 64),
        '00000000-0000-0000-0000-0000000000a1', '00000000-0000-0000-0000-0000000000c1', 1000, 'VND');

\echo '--- [Ledger] Ghi sổ cái nhưng giao dịch chưa COMPLETED (EXPECTED ERROR lúc COMMIT: deferred trigger)'
INSERT INTO transactions (id, client_id, idempotency_key, request_hash, source_account_id, destination_account_id, amount_minor, currency)
VALUES ('11111111-1111-1111-1111-111111111111', 'shop-b', 'key-0000-0003', repeat('c', 64),
        '00000000-0000-0000-0000-0000000000a1', '00000000-0000-0000-0000-0000000000b1', 1000, 'VND');
BEGIN;
INSERT INTO ledger_entries (transaction_id, entry_type, account_id, currency, amount_minor, balance_after) VALUES
 ('11111111-1111-1111-1111-111111111111','DEBIT', '00000000-0000-0000-0000-0000000000a1','VND',1000,0),
 ('11111111-1111-1111-1111-111111111111','CREDIT','00000000-0000-0000-0000-0000000000b1','VND',1000,0);
COMMIT;

\echo '--- [Ledger] Đánh dấu COMPLETED nhưng thiếu bút toán sổ cái (EXPECTED ERROR lúc COMMIT: trg_transactions_completed_ledger)'
BEGIN;
UPDATE transactions SET status = 'PROCESSING', lease_owner = 'w-bad', lease_expires_at = now() + interval '30s', fencing_token = fencing_token + 1
WHERE id = '11111111-1111-1111-1111-111111111111';
UPDATE transactions SET status = 'COMPLETED', lease_owner = NULL, lease_expires_at = NULL, finished_at = now()
WHERE id = '11111111-1111-1111-1111-111111111111';
COMMIT;

\echo '--- [Double-spend] alice có 500000, trừ 600000 (EXPECTED: UPDATE 0 => nhánh FAILED INSUFFICIENT_FUNDS)'
UPDATE accounts SET balance_minor = balance_minor - 600000
WHERE id = '00000000-0000-0000-0000-0000000000a1' AND (allow_negative OR balance_minor >= 600000);
\echo '--- [Double-spend] Bỏ qua điều kiện, DB vẫn chặn (EXPECTED ERROR: ck_accounts_non_negative)'
UPDATE accounts SET balance_minor = balance_minor - 600000 WHERE id = '00000000-0000-0000-0000-0000000000a1';

-- ---------------------------------------------------------------------
-- AUD-P1-17: trg_transactions_updated_at (BEFORE UPDATE) ghi lại
-- updated_at = now() trên MỌI UPDATE, nên câu backdate cũ luôn bị ghi
-- đè -> reaper INSERT 0 0 trong khi bước này vẫn được dán nhãn EXPECTED
-- OK. Tắt trigger trong lúc dọn data, bật lại ngay sau đó.
\echo '--- [T4] Reaper: giao dịch key-0000-0003 PENDING quá hạn, đã có outbox đã publish cũ (EXPECTED OK: sinh 1 event)'
ALTER TABLE transactions DISABLE TRIGGER trg_transactions_updated_at;
UPDATE transactions SET updated_at = now() - interval '10 minutes' WHERE id = '11111111-1111-1111-1111-111111111111';
ALTER TABLE transactions ENABLE TRIGGER trg_transactions_updated_at;
INSERT INTO outbox_events (aggregate_id, event_type, routing_key, payload)
SELECT t.id, 'payment.requested', 'payment.process', jsonb_build_object('transaction_id', t.id, 'reason', 'reaper')
FROM transactions t
WHERE ((t.status = 'PROCESSING' AND t.lease_expires_at < now() - interval '10 seconds')
    OR (t.status = 'PENDING'    AND t.updated_at       < now() - interval '5 minutes'))
  AND NOT EXISTS (SELECT 1 FROM outbox_events o
                   WHERE o.aggregate_id = t.id
                     AND (o.published_at IS NULL OR o.published_at > now() - interval '5 minutes'))
ORDER BY t.created_at LIMIT 100
FOR UPDATE OF t SKIP LOCKED;

-- Đúng 1 dòng phải được sinh; checker (Makefile + CI) đọc marker này.
SELECT format('REAPER INSERTED: %s', count(*)) AS reaper_check
FROM outbox_events
WHERE aggregate_id = '11111111-1111-1111-1111-111111111111'
  AND event_type = 'payment.requested'
  AND payload ->> 'reason' = 'reaper' \gset
\echo :reaper_check

\echo '--- [T4] DLQ handler đánh dấu DEAD_LETTERED + tăng fencing_token + lưu bản tin (EXPECTED OK)'
BEGIN;
SET LOCAL app.actor = 'dlq-handler';
INSERT INTO dead_letter_messages (message_id, transaction_id, reason, delivery_count, payload, headers)
VALUES ('m-1', '11111111-1111-1111-1111-111111111111', 'delivery_limit', 4, '\x7b22747822'::bytea, '{"x-death":[]}');
UPDATE transactions
SET status = 'DEAD_LETTERED', failure_code = 'DEAD_LETTERED', failure_message = 'delivery_limit',
    lease_owner = NULL, lease_expires_at = NULL, fencing_token = fencing_token + 1
WHERE id = '11111111-1111-1111-1111-111111111111'
  AND (status = 'PENDING' OR (status = 'PROCESSING' AND lease_expires_at < now()));
COMMIT;

\echo '--- [T4] Redrive: DEAD_LETTERED -> PENDING + outbox + đóng bản ghi DLQ (EXPECTED OK)'
BEGIN;
SET LOCAL app.actor = 'sre-on-call';
UPDATE transactions SET status = 'PENDING', failure_code = NULL, failure_message = NULL
WHERE id = '11111111-1111-1111-1111-111111111111' AND status = 'DEAD_LETTERED';
INSERT INTO outbox_events (aggregate_id, event_type, routing_key, payload)
VALUES ('11111111-1111-1111-1111-111111111111', 'payment.requested', 'payment.process', '{"reason":"redrive"}');
UPDATE dead_letter_messages SET status = 'REDRIVEN', resolved_at = now(), resolved_by = 'sre-on-call' WHERE id = 1;
COMMIT;

-- ---------------------------------------------------------------------
\echo '--- [Invariants] 3 view dưới đây PHẢI rỗng (EXPECTED: 0 rows mỗi view)'
SELECT * FROM v_account_balance_mismatch;
SELECT * FROM v_ledger_orphans;
\echo '--- Tổng số dư toàn hệ thống PHẢI = 0'
SELECT sum(balance_minor) AS total_balance FROM accounts;

\echo '--- Lịch sử trạng thái giao dịch key-0000-0001 (kể cả lần thu hồi lease)'
SELECT e.id, e.from_status, e.to_status, e.actor, e.fencing_token
FROM transaction_events e JOIN transactions t ON t.id = e.transaction_id
WHERE t.idempotency_key = 'key-0000-0001' ORDER BY e.id;
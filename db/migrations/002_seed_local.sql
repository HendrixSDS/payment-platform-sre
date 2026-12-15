-- =====================================================================
-- Payment Reliability Lab — seed dữ liệu local (chạy sau 001_init.sql)
-- =====================================================================
-- 4 tài khoản cố định cho test local:
--   SYSTEM   00000000-0000-0000-0000-00000000000f  allow_negative, VND
--   CUSTOMER 00000000-0000-0000-0000-0000000000a1  VND, nạp sẵn 10_000_000
--   CUSTOMER 00000000-0000-0000-0000-0000000000a2  VND, số dư 0
--   MERCHANT 00000000-0000-0000-0000-0000000000b1  VND, số dư 0
--
-- Số tiền nạp ban đầu đi qua MỘT giao dịch COMPLETED hợp lệ
-- (SYSTEM --DEBIT--> CUSTOMER a1, đúng 2 bút toán DEBIT/CREDIT, ghi sổ
-- trong cùng transaction DB như worker ở DESIGN.md mục 4.3) nên:
--   * v_account_balance_mismatch rỗng (số dư cache khớp sổ cái)
--   * v_ledger_orphans rỗng          (COMPLETED <=> đúng 2 bút toán)
--   * tổng số dư toàn hệ thống = 0   (SYSTEM -10_000_000, a1 +10_000_000)
--
-- File này idempotent: chạy lại không tạo thêm tài khoản/giao dịch,
-- không nạp tiền lần hai (mọi INSERT đều ON CONFLICT DO NOTHING và
-- khối nạp tiền chỉ chạy khi giao dịch seed chưa tồn tại).
-- =====================================================================

BEGIN;

SET LOCAL app.actor = 'seed-local';

-- ---------------------------------------------------------------------
-- 1. Bốn tài khoản cố định (số dư 0 ở bước này; a1 được nạp ở mục 2)
-- ---------------------------------------------------------------------
INSERT INTO accounts (id, owner_ref, kind, currency, balance_minor, allow_negative) VALUES
  ('00000000-0000-0000-0000-00000000000f', 'funding',    'SYSTEM',   'VND', 0, true),
  ('00000000-0000-0000-0000-0000000000a1', 'alice',      'CUSTOMER', 'VND', 0, false),
  ('00000000-0000-0000-0000-0000000000a2', 'customer-a2', 'CUSTOMER', 'VND', 0, false),
  ('00000000-0000-0000-0000-0000000000b1', 'shop-b',     'MERCHANT', 'VND', 0, false)
ON CONFLICT DO NOTHING;

-- ---------------------------------------------------------------------
-- 2. Nạp 10_000_000 VND vào a1 từ SYSTEM qua 1 giao dịch COMPLETED
--    đi đúng máy trạng thái PENDING -> PROCESSING -> COMPLETED.
--    request_hash = sha256("") (64 ký tự hex hợp lệ cho char(64)).
-- ---------------------------------------------------------------------
DO $$
DECLARE
  v_tx_id       constant uuid := '00000000-0000-0000-0000-0000000000ff';
  v_system_id   constant uuid := '00000000-0000-0000-0000-00000000000f';
  v_alice_id    constant uuid := '00000000-0000-0000-0000-0000000000a1';
  v_amount      constant bigint := 10000000;
  v_token       bigint;
  v_src_after   bigint;
  v_dst_after   bigint;
BEGIN
  -- Idempotent: giao dịch seed đã tồn tại (vd chạy lại file) thì bỏ qua.
  IF EXISTS (SELECT 1 FROM transactions WHERE id = v_tx_id) THEN
    RETURN;
  END IF;

  INSERT INTO transactions (
    id, client_id, idempotency_key, request_hash,
    source_account_id, destination_account_id, amount_minor, currency, status
  ) VALUES (
    v_tx_id, 'seed-local', 'seed-funding-0000001',
    'e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855',
    v_system_id, v_alice_id, v_amount, 'VND', 'PENDING'
  )
  ON CONFLICT DO NOTHING;

  -- Claim lease như worker thật (fencing_token tăng lên 1)
  UPDATE transactions
  SET status = 'PROCESSING',
      lease_owner = 'seed-local',
      lease_expires_at = now() + interval '30 seconds',
      fencing_token = fencing_token + 1,
      attempt_count = attempt_count + 1
  WHERE id = v_tx_id
    AND (status = 'PENDING'
         OR (status = 'PROCESSING' AND lease_expires_at < now()))
  RETURNING fencing_token INTO v_token;

  IF v_token IS NULL THEN
    RAISE EXCEPTION 'seed: could not claim funding transaction %', v_tx_id;
  END IF;

  -- Khóa 2 tài khoản theo thứ tự id (tránh deadlock), trừ SYSTEM rồi cộng a1
  PERFORM id FROM accounts
  WHERE id IN (v_system_id, v_alice_id)
  ORDER BY id
  FOR UPDATE;

  UPDATE accounts
  SET balance_minor = balance_minor - v_amount, version = version + 1
  WHERE id = v_system_id AND status = 'ACTIVE'
    AND (allow_negative OR balance_minor >= v_amount)
  RETURNING balance_minor INTO v_src_after;

  UPDATE accounts
  SET balance_minor = balance_minor + v_amount, version = version + 1
  WHERE id = v_alice_id AND status = 'ACTIVE'
  RETURNING balance_minor INTO v_dst_after;

  IF v_src_after IS NULL OR v_dst_after IS NULL THEN
    RAISE EXCEPTION 'seed: could not move funds for transaction %', v_tx_id;
  END IF;

  -- Đúng 1 DEBIT + 1 CREDIT; trigger ledger_assert_balanced kiểm tra lúc COMMIT
  INSERT INTO ledger_entries (transaction_id, entry_type, account_id, currency, amount_minor, balance_after)
  VALUES
    (v_tx_id, 'DEBIT',  v_system_id, 'VND', v_amount, v_src_after),
    (v_tx_id, 'CREDIT', v_alice_id,  'VND', v_amount, v_dst_after)
  ON CONFLICT (transaction_id, entry_type) DO NOTHING;

  -- Chốt COMPLETED với fencing token đã claim; trigger
  -- trg_transactions_completed_ledger kiểm tra đủ 2 bút toán lúc COMMIT.
  UPDATE transactions
  SET status = 'COMPLETED',
      lease_owner = NULL,
      lease_expires_at = NULL,
      finished_at = now()
  WHERE id = v_tx_id AND fencing_token = v_token;
END $$;

COMMIT;

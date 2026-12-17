-- =====================================================================
-- Payment Reliability Lab — schema khởi tạo (PostgreSQL 13+)
-- =====================================================================
-- Quy ước
--  * Tiền: bigint theo đơn vị nhỏ nhất (VND = đồng, USD = cent). Không dùng float.
--  * Thời gian: timestamptz. MỌI so sánh lease phải dùng now() của DB,
--    KHÔNG dùng đồng hồ của worker (tránh clock skew).
--  * DEBIT  = tiền RA khỏi tài khoản (balance giảm)
--    CREDIT = tiền VÀO tài khoản     (balance tăng)
--    => balance(account) = Σ CREDIT − Σ DEBIT, tổng balance toàn hệ thống luôn = 0
--    (nạp tiền ban đầu = chuyển từ một tài khoản SYSTEM allow_negative = true)
--
-- Idempotency (AUD-P1-13): file này chạy lại được trên database đã tồn tại.
--   CREATE TABLE / CREATE INDEX dùng IF NOT EXISTS, CREATE VIEW dùng
--   CREATE OR REPLACE, mọi CREATE TRIGGER đều có DROP TRIGGER IF EXISTS
--   kèm theo, và các constraint bổ sung cho bảng đã tồn tại nằm trong
--   DO ... IF NOT EXISTS (pg_constraint). Chạy lần 2 không lỗi và không
--   mất dữ liệu.
-- =====================================================================

BEGIN;

-- ---------------------------------------------------------------------
-- Hàm dùng chung
-- ---------------------------------------------------------------------
CREATE OR REPLACE FUNCTION set_updated_at() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
  NEW.updated_at := now();
  RETURN NEW;
END $$;

CREATE OR REPLACE FUNCTION forbid_mutation() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
  RAISE EXCEPTION '% on % is not allowed: table is append-only', TG_OP, TG_TABLE_NAME
    USING ERRCODE = 'integrity_constraint_violation';
END $$;

-- ---------------------------------------------------------------------
-- 1. accounts — số dư là bản CACHE của sổ cái, luôn cập nhật cùng tx với ledger
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS accounts (
  id             uuid        PRIMARY KEY DEFAULT gen_random_uuid(),
  owner_ref      text        NOT NULL,
  kind           text        NOT NULL CHECK (kind IN ('CUSTOMER','MERCHANT','SYSTEM')),
  currency       char(3)     NOT NULL,
  balance_minor  bigint      NOT NULL DEFAULT 0,
  allow_negative boolean     NOT NULL DEFAULT false,
  status         text        NOT NULL DEFAULT 'ACTIVE' CHECK (status IN ('ACTIVE','FROZEN','CLOSED')),
  version        bigint      NOT NULL DEFAULT 0,
  created_at     timestamptz NOT NULL DEFAULT now(),
  updated_at     timestamptz NOT NULL DEFAULT now(),
  -- cho phép FK tổng hợp (id, currency): ép 2 đầu giao dịch cùng loại tiền ngay ở schema
  CONSTRAINT uq_accounts_id_currency UNIQUE (id, currency),
  -- chặn double-spend ở tầng cuối: DB từ chối số dư âm
  CONSTRAINT ck_accounts_non_negative CHECK (allow_negative OR balance_minor >= 0)
);

DROP TRIGGER IF EXISTS trg_accounts_updated_at ON accounts;
CREATE TRIGGER trg_accounts_updated_at
  BEFORE UPDATE ON accounts FOR EACH ROW EXECUTE FUNCTION set_updated_at();

-- ---------------------------------------------------------------------
-- 2. transactions — trung tâm: idempotency + state machine + lease
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS transactions (
  id                     uuid        PRIMARY KEY DEFAULT gen_random_uuid(),

  -- Idempotency (tình huống 1)
  client_id              text        NOT NULL,
  idempotency_key        text        NOT NULL CHECK (char_length(idempotency_key) BETWEEN 8 AND 255),
  request_hash           char(64)    NOT NULL,   -- sha256 của body đã chuẩn hoá

  -- Nghiệp vụ
  source_account_id      uuid        NOT NULL,
  destination_account_id uuid        NOT NULL,
  amount_minor           bigint      NOT NULL CHECK (amount_minor > 0),
  currency               char(3)     NOT NULL,

  -- State machine
  status                 text        NOT NULL DEFAULT 'PENDING'
                         CHECK (status IN ('PENDING','PROCESSING','COMPLETED','FAILED','UNKNOWN','DEAD_LETTERED')),
  failure_code           text,
  failure_message        text,

  -- Lease + fencing (tình huống 3)
  lease_owner            text,
  lease_expires_at       timestamptz,
  fencing_token          bigint      NOT NULL DEFAULT 0,   -- +1 mỗi lần claim / thu hồi
  attempt_count          int         NOT NULL DEFAULT 0,

  provider_reference     text,                             -- mở rộng: mã giao dịch phía provider

  created_at             timestamptz NOT NULL DEFAULT now(),
  updated_at             timestamptz NOT NULL DEFAULT now(),
  finished_at            timestamptz,

  -- Request thứ 2 trở đi với cùng key sẽ va vào ràng buộc này
  CONSTRAINT uq_transactions_idempotency UNIQUE (client_id, idempotency_key),

  CONSTRAINT fk_tx_source FOREIGN KEY (source_account_id, currency)
    REFERENCES accounts (id, currency),
  CONSTRAINT fk_tx_destination FOREIGN KEY (destination_account_id, currency)
    REFERENCES accounts (id, currency),

  CONSTRAINT ck_tx_distinct_accounts CHECK (source_account_id <> destination_account_id),
  CONSTRAINT ck_tx_processing_has_lease
    CHECK (status <> 'PROCESSING' OR (lease_owner IS NOT NULL AND lease_expires_at IS NOT NULL)),
  CONSTRAINT ck_tx_failed_has_code
    CHECK (status <> 'FAILED' OR failure_code IS NOT NULL),
  CONSTRAINT ck_tx_finished_iff_final
    CHECK ((status IN ('COMPLETED','FAILED')) = (finished_at IS NOT NULL))
);

-- Reaper / dashboard chỉ quan tâm giao dịch chưa kết thúc -> partial index nhỏ
CREATE INDEX IF NOT EXISTS idx_tx_active ON transactions (status, updated_at)
  WHERE status IN ('PENDING','PROCESSING','UNKNOWN','DEAD_LETTERED');
CREATE INDEX IF NOT EXISTS idx_tx_lease_expiry ON transactions (lease_expires_at)
  WHERE status = 'PROCESSING';
CREATE INDEX IF NOT EXISTS idx_tx_source_created ON transactions (source_account_id, created_at DESC);

DROP TRIGGER IF EXISTS trg_transactions_updated_at ON transactions;
CREATE TRIGGER trg_transactions_updated_at
  BEFORE UPDATE ON transactions FOR EACH ROW EXECUTE FUNCTION set_updated_at();

-- Bảo vệ: field nghiệp vụ bất biến, chỉ cho phép các chuyển trạng thái hợp lệ
CREATE OR REPLACE FUNCTION transactions_guard() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
  IF NEW.client_id              <> OLD.client_id
  OR NEW.idempotency_key        <> OLD.idempotency_key
  OR NEW.request_hash           <> OLD.request_hash
  OR NEW.source_account_id      <> OLD.source_account_id
  OR NEW.destination_account_id <> OLD.destination_account_id
  OR NEW.amount_minor           <> OLD.amount_minor
  OR NEW.currency               <> OLD.currency THEN
    RAISE EXCEPTION 'transaction %: business fields are immutable', OLD.id
      USING ERRCODE = 'integrity_constraint_violation';
  END IF;

  IF NEW.fencing_token < OLD.fencing_token THEN
    RAISE EXCEPTION 'transaction %: fencing_token must never decrease', OLD.id
      USING ERRCODE = 'check_violation';
  END IF;

  IF NEW.status <> OLD.status AND NOT (
        (OLD.status = 'PENDING'       AND NEW.status IN ('PROCESSING','FAILED','DEAD_LETTERED'))
     OR (OLD.status = 'PROCESSING'    AND NEW.status IN ('COMPLETED','FAILED','UNKNOWN','DEAD_LETTERED'))
     OR (OLD.status = 'UNKNOWN'       AND NEW.status IN ('PENDING','PROCESSING','COMPLETED','FAILED'))
     OR (OLD.status = 'DEAD_LETTERED' AND NEW.status IN ('PENDING','FAILED'))
  ) THEN
    RAISE EXCEPTION 'illegal status transition % -> % (transaction %)', OLD.status, NEW.status, OLD.id
      USING ERRCODE = 'check_violation';
  END IF;

  RETURN NEW;
END $$;

DROP TRIGGER IF EXISTS trg_transactions_guard ON transactions;
CREATE TRIGGER trg_transactions_guard
  BEFORE UPDATE ON transactions FOR EACH ROW EXECUTE FUNCTION transactions_guard();

-- Bảo vệ chiều ngược lại: không cho phép chốt COMPLETED nếu thiếu 2 bút toán cân bằng
CREATE OR REPLACE FUNCTION transactions_assert_completed_ledger() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE
  n     int;
  d_sum bigint;
  c_sum bigint;
BEGIN
  IF NEW.status <> 'COMPLETED' THEN
    RETURN NULL;
  END IF;

  SELECT count(*),
         COALESCE(sum(amount_minor) FILTER (WHERE entry_type = 'DEBIT'),  0),
         COALESCE(sum(amount_minor) FILTER (WHERE entry_type = 'CREDIT'), 0)
    INTO n, d_sum, c_sum
    FROM ledger_entries WHERE transaction_id = NEW.id;

  IF n <> 2 OR d_sum <> c_sum OR d_sum <> NEW.amount_minor THEN
    RAISE EXCEPTION 'transaction % marked COMPLETED without valid balanced ledger entries (entries=%, debit=%, credit=%, amount=%)',
      NEW.id, n, d_sum, c_sum, NEW.amount_minor USING ERRCODE = 'check_violation';
  END IF;

  RETURN NULL;
END $$;

-- AUD-P1-15: trước đây chỉ có AFTER UPDATE, nên INSERT trực tiếp với
-- status='COMPLETED' lọt lưới. Hai trigger (INSERT + UPDATE) dùng chung
-- một hàm; DEFERRABLE INITIALLY DEFERRED để bút toán ghi sau vẫn kịp.
DROP TRIGGER IF EXISTS trg_transactions_completed_ledger ON transactions;
CREATE CONSTRAINT TRIGGER trg_transactions_completed_ledger
  AFTER UPDATE OF status ON transactions
  DEFERRABLE INITIALLY DEFERRED
  FOR EACH ROW EXECUTE FUNCTION transactions_assert_completed_ledger();

DROP TRIGGER IF EXISTS trg_transactions_completed_ledger_insert ON transactions;
CREATE CONSTRAINT TRIGGER trg_transactions_completed_ledger_insert
  AFTER INSERT ON transactions
  DEFERRABLE INITIALLY DEFERRED
  FOR EACH ROW EXECUTE FUNCTION transactions_assert_completed_ledger();

-- ---------------------------------------------------------------------
-- 3. transaction_events — lịch sử trạng thái (append-only), tự ghi bằng trigger
--    App chỉ cần: SET LOCAL app.actor = 'worker-3';  đầu mỗi transaction
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS transaction_events (
  id             bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  transaction_id uuid        NOT NULL REFERENCES transactions (id),
  from_status    text,
  to_status      text        NOT NULL,
  actor          text        NOT NULL,
  fencing_token  bigint,
  created_at     timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_tx_events_tx ON transaction_events (transaction_id, id);

DROP TRIGGER IF EXISTS trg_tx_events_immutable ON transaction_events;
CREATE TRIGGER trg_tx_events_immutable
  BEFORE UPDATE OR DELETE ON transaction_events FOR EACH ROW EXECUTE FUNCTION forbid_mutation();

-- AUD-P1-21: lịch sử trạng thái phải append-only cả với TRUNCATE,
-- giống ledger_entries. (Fixture test tắt trigger này trong lúc dọn dẹp.)
DROP TRIGGER IF EXISTS trg_tx_events_no_truncate ON transaction_events;
CREATE TRIGGER trg_tx_events_no_truncate
  BEFORE TRUNCATE ON transaction_events FOR EACH STATEMENT EXECUTE FUNCTION forbid_mutation();

CREATE OR REPLACE FUNCTION transactions_audit() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE
  v_actor text := COALESCE(NULLIF(current_setting('app.actor', true), ''), 'unknown');
BEGIN
  IF TG_OP = 'INSERT' THEN
    INSERT INTO transaction_events (transaction_id, from_status, to_status, actor, fencing_token)
    VALUES (NEW.id, NULL, NEW.status, v_actor, NEW.fencing_token);
  -- ghi cả trường hợp PROCESSING -> PROCESSING khi lease bị thu hồi (token tăng)
  ELSIF NEW.status IS DISTINCT FROM OLD.status
     OR NEW.fencing_token IS DISTINCT FROM OLD.fencing_token THEN
    INSERT INTO transaction_events (transaction_id, from_status, to_status, actor, fencing_token)
    VALUES (NEW.id, OLD.status, NEW.status, v_actor, NEW.fencing_token);
  END IF;
  RETURN NULL;
END $$;

DROP TRIGGER IF EXISTS trg_transactions_audit ON transactions;
CREATE TRIGGER trg_transactions_audit
  AFTER INSERT OR UPDATE OF status, fencing_token ON transactions
  FOR EACH ROW EXECUTE FUNCTION transactions_audit();

-- ---------------------------------------------------------------------
-- 4. ledger_entries — sổ cái append-only (tình huống 3: chặn ghi 2 lần)
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS ledger_entries (
  id             bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  transaction_id uuid        NOT NULL REFERENCES transactions (id),
  entry_type     text        NOT NULL CHECK (entry_type IN ('DEBIT','CREDIT')),
  account_id     uuid        NOT NULL,
  currency       char(3)     NOT NULL,
  amount_minor   bigint      NOT NULL CHECK (amount_minor > 0),
  balance_after  bigint      NOT NULL,   -- số dư tài khoản ngay sau bút toán, phục vụ audit
  created_at     timestamptz NOT NULL DEFAULT now(),

  -- Mỗi giao dịch có đúng 1 DEBIT và 1 CREDIT: ghi lần 2 sẽ vỡ ràng buộc này
  CONSTRAINT uq_ledger_tx_entry_type UNIQUE (transaction_id, entry_type),
  CONSTRAINT fk_ledger_account FOREIGN KEY (account_id, currency)
    REFERENCES accounts (id, currency)
);
CREATE INDEX IF NOT EXISTS idx_ledger_account ON ledger_entries (account_id, id);

DROP TRIGGER IF EXISTS trg_ledger_immutable ON ledger_entries;
CREATE TRIGGER trg_ledger_immutable
  BEFORE UPDATE OR DELETE ON ledger_entries FOR EACH ROW EXECUTE FUNCTION forbid_mutation();
DROP TRIGGER IF EXISTS trg_ledger_no_truncate ON ledger_entries;
CREATE TRIGGER trg_ledger_no_truncate
  BEFORE TRUNCATE ON ledger_entries FOR EACH STATEMENT EXECUTE FUNCTION forbid_mutation();

-- Kiểm tra lúc COMMIT: giao dịch COMPLETED, đủ 2 bút toán, debit = credit = amount,
-- đúng tài khoản nguồn/đích. Sai một điều kiện là cả transaction bị huỷ.
CREATE OR REPLACE FUNCTION ledger_assert_balanced() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE
  tx      transactions%ROWTYPE;
  n       int;
  d_sum   bigint;
  c_sum   bigint;
BEGIN
  SELECT * INTO tx FROM transactions WHERE id = NEW.transaction_id;

  SELECT count(*),
         COALESCE(sum(amount_minor) FILTER (WHERE entry_type = 'DEBIT'),  0),
         COALESCE(sum(amount_minor) FILTER (WHERE entry_type = 'CREDIT'), 0)
    INTO n, d_sum, c_sum
    FROM ledger_entries WHERE transaction_id = tx.id;

  IF tx.status <> 'COMPLETED' THEN
    RAISE EXCEPTION 'ledger entries exist but transaction % is %', tx.id, tx.status
      USING ERRCODE = 'check_violation';
  END IF;
  IF n <> 2 OR d_sum <> c_sum OR d_sum <> tx.amount_minor THEN
    RAISE EXCEPTION 'ledger not balanced for transaction % (entries=%, debit=%, credit=%, amount=%)',
      tx.id, n, d_sum, c_sum, tx.amount_minor USING ERRCODE = 'check_violation';
  END IF;
  IF NOT EXISTS (SELECT 1 FROM ledger_entries
                  WHERE transaction_id = tx.id AND entry_type = 'DEBIT'
                    AND account_id = tx.source_account_id)
  OR NOT EXISTS (SELECT 1 FROM ledger_entries
                  WHERE transaction_id = tx.id AND entry_type = 'CREDIT'
                    AND account_id = tx.destination_account_id) THEN
    RAISE EXCEPTION 'ledger accounts do not match transaction %', tx.id
      USING ERRCODE = 'check_violation';
  END IF;
  RETURN NULL;
END $$;

DROP TRIGGER IF EXISTS trg_ledger_balanced ON ledger_entries;
CREATE CONSTRAINT TRIGGER trg_ledger_balanced
  AFTER INSERT ON ledger_entries
  DEFERRABLE INITIALLY DEFERRED
  FOR EACH ROW EXECUTE FUNCTION ledger_assert_balanced();

-- ---------------------------------------------------------------------
-- 5. outbox_events — Transactional Outbox (tình huống 2)
--    Ghi CÙNG transaction DB với bảng transactions. id dùng làm AMQP message_id.
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS outbox_events (
  id               uuid        PRIMARY KEY DEFAULT gen_random_uuid(),
  aggregate_id     uuid        NOT NULL REFERENCES transactions (id),
  event_type       text        NOT NULL,            -- payment.requested | payment.completed ...
  routing_key      text        NOT NULL,
  payload          jsonb       NOT NULL,            -- chỉ chứa id + metadata, KHÔNG chứa dữ liệu tiền
  created_at       timestamptz NOT NULL DEFAULT now(),
  published_at     timestamptz,                     -- NULL = chưa đẩy lên RabbitMQ
  publish_attempts int         NOT NULL DEFAULT 0,
  next_attempt_at  timestamptz NOT NULL DEFAULT now(),
  last_error       text,
  CONSTRAINT ck_outbox_payload_size CHECK (octet_length(payload::text) <= 65536)
);

-- Sweeper poll: index partial chỉ chứa dòng chưa publish => luôn nhỏ
CREATE INDEX IF NOT EXISTS idx_outbox_unpublished ON outbox_events (next_attempt_at, created_at)
  WHERE published_at IS NULL;
-- Reaper: "giao dịch này đã có event gần đây chưa?"
CREATE INDEX IF NOT EXISTS idx_outbox_aggregate ON outbox_events (aggregate_id, created_at DESC);

-- ---------------------------------------------------------------------
-- 6. dead_letter_messages — kho lưu bản tin chết (tình huống 4)
--    Cho phép điều tra + redrive; payload lưu nguyên bytes vì có thể không phải JSON hợp lệ
-- ---------------------------------------------------------------------
-- AUD-P2-04: payload/header bị chặn ở 64 KiB (cùng ngưỡng với
-- ck_outbox_payload_size) để poison message 1 MiB không phình DB.
-- AUD-P1-11: UNIQUE(message_id) làm chốt cuối cho de-dup khi nhiều
-- consumer cùng ghi (NULL message_id vẫn cho phép nhiều dòng).
CREATE TABLE IF NOT EXISTS dead_letter_messages (
  id              bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  message_id      text,                              -- NULL nếu header cũng hỏng
  transaction_id  uuid        REFERENCES transactions (id),   -- NULL nếu không đọc được
  source_queue    text        NOT NULL DEFAULT 'payment.process',
  reason          text        NOT NULL,              -- rejected | delivery_limit | expired ...
  delivery_count  int,
  payload         bytea       NOT NULL,
  headers         jsonb       NOT NULL DEFAULT '{}'::jsonb,
  status          text        NOT NULL DEFAULT 'OPEN' CHECK (status IN ('OPEN','REDRIVEN','DISCARDED')),
  received_at     timestamptz NOT NULL DEFAULT now(),
  resolved_at     timestamptz,
  resolved_by     text,
  resolution_note text,
  CONSTRAINT ck_dlm_resolved CHECK ((status = 'OPEN') = (resolved_at IS NULL)),
  CONSTRAINT ck_dlm_payload_size CHECK (octet_length(payload) <= 65536),
  CONSTRAINT ck_dlm_headers_size CHECK (octet_length(headers::text) <= 65536),
  CONSTRAINT uq_dlm_message_id UNIQUE (message_id)
);
CREATE INDEX IF NOT EXISTS idx_dlm_open ON dead_letter_messages (received_at) WHERE status = 'OPEN';

-- Bổ sung constraint cho database đã tạo bằng phiên bản cũ của file này
-- (AUD-P1-13: chạy lại phải idempotent, nên không dùng ALTER ADD thẳng).
DO $$
BEGIN
  IF NOT EXISTS (
    SELECT 1 FROM pg_constraint
    WHERE conrelid = 'dead_letter_messages'::regclass AND conname = 'uq_dlm_message_id'
  ) THEN
    ALTER TABLE dead_letter_messages ADD CONSTRAINT uq_dlm_message_id UNIQUE (message_id);
  END IF;
  IF NOT EXISTS (
    SELECT 1 FROM pg_constraint
    WHERE conrelid = 'dead_letter_messages'::regclass AND conname = 'ck_dlm_payload_size'
  ) THEN
    ALTER TABLE dead_letter_messages
      ADD CONSTRAINT ck_dlm_payload_size CHECK (octet_length(payload) <= 65536);
  END IF;
  IF NOT EXISTS (
    SELECT 1 FROM pg_constraint
    WHERE conrelid = 'dead_letter_messages'::regclass AND conname = 'ck_dlm_headers_size'
  ) THEN
    ALTER TABLE dead_letter_messages
      ADD CONSTRAINT ck_dlm_headers_size CHECK (octet_length(headers::text) <= 65536);
  END IF;
END $$;

-- ---------------------------------------------------------------------
-- 7. provider_attempts — MỞ RỘNG: gọi cổng thanh toán / ngân hàng bên ngoài
--    Ghi SENT trước khi gọi; nếu crash/timeout, dòng SENT/TIMEOUT là bằng chứng
--    để Reaper/Reconciler đối soát với provider (trạng thái UNKNOWN).
--    provider_request_id = transactions.id => provider tự khử trùng lặp.
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS provider_attempts (
  id                  bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  transaction_id      uuid        NOT NULL REFERENCES transactions (id),
  fencing_token       bigint      NOT NULL,
  provider_request_id text        NOT NULL,
  status              text        NOT NULL DEFAULT 'SENT'
                      CHECK (status IN ('SENT','SUCCEEDED','DECLINED','TIMEOUT','ERROR')),
  provider_reference  text,
  requested_at        timestamptz NOT NULL DEFAULT now(),
  responded_at        timestamptz,
  raw_response        jsonb,
  CONSTRAINT uq_provider_attempt UNIQUE (transaction_id, fencing_token)
);

-- AUD-P2-10: bằng chứng provider phải bất biến sau khi giao dịch đã
-- chốt (COMPLETED/FAILED). Worker zombie/bug không được UPDATE hay
-- DELETE một attempt của giao dịch đã terminal.
CREATE OR REPLACE FUNCTION provider_attempts_guard() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE
  v_tx      uuid;
  v_status  text;
BEGIN
  v_tx := CASE WHEN TG_OP = 'DELETE' THEN OLD.transaction_id ELSE NEW.transaction_id END;
  SELECT status INTO v_status FROM transactions WHERE id = v_tx;
  IF v_status IN ('COMPLETED','FAILED') THEN
    RAISE EXCEPTION 'provider_attempts % is not allowed: transaction % already %',
      TG_OP, v_tx, v_status USING ERRCODE = 'integrity_constraint_violation';
  END IF;
  IF TG_OP = 'DELETE' THEN
    RETURN OLD;
  END IF;
  RETURN NEW;
END $$;

DROP TRIGGER IF EXISTS trg_provider_attempt_guard ON provider_attempts;
CREATE TRIGGER trg_provider_attempt_guard
  BEFORE UPDATE OR DELETE ON provider_attempts
  FOR EACH ROW EXECUTE FUNCTION provider_attempts_guard();

-- ---------------------------------------------------------------------
-- 8. View vận hành / kiểm tra bất biến (export sang Prometheus metrics)
-- ---------------------------------------------------------------------
-- Giao dịch cần chú ý (SRE dashboard + alert). Dùng updated_at để tránh báo giả sau redrive.
CREATE OR REPLACE VIEW v_stuck_transactions AS
SELECT id, status, attempt_count, lease_owner, lease_expires_at, created_at, updated_at,
       now() - updated_at AS stuck_for
FROM transactions
WHERE (status = 'PENDING'    AND updated_at       < now() - interval '5 minutes')
   OR (status = 'PROCESSING' AND lease_expires_at < now())
   OR  status IN ('UNKNOWN','DEAD_LETTERED');

-- Phải LUÔN rỗng: số dư cache khác tổng bút toán
CREATE OR REPLACE VIEW v_account_balance_mismatch AS
SELECT a.id AS account_id,
       a.balance_minor AS cached_balance,
       COALESCE(l.net, 0) AS ledger_balance
FROM accounts a
LEFT JOIN (
  SELECT account_id,
         SUM(CASE entry_type WHEN 'CREDIT' THEN amount_minor ELSE -amount_minor END) AS net
  FROM ledger_entries GROUP BY account_id
) l ON l.account_id = a.id
WHERE a.balance_minor <> COALESCE(l.net, 0);

-- Phải LUÔN rỗng: giao dịch COMPLETED nhưng thiếu/thừa bút toán, hoặc ngược lại
CREATE OR REPLACE VIEW v_ledger_orphans AS
SELECT t.id AS transaction_id, t.status, count(l.id) AS entries
FROM transactions t
LEFT JOIN ledger_entries l ON l.transaction_id = t.id
GROUP BY t.id, t.status
HAVING (t.status = 'COMPLETED' AND count(l.id) <> 2)
    OR (t.status <> 'COMPLETED' AND count(l.id) <> 0);

COMMIT;

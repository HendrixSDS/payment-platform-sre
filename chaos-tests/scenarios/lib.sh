#!/usr/bin/env bash
# Shared helpers for the chaos scenarios (DESIGN.md sections 8 & 11).
#
# Sourcing this file enables strict mode in the caller (scenarios
# already set it before sourcing); keep both in sync.
#
# Sourced by 01_*.sh .. 05_*.sh; not meant to be executed directly.
# Every scenario:
#   1. calls reset_database (clean seed state, queues purged),
#   2. injects exactly one fault,
#   3. asserts the observable behaviour, and
#   4. finishes by running assert_invariants.sh.
#
# Environment overrides:
#   API_BASE_URL        default http://localhost:8000
#   RABBITMQ_HTTP_URL   default http://localhost:15672
#   RABBITMQ_USER/PASS  default guest/guest
#   POSTGRES_USER/DB    default payment/payment
#   COMPOSE_FILE        default <repo>/infra/local/docker-compose.yml

set -euo pipefail

# --- locations -------------------------------------------------------------
LIB_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$LIB_DIR/../.." && pwd)"
COMPOSE_FILE="${COMPOSE_FILE:-$REPO_ROOT/infra/local/docker-compose.yml}"
INVARIANTS_SH="$LIB_DIR/assert_invariants.sh"

API_BASE_URL="${API_BASE_URL:-http://localhost:8000}"
RABBITMQ_HTTP_URL="${RABBITMQ_HTTP_URL:-http://localhost:15672}"
RABBITMQ_USER="${RABBITMQ_USER:-guest}"
RABBITMQ_PASS="${RABBITMQ_PASS:-guest}"
POSTGRES_USER="${POSTGRES_USER:-payment}"
POSTGRES_DB="${POSTGRES_DB:-payment}"

# Fixed seed accounts (db/migrations/002_seed_local.sql).
SRC_ACCOUNT="00000000-0000-0000-0000-0000000000a1"   # CUSTOMER alice, funded 10_000_000
DST_ACCOUNT="00000000-0000-0000-0000-0000000000b1"   # MERCHANT shop-b
SYSTEM_ACCOUNT="00000000-0000-0000-0000-00000000000f"
CLIENT_ID="chaos-tests"

compose() {
  docker compose -f "$COMPOSE_FILE" "$@"
}

log() { printf '%s\n' "$*"; }
pass() { printf 'PASS: %s\n' "$*"; }
fail() {
  printf 'FAIL: %s\n' "$*" >&2
  exit 1
}

# Core assertion: print a clear PASS/FAIL line, abort the scenario on FAIL.
assert_eq() {
  # assert_eq <label> <actual> <expected>
  if [ "$2" = "$3" ]; then
    pass "$1 (= $3)"
  else
    fail "$1 (expected [$3], got [$2])"
  fi
}

# --- PostgreSQL ------------------------------------------------------------
# psql_scalar "<sql>" -> single trimmed value on stdout.
psql_scalar() {
  compose exec -T postgres psql -X -v ON_ERROR_STOP=1 -q \
    -U "$POSTGRES_USER" -d "$POSTGRES_DB" -At -c "$1" 2>/dev/null
}

# --- RabbitMQ HTTP API -----------------------------------------------------
rmq_purge_queues() {
  local q
  for q in payment.process payment.retry payment.dlq payment.events; do
    curl -sS -u "$RABBITMQ_USER:$RABBITMQ_PASS" \
      -X DELETE "$RABBITMQ_HTTP_URL/api/queues/%2F/$q/contents" \
      >/dev/null 2>&1 || true
  done
}

rmq_wait_up() {
  # rmq_wait_up <timeout-seconds>
  local deadline=$(( $(date +%s) + ${1:-60} )) now
  while :; do
    if curl -fsS -u "$RABBITMQ_USER:$RABBITMQ_PASS" \
      "$RABBITMQ_HTTP_URL/api/overview" >/dev/null 2>&1; then
      return 0
    fi
    now=$(date +%s)
    [ "$now" -lt "$deadline" ] || return 1
    sleep 1
  done
}

# --- stack -----------------------------------------------------------------
require_stack() {
  # Bring the stack up if it is not running yet (standalone scenario runs),
  # then verify API + PostgreSQL answer. RabbitMQ is verified per scenario
  # because 02 stops it on purpose.
  if ! curl -fsS "$API_BASE_URL/healthz" >/dev/null 2>&1; then
    log "Stack not answering on $API_BASE_URL - running 'make up' ..."
    make -C "$REPO_ROOT" up
  fi
  local tries=0
  while ! curl -fsS "$API_BASE_URL/healthz" >/dev/null 2>&1; do
    tries=$((tries + 1))
    [ "$tries" -le 60 ] || fail "API $API_BASE_URL/healthz never became healthy (is the stack up? try: make up)"
    sleep 1
  done
  psql_scalar "SELECT 1" >/dev/null || fail "PostgreSQL not reachable via docker compose (try: make up)"
  log "Stack OK: API=$API_BASE_URL DB=$POSTGRES_DB"
}

# --- seed reset ------------------------------------------------------------
# Restore the exact state of 002_seed_local.sql: truncate every business
# table (ledger_entries needs its append-only TRUNCATE guard disabled for
# the truncate itself, as in services/payment-core/tests/conftest.py) and
# re-seed the 4 fixed accounts incl. the 10_000_000 VND funding COMPLETED
# transaction. Queues are purged first so no stale delivery from a previous
# scenario can hit the truncated tables.
reset_database() {
  log "Resetting database to clean seed state ..."
  rmq_purge_queues || true
  compose exec -T postgres psql -X -v ON_ERROR_STOP=1 -q \
    -U "$POSTGRES_USER" -d "$POSTGRES_DB" <<'SQL'
BEGIN;
ALTER TABLE ledger_entries DISABLE TRIGGER trg_ledger_no_truncate;
ALTER TABLE transaction_events DISABLE TRIGGER trg_tx_events_no_truncate;
TRUNCATE ledger_entries, transaction_events, dead_letter_messages,
         provider_attempts, outbox_events, transactions CASCADE;
ALTER TABLE transaction_events ENABLE TRIGGER trg_tx_events_no_truncate;
ALTER TABLE ledger_entries ENABLE TRIGGER trg_ledger_no_truncate;
DELETE FROM accounts;
SET LOCAL app.actor = 'chaos-reset';

INSERT INTO accounts (id, owner_ref, kind, currency, balance_minor, allow_negative) VALUES
  ('00000000-0000-0000-0000-00000000000f', 'funding',    'SYSTEM',   'VND', 0, true),
  ('00000000-0000-0000-0000-0000000000a1', 'alice',      'CUSTOMER', 'VND', 0, false),
  ('00000000-0000-0000-0000-0000000000a2', 'customer-a2','CUSTOMER', 'VND', 0, false),
  ('00000000-0000-0000-0000-0000000000b1', 'shop-b',     'MERCHANT', 'VND', 0, false);

INSERT INTO transactions (
  id, client_id, idempotency_key, request_hash,
  source_account_id, destination_account_id, amount_minor, currency, status
) VALUES (
  '00000000-0000-0000-0000-0000000000ff', 'seed-local', 'seed-funding-0000001',
  'e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855',
  '00000000-0000-0000-0000-00000000000f', '00000000-0000-0000-0000-0000000000a1',
  10000000, 'VND', 'PENDING'
);

UPDATE transactions
SET status = 'PROCESSING', lease_owner = 'chaos-reset',
    lease_expires_at = now() + interval '30 seconds',
    fencing_token = fencing_token + 1, attempt_count = attempt_count + 1
WHERE id = '00000000-0000-0000-0000-0000000000ff';

UPDATE accounts SET balance_minor = balance_minor - 10000000
WHERE id = '00000000-0000-0000-0000-00000000000f';
UPDATE accounts SET balance_minor = balance_minor + 10000000
WHERE id = '00000000-0000-0000-0000-0000000000a1';

INSERT INTO ledger_entries (transaction_id, entry_type, account_id, currency, amount_minor, balance_after)
VALUES
  ('00000000-0000-0000-0000-0000000000ff', 'DEBIT',
   '00000000-0000-0000-0000-00000000000f', 'VND', 10000000, -10000000),
  ('00000000-0000-0000-0000-0000000000ff', 'CREDIT',
   '00000000-0000-0000-0000-0000000000a1', 'VND', 10000000, 10000000);

UPDATE transactions
SET status = 'COMPLETED', lease_owner = NULL, lease_expires_at = NULL, finished_at = now()
WHERE id = '00000000-0000-0000-0000-0000000000ff';
COMMIT;
SQL
  pass "database reset to seed state (a1 = 10_000_000 VND)"
}

# --- HTTP helpers ----------------------------------------------------------
# create_payment <idempotency-key> <amount> <body-outfile>
# Prints the HTTP status code on stdout; the response body lands in outfile.
create_payment() {
  local key="$1" amount="$2" out="$3"
  curl -sS --max-time 15 -o "$out" -w '%{http_code}' \
    -X POST "$API_BASE_URL/payments" \
    -H 'Content-Type: application/json' \
    -H "Idempotency-Key: $key" \
    -d "{\"client_id\":\"$CLIENT_ID\",\"source_account_id\":\"$SRC_ACCOUNT\",\"destination_account_id\":\"$DST_ACCOUNT\",\"amount_minor\":$amount,\"currency\":\"VND\"}"
}

# json_field <file> <key>
json_field() {
  if command -v python3 >/dev/null 2>&1; then
    python3 -c 'import json,sys
try:
    print(json.load(open(sys.argv[1])).get(sys.argv[2], ""))
except Exception:
    print("")' "$1" "$2" 2>/dev/null
  else
    grep -o "\"$2\":\"[^\"]*\"" "$1" 2>/dev/null | head -1 | cut -d'"' -f4
  fi
}

# --- polling ---------------------------------------------------------------
# wait_for_value <label> <sql-scalar> <expected> <timeout-seconds>
wait_for_value() {
  local label="$1" sql="$2" expected="$3" deadline=$(( $(date +%s) + $4 )) actual=""
  while :; do
    actual=$(psql_scalar "$sql" || true)
    if [ "$actual" = "$expected" ]; then
      pass "$label (= $expected)"
      return 0
    fi
    if [ "$(date +%s)" -ge "$deadline" ]; then
      fail "$label (timed out waiting for [$expected], last value [$actual])"
    fi
    sleep 1
  done
}

# wait_tx_status <transaction-id> <status> <timeout-seconds>
wait_tx_status() {
  wait_for_value "tx $1 status" \
    "SELECT status FROM transactions WHERE id = '$1';" "$2" "$3"
}

# worker_started <service> <timeout-seconds>: wait for the "worker started"
# log line of a freshly (re)created worker container.
worker_started() {
  local svc="$1" deadline=$(( $(date +%s) + ${2:-30} ))
  while :; do
    if compose logs "$svc" 2>/dev/null | grep -q "worker started"; then
      return 0
    fi
    if [ "$(date +%s)" -ge "$deadline" ]; then
      fail "$svc did not reach 'worker started' within ${2:-30}s"
    fi
    sleep 1
  done
}

# wait_for_log <service> <pattern> <timeout-seconds>: poll container
# logs until <pattern> appears (regex, grep -q). Returns 1 on timeout
# so callers can decide whether the condition is fatal or advisory.
wait_for_log() {
  local svc="$1" pattern="$2" deadline=$(( $(date +%s) + ${3:-30} ))
  while :; do
    if compose logs "$svc" 2>/dev/null | grep -q "$pattern"; then
      return 0
    fi
    if [ "$(date +%s)" -ge "$deadline" ]; then
      return 1
    fi
    sleep 1
  done
}

run_invariants() {
  # run_invariants [--allow-dlq]
  log "Running invariant checks (DESIGN.md section 8) ..."
  if [ "${1:-}" = "--allow-dlq" ]; then
    "$INVARIANTS_SH" --allow-dlq
  else
    "$INVARIANTS_SH"
  fi
}

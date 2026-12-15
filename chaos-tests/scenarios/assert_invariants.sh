#!/usr/bin/env bash
# assert_invariants.sh - the 5 invariants of DESIGN.md section 8.
#
#   1. balance cache == ledger for every account  (v_account_balance_mismatch empty)
#   2. total balance of the whole system == 0
#   3. COMPLETED <=> exactly 2 ledger entries    (v_ledger_orphans empty)
#   4. no transaction stuck past its threshold   (v_stuck_transactions empty)
#   5. no outbox row unpublished for > 1 minute
#
# Each invariant prints a clear PASS/FAIL line with the observed value.
# Exit code is 1 if ANY invariant is violated (or cannot be queried), else 0.
#
# Usage:
#   assert_invariants.sh [--allow-dlq]
#
# --allow-dlq relaxes invariant #4 for the poison-message scenario (04):
# transactions parked in DEAD_LETTERED are an expected, handled outcome
# there, so they are excluded from the stuck count. Every other stuck
# state (PENDING too old, expired PROCESSING lease, UNKNOWN) still fails.
#
# Environment overrides: COMPOSE_FILE, POSTGRES_USER, POSTGRES_DB.

set -euo pipefail

ALLOW_DLQ=0
for arg in "$@"; do
  case "$arg" in
    --allow-dlq) ALLOW_DLQ=1 ;;
    -h|--help)
      sed -n '2,25p' "$0"
      exit 0
      ;;
    *)
      echo "assert_invariants: unknown argument: $arg (try --help)" >&2
      exit 2
      ;;
  esac
done

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
COMPOSE_FILE="${COMPOSE_FILE:-$REPO_ROOT/infra/local/docker-compose.yml}"
POSTGRES_USER="${POSTGRES_USER:-payment}"
POSTGRES_DB="${POSTGRES_DB:-payment}"

fail_any=0

psql_scalar() {
  docker compose -f "$COMPOSE_FILE" exec -T postgres psql -X -v ON_ERROR_STOP=1 -q \
    -U "$POSTGRES_USER" -d "$POSTGRES_DB" -At -c "$1" 2>/dev/null
}

check() {
  # check <label> <expected> <sql>
  local label="$1" expected="$2" sql="$3" actual
  if ! actual=$(psql_scalar "$sql"); then
    printf 'FAIL  %s (query failed - is PostgreSQL up?)\n' "$label" >&2
    fail_any=1
    return
  fi
  # Defensive: strip stray whitespace/CR from psql output.
  actual=$(printf '%s' "$actual" | tr -d ' \r')
  if [ "$actual" = "$expected" ]; then
    printf 'PASS  %s (= %s)\n' "$label" "$actual"
  else
    printf 'FAIL  %s (expected %s, got %s)\n' "$label" "$expected" "$actual" >&2
    fail_any=1
  fi
}

echo "== Invariant checks (DESIGN.md section 8) =="

check "#1 balance cache == ledger (v_account_balance_mismatch rows)" \
  0 "SELECT count(*) FROM v_account_balance_mismatch;"

check "#2 total balance of all accounts" \
  0 "SELECT COALESCE(sum(balance_minor), 0) FROM accounts;"

check "#3 COMPLETED <=> exactly 2 ledger entries (v_ledger_orphans rows)" \
  0 "SELECT count(*) FROM v_ledger_orphans;"

if [ "$ALLOW_DLQ" -eq 1 ]; then
  check "#4 no stuck transactions, DEAD_LETTERED allowed (v_stuck_transactions excl. DEAD_LETTERED)" \
    0 "SELECT count(*) FROM v_stuck_transactions WHERE status <> 'DEAD_LETTERED';"
else
  check "#4 no stuck transactions (v_stuck_transactions rows)" \
    0 "SELECT count(*) FROM v_stuck_transactions;"
fi

check "#5 outbox unpublished for > 1 minute" \
  0 "SELECT count(*) FROM outbox_events WHERE published_at IS NULL AND created_at < now() - interval '1 minute';"

if [ "$fail_any" -ne 0 ]; then
  echo "RESULT: FAIL - at least one invariant is violated" >&2
  exit 1
fi
echo "RESULT: PASS - all 5 invariants hold"
exit 0

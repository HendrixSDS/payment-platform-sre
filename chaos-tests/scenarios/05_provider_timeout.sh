#!/usr/bin/env bash
# 05_provider_timeout.sh - DESIGN.md sections 6 & 11 (scenario 5).
#
# Fault:  both workers are recreated with CHAOS_PROVIDER_TIMEOUT=true.
#         The mock provider inside the worker records a SENT attempt,
#         the (simulated) charge times out, and the worker must park
#         the transaction in UNKNOWN - never guess FAILED.
# Expect: the transaction is observed in UNKNOWN with exactly ONE
#         provider_attempts row (status TIMEOUT, provider_request_id =
#         transaction_id, so the provider recorded the charge exactly
#         once). The workers are then restored to normal and the
#         reconciler (15s tick) settles UNKNOWN -> COMPLETED by writing
#         the ledger itself; the attempt journal still shows 1 attempt.
#
# Duration: ~30-60s. Exit code 0 = scenario passed.

set -euo pipefail
cd "$(cd "$(dirname "$0")/../.." && pwd)"
# shellcheck source=lib.sh
source chaos-tests/scenarios/lib.sh

TMP="$(mktemp -d)"
restore_workers() {
  CHAOS_PROVIDER_TIMEOUT=false CHAOS_DELAY_MS=0 \
    compose up -d --force-recreate worker-1 worker-2 >/dev/null 2>&1 || true
}
cleanup() {
  restore_workers
  rm -rf "$TMP"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

require_stack
reset_database

RUN_ID="$(date +%s)-$$"
KEY="chaos05-$RUN_ID-timeout"
AMOUNT=10000

log "Recreating both workers with CHAOS_PROVIDER_TIMEOUT=true ..."
CHAOS_PROVIDER_TIMEOUT=true CHAOS_DELAY_MS=0 \
  compose up -d --force-recreate worker-1 worker-2 >/dev/null
worker_started worker-1 30
worker_started worker-2 30
pass "both workers consuming with provider timeout armed"

log "Firing 1 payment ($KEY) ..."
code=$(create_payment "$KEY" "$AMOUNT" "$TMP/body.json")
assert_eq "create payment answered" "$code" "202"
TX_ID=$(json_field "$TMP/body.json" transaction_id)
[ -n "$TX_ID" ] || fail "could not parse transaction_id: $(cat "$TMP/body.json")"
log "transaction_id=$TX_ID"

wait_tx_status "$TX_ID" "UNKNOWN" 30

attempts=$(psql_scalar "SELECT status FROM provider_attempts WHERE transaction_id = '$TX_ID';")
assert_eq "provider_attempts status for the timed-out charge" "$attempts" "TIMEOUT"
attempt_count=$(psql_scalar "SELECT count(*) FROM provider_attempts WHERE transaction_id = '$TX_ID';")
assert_eq "provider recorded the charge exactly once" "$attempt_count" "1"

log "Restoring workers (CHAOS_PROVIDER_TIMEOUT=false); reconciler must now settle UNKNOWN ..."
restore_workers

wait_tx_status "$TX_ID" "COMPLETED" 60

attempt_count=$(psql_scalar "SELECT count(*) FROM provider_attempts WHERE transaction_id = '$TX_ID';")
assert_eq "provider attempts after reconciliation (still exactly once)" "$attempt_count" "1"
pair_count=$(psql_scalar "SELECT count(*) FROM ledger_entries WHERE transaction_id = '$TX_ID';")
assert_eq "ledger entries written by the reconciler" "$pair_count" "2"

run_invariants
log "05_provider_timeout: PASS"

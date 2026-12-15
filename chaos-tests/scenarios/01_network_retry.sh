#!/usr/bin/env bash
# 01_network_retry.sh - DESIGN.md sections 4.1 & 11 (scenario 1).
#
# Fault:  the client loses the response and retries aggressively - 20
#         simultaneous POST /payments with the SAME Idempotency-Key and
#         the SAME body, plus 1 extra request reusing the key with a
#         DIFFERENT amount.
# Expect: exactly 1 transaction in the DB (UNIQUE (client_id,
#         idempotency_key) + ON CONFLICT DO NOTHING), all 20 identical
#         requests return 202 with the same transaction_id (1 original +
#         19 replays), the mismatched request returns 422
#         IDEMPOTENCY_KEY_REUSED, and the ledger holds exactly 1 pair.
#
# Duration: ~10s. Exit code 0 = scenario passed.

set -euo pipefail
cd "$(cd "$(dirname "$0")/../.." && pwd)"
# shellcheck source=lib.sh
source chaos-tests/scenarios/lib.sh

TMP="$(mktemp -d)"
cleanup() {
  rm -rf "$TMP"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

require_stack
reset_database

RUN_ID="$(date +%s)-$$"
KEY="chaos01-$RUN_ID-retry"
AMOUNT=150000

BODY="{\"client_id\":\"$CLIENT_ID\",\"source_account_id\":\"$SRC_ACCOUNT\",\"destination_account_id\":\"$DST_ACCOUNT\",\"amount_minor\":$AMOUNT,\"currency\":\"VND\"}"
export KEY BODY API_BASE_URL

log "Firing 20 parallel POST /payments with Idempotency-Key=$KEY ..."
seq 1 20 | xargs -P 20 -I{} sh -c '
  curl -sS --max-time 20 -o "$1/body-{}.json" -w "%{http_code}\n" \
    -X POST "$API_BASE_URL/payments" \
    -H "Content-Type: application/json" \
    -H "Idempotency-Key: $KEY" \
    -d "$BODY" > "$1/code-{}.txt"
' _ "$TMP"

count_202=0
for i in $(seq 1 20); do
  [ "$(cat "$TMP/code-$i.txt")" = "202" ] && count_202=$((count_202 + 1))
done
assert_eq "identical parallel requests answered 202" "$count_202" "20"

distinct_ids=$(grep -h -o '"transaction_id":"[^"]*"' "$TMP"/body-*.json | sort -u | wc -l | tr -d ' ')
assert_eq "distinct transaction_id across the 20 responses" "$distinct_ids" "1"
TX_ID=$(json_field "$TMP/body-1.json" transaction_id)
[ -n "$TX_ID" ] || fail "could not parse transaction_id from responses"
log "All 20 responses share transaction_id=$TX_ID (1 original + 19 replays)"

log "Firing 1 request with same key but different amount_minor ..."
wrong_code=$(curl -sS --max-time 15 -o "$TMP/wrong.json" -w '%{http_code}' \
  -X POST "$API_BASE_URL/payments" \
  -H 'Content-Type: application/json' \
  -H "Idempotency-Key: $KEY" \
  -d "{\"client_id\":\"$CLIENT_ID\",\"source_account_id\":\"$SRC_ACCOUNT\",\"destination_account_id\":\"$DST_ACCOUNT\",\"amount_minor\":$((AMOUNT + 1)),\"currency\":\"VND\"}")
assert_eq "mismatched-body request answered 422" "$wrong_code" "422"
grep -q 'IDEMPOTENCY_KEY_REUSED' "$TMP/wrong.json" \
  || fail "422 body does not carry IDEMPOTENCY_KEY_REUSED: $(cat "$TMP/wrong.json")"
pass "422 body carries IDEMPOTENCY_KEY_REUSED"

tx_count=$(psql_scalar "SELECT count(*) FROM transactions WHERE client_id = '$CLIENT_ID' AND idempotency_key = '$KEY';")
assert_eq "transactions created in DB for the shared key" "$tx_count" "1"

wait_tx_status "$TX_ID" "COMPLETED" 30
pair_count=$(psql_scalar "SELECT count(*) FROM ledger_entries WHERE transaction_id = '$TX_ID';")
assert_eq "ledger entries for the single transaction" "$pair_count" "2"

run_invariants
log "01_network_retry: PASS"

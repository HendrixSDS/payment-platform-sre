#!/usr/bin/env bash
# 03_zombie_worker.sh - DESIGN.md sections 4.3 & 11 (scenario 3b, zombie).
#
# Fault:  worker-1 is recreated with CHAOS_DELAY_MS=35000 (it sleeps 35s
#         after claiming, heartbeat keeping its lease alive) while
#         worker-2 runs normally (CHAOS_DELAY_MS=0). One payment is
#         fired; the instant worker-1 has claimed it (fencing_token=1)
#         the container is frozen with SIGSTOP. The frozen process can
#         no longer heartbeat, so the 30s lease expires.
# Steal:  after the 35s freeze the lease of worker-1 is expired, so a
#         duplicate delivery of the same payment.requested event (what
#         the broker redelivers / the reaper re-emits after a lease
#         takeover - DESIGN.md 4.3; the reaper itself suppresses
#         re-emission while an event was published < 5 minutes ago,
#         section 5, so this test injects the duplicate delivery the
#         same way scenario 04 publishes) lets worker-2 claim the
#         transaction with fencing_token=2 and COMPLETE it.
# Expect: worker-1 is then unfrozen (SIGCONT). It wakes up believing it
#         still owns the lease, but its heartbeat / ledger commit are
#         fenced out (fencing_token=1 no longer matches): status stays
#         COMPLETED, exactly one ledger pair exists, balances are exact,
#         and transaction_events records both claims.
#
# Duration: ~60-80s. Exit code 0 = scenario passed.

set -euo pipefail
cd "$(cd "$(dirname "$0")/../.." && pwd)"
# shellcheck source=lib.sh
source chaos-tests/scenarios/lib.sh

TMP="$(mktemp -d)"
FROZEN=0
restore_workers() {
  # Always unfreeze and restore the stock worker configuration.
  if [ "$FROZEN" -eq 1 ]; then
    local cid
    cid=$(compose ps -q worker-1 2>/dev/null || true)
    [ -n "$cid" ] && docker kill -s CONT "$cid" >/dev/null 2>&1 || true
    FROZEN=0
  fi
  CHAOS_DELAY_MS=0 CHAOS_PROVIDER_TIMEOUT=false \
    compose up -d --force-recreate worker-1 >/dev/null 2>&1 || true
  CHAOS_DELAY_MS=0 CHAOS_PROVIDER_TIMEOUT=false \
    compose up -d worker-2 >/dev/null 2>&1 || true
  compose start worker-2 >/dev/null 2>&1 || true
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
KEY="chaos03-$RUN_ID-zombie"
AMOUNT=10000

log "Recreating worker-2 with CHAOS_DELAY_MS=0, then parking it (worker-1 must claim first) ..."
CHAOS_DELAY_MS=0 CHAOS_PROVIDER_TIMEOUT=false \
  compose up -d --force-recreate worker-2 >/dev/null
compose stop worker-2 >/dev/null

log "Recreating worker-1 with CHAOS_DELAY_MS=35000 ..."
CHAOS_DELAY_MS=35000 CHAOS_PROVIDER_TIMEOUT=false \
  compose up -d --force-recreate worker-1 >/dev/null
worker_started worker-1 30
pass "worker-1 consuming with a 35s post-claim delay"

log "Firing 1 payment ($KEY) ..."
code=$(create_payment "$KEY" "$AMOUNT" "$TMP/body.json")
assert_eq "create payment answered" "$code" "202"
TX_ID=$(json_field "$TMP/body.json" transaction_id)
[ -n "$TX_ID" ] || fail "could not parse transaction_id: $(cat "$TMP/body.json")"
log "transaction_id=$TX_ID"

log "Waiting until worker-1 claims it (lease_owner=worker-1, fencing_token=1) ..."
wait_for_value "claim by worker-1" \
  "SELECT fencing_token || ':' || lease_owner FROM transactions WHERE id = '$TX_ID';" \
  "1:worker-1" 30

W1_CID=$(compose ps -q worker-1)
[ -n "$W1_CID" ] || fail "worker-1 container id not found"
log "Freezing worker-1 ($W1_CID) with SIGSTOP ..."
docker kill -s STOP "$W1_CID"
FROZEN=1
pass "worker-1 frozen mid-processing (heartbeat stopped)"

log "Starting worker-2 (CHAOS_DELAY_MS=0) so it can steal the lease ..."
compose start worker-2 >/dev/null

log "Holding the freeze until the 30s lease expires (polling, timeout 60s) ..."
# Poll the DB clock instead of a hard `sleep 35`: the freeze only has
# to outlast the lease, and LEASE_SECONDS may differ from 30.
wait_for_value "lease of the frozen worker-1 expired" \
  "SELECT CASE WHEN lease_expires_at < now() THEN 'yes' ELSE 'no' END FROM transactions WHERE id = '$TX_ID';" \
  "yes" 60

log "Publishing duplicate payment.requested deliveries until worker-2 steals the lease ..."
# The frozen worker-1 still holds prefetch credit, so the broker may hand
# a duplicate to the zombie instead of worker-2. At-least-once delivery
# makes re-publishing the same event safe, so keep publishing until one
# delivery lands on worker-2 (or the zombie's prefetch window fills up).
stolen=""
attempt=0
deadline=$(( $(date +%s) + 45 ))
while [ "$(date +%s)" -lt "$deadline" ]; do
  attempt=$((attempt + 1))
  dup_body=$(python3 -c 'import json,sys
print(json.dumps({
  "routing_key": "payment.process",
  "payload": json.dumps({"transaction_id": sys.argv[1], "v": 1}),
  "payload_encoding": "string",
  "properties": {"content_type": "application/json", "delivery_mode": 2,
                 "message_id": "chaos03-duplicate-%s-" % sys.argv[2] + sys.argv[1]},
}))' "$TX_ID" "$attempt")
  http_code=$(curl -sS -u "$RABBITMQ_USER:$RABBITMQ_PASS" \
    -X POST "$RABBITMQ_HTTP_URL/api/exchanges/%2F/payment.exchange/publish" \
    -H 'Content-Type: application/json' -d "$dup_body" \
    -o "$TMP/publish.json" -w '%{http_code}')
  [ "$http_code" = "200" ] || fail "duplicate publish answered $http_code: $(cat "$TMP/publish.json")"
  grep -q '"routed":true' "$TMP/publish.json" \
    || fail "duplicate message was not routed: $(cat "$TMP/publish.json")"
  sleep 3
  current=$(psql_scalar "SELECT status || ':' || fencing_token FROM transactions WHERE id = '$TX_ID';" || true)
  if [ "$current" = "COMPLETED:2" ]; then
    stolen=1
    log "Duplicate delivery #$attempt reached worker-2, which claimed fencing_token=2 and completed"
    break
  fi
done
[ -n "$stolen" ] || fail "worker-2 never stole the lease after $attempt duplicate deliveries"

wait_for_value "lease stolen and completed by worker-2" \
  "SELECT status || ':' || fencing_token FROM transactions WHERE id = '$TX_ID';" \
  "COMPLETED:2" 30

log "Unfreezing worker-1 (SIGCONT) - the zombie wakes up ..."
docker kill -s CONT "$W1_CID"
FROZEN=0
# Poll (timeout 30s) for the zombie's own "lease lost" log line
# instead of a hard sleep: on wake its heartbeat/commit timers are
# already expired, so it is fenced and reports the lost lease
# immediately. Advisory only — the DB assertions below are the
# actual fencing proof (a silent lost_lease return logs nothing).
if wait_for_log worker-1 "lease lost" 30; then
  pass "zombie worker-1 reported 'lease lost' after SIGCONT"
else
  log "WARN: no 'lease lost' line in worker-1 logs within 30s; relying on DB assertions below"
fi

status_after=$(psql_scalar "SELECT status FROM transactions WHERE id = '$TX_ID';")
assert_eq "status after zombie wakes (not double-processed)" "$status_after" "COMPLETED"
pair_count=$(psql_scalar "SELECT count(*) FROM ledger_entries WHERE transaction_id = '$TX_ID';")
assert_eq "ledger entries after zombie wakes (exactly one pair)" "$pair_count" "2"
claims=$(psql_scalar "SELECT count(*) FROM transaction_events WHERE transaction_id = '$TX_ID' AND to_status = 'PROCESSING';")
if [ "$claims" -ge 2 ]; then
  pass "transaction_events records both claims (= $claims >= 2)"
else
  fail "transaction_events records $claims PROCESSING claim(s), expected >= 2"
fi

restore_workers
compose logs worker-1 2>/dev/null | tail -5 || true

run_invariants
log "03_zombie_worker: PASS"

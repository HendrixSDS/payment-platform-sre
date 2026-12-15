#!/usr/bin/env bash
# 02_rabbitmq_outage.sh - DESIGN.md sections 4.2 & 11 (scenario 2).
#
# Fault:  RabbitMQ is stopped (docker compose stop rabbitmq) while 50
#         payments are created through the API.
# Expect: the API never talks to RabbitMQ, so all 50 requests still get
#         202 and sit safely in outbox_events (published_at IS NULL).
#         When RabbitMQ comes back, the sweeper drains the outbox and
#         the workers finish 100% of the transactions (COMPLETED)
#         within 30s of the broker returning.
#
# Duration: ~20-40s. Exit code 0 = scenario passed.

set -euo pipefail
cd "$(cd "$(dirname "$0")/../.." && pwd)"
# shellcheck source=lib.sh
source chaos-tests/scenarios/lib.sh

TMP="$(mktemp -d)"
MQ_STOPPED=0
cleanup() {
  # Never leave the stack with a stopped broker, pass or fail.
  if [ "$MQ_STOPPED" -eq 1 ]; then
    log "Cleanup: restarting rabbitmq ..."
    compose start rabbitmq >/dev/null 2>&1 || compose up -d rabbitmq >/dev/null 2>&1 || true
  fi
  rm -rf "$TMP"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

require_stack
reset_database

RUN_ID="$(date +%s)-$$"
KEY_PREFIX="chaos02-$RUN_ID"
AMOUNT=10000
COUNT=50

log "Stopping rabbitmq ..."
compose stop rabbitmq
MQ_STOPPED=1
tries=0
while compose ps rabbitmq --format '{{.State}}' 2>/dev/null | grep -q running; do
  tries=$((tries + 1))
  [ "$tries" -le 30 ] || fail "rabbitmq did not stop"
  sleep 1
done
pass "rabbitmq stopped"

log "Creating $COUNT payments while the broker is down (API must still return 202) ..."
ok=0
for i in $(seq 1 $COUNT); do
  code=$(create_payment "$KEY_PREFIX-$(printf '%03d' "$i")" "$AMOUNT" "$TMP/body-$i.json")
  if [ "$code" = "202" ]; then
    ok=$((ok + 1))
  else
    fail "request $i answered $code (body: $(cat "$TMP/body-$i.json"))"
  fi
done
assert_eq "payments accepted with broker down" "$ok" "$COUNT"

unpublished=$(psql_scalar "SELECT count(*) FROM outbox_events WHERE published_at IS NULL AND aggregate_id IN (SELECT id FROM transactions WHERE idempotency_key LIKE '$KEY_PREFIX%');")
assert_eq "outbox rows waiting unpublished while broker down" "$unpublished" "$COUNT"

log "Restarting rabbitmq ..."
compose start rabbitmq
MQ_STOPPED=0
rmq_wait_up 60 || fail "rabbitmq management API did not come back within 60s"
pass "rabbitmq back up; waiting up to 30s for sweeper + workers to drain"

wait_for_value "transactions COMPLETED after broker recovery" \
  "SELECT count(*) FROM transactions WHERE idempotency_key LIKE '$KEY_PREFIX%' AND status = 'COMPLETED';" \
  "$COUNT" 30

# Poll instead of asserting instantly: the moment the last
# transaction COMPLETEs, its payment.completed outbox row exists
# but is not swept yet (sweeper polls every 500ms), so an immediate
# count races the sweeper and flakes between 0 and 50.
wait_for_value "outbox rows still unpublished after recovery" \
  "SELECT count(*) FROM outbox_events WHERE published_at IS NULL AND aggregate_id IN (SELECT id FROM transactions WHERE idempotency_key LIKE '$KEY_PREFIX%');" \
  "0" 30

run_invariants
log "02_rabbitmq_outage: PASS"

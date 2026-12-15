#!/usr/bin/env bash
# 04_poison_message.sh - DESIGN.md sections 4.4 & 11 (scenario 4).
#
# Fault:  two poison messages are injected straight into the broker,
#         bypassing the API/outbox, via the RabbitMQ HTTP API publish
#         endpoint (POST /api/exchanges/%2F/payment.exchange/publish
#         with routing key payment.process):
#           1. syntactically broken JSON ("{this-is-not-json...")
#           2. valid JSON missing a required field (no transaction_id)
# Expect: the worker validates size+schema BEFORE any DB work and
#         rejects both permanently (requeue=false), so they land in
#         payment.dlq; the DLQ handler persists both in
#         dead_letter_messages with status OPEN. The main flow is not
#         clogged: 5 further valid payments all reach COMPLETED.
#         Invariants are checked with --allow-dlq because a
#         DEAD_LETTERED transaction counts as "stuck" by policy.
#
# Duration: ~15s. Exit code 0 = scenario passed.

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

publish_raw() {
  # publish_raw <payload-string> <message-id>
  local payload="$1" msg_id="$2" body code
  body=$(python3 -c 'import json,sys
print(json.dumps({
  "routing_key": "payment.process",
  "payload": sys.argv[1],
  "payload_encoding": "string",
  "properties": {"content_type": "application/json", "delivery_mode": 2,
                 "message_id": sys.argv[2]},
}))' "$payload" "$msg_id")
  code=$(curl -sS -u "$RABBITMQ_USER:$RABBITMQ_PASS" \
    -X POST "$RABBITMQ_HTTP_URL/api/exchanges/%2F/payment.exchange/publish" \
    -H 'Content-Type: application/json' -d "$body" \
    -o "$TMP/publish-$msg_id.json" -w '%{http_code}')
  assert_eq "publish $msg_id answered by RabbitMQ HTTP API" "$code" "200"
  grep -q '"routed":true' "$TMP/publish-$msg_id.json" \
    || fail "poison message $msg_id was not routed: $(cat "$TMP/publish-$msg_id.json")"
}

require_stack
rmq_wait_up 30 || fail "RabbitMQ management API unreachable"
reset_database

RUN_ID="$(date +%s)-$$"

log "Injecting poison message 1: broken JSON syntax ..."
publish_raw '{this-is-not-json' "chaos04-badjson-$RUN_ID"

log "Injecting poison message 2: valid JSON, missing transaction_id ..."
publish_raw '{"v":1}' "chaos04-missing-field-$RUN_ID"

wait_for_value "OPEN dead letters persisted by dlq-handler" \
  "SELECT count(*) FROM dead_letter_messages WHERE status = 'OPEN';" \
  "2" 30

poison_rows=$(psql_scalar "SELECT count(*) FROM dead_letter_messages WHERE status = 'OPEN' AND (convert_from(payload, 'UTF8') LIKE '%this-is-not-json%' OR convert_from(payload, 'UTF8') LIKE '%\"v\":1%');")
assert_eq "dead_letter_messages OPEN rows carrying the poison payloads" "$poison_rows" "2"

log "Firing 5 valid payments to prove the main queue is not clogged ..."
KEY_PREFIX="chaos04-$RUN_ID"
for i in 1 2 3 4 5; do
  code=$(create_payment "$KEY_PREFIX-$(printf '%03d' "$i")" 10000 "$TMP/valid-$i.json")
  assert_eq "valid payment $i answered" "$code" "202"
done
wait_for_value "valid payments COMPLETED" \
  "SELECT count(*) FROM transactions WHERE idempotency_key LIKE '$KEY_PREFIX%' AND status = 'COMPLETED';" \
  "5" 30

run_invariants --allow-dlq
log "04_poison_message: PASS"

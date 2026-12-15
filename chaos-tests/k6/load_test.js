// Load test for POST /payments (chaos companion, DESIGN.md section 11).
//
// Profile: 10 constant VUs for 30s against the Payment API. Each VU
// mostly creates payments with fresh Idempotency-Keys, but ~20% of the
// requests deliberately replay a key (and the exact same body) that the
// VU has already used, checking that the API answers 202 with the very
// same transaction_id every time - idempotency stability under load.
//
// Run it (the seed balance of a1 is 10_000_000 VND; every request here
// moves 1_000 minor units, and replays move nothing):
//
//   k6 run chaos-tests/k6/load_test.js
//
// or, without a local k6 binary (macOS: host.docker.internal):
//
//   docker run --rm -v "$PWD/chaos-tests/k6:/scripts" \
//     -e BASE_URL=http://host.docker.internal:8000 \
//     grafana/k6 run /scripts/load_test.js
//
// Overrides: BASE_URL (default http://localhost:8000).

import http from 'k6/http';
import { check, sleep } from 'k6';

const BASE_URL = __ENV.BASE_URL || 'http://localhost:8000';
const SRC = '00000000-0000-0000-0000-0000000000a1';
const DST = '00000000-0000-0000-0000-0000000000b1';
const AMOUNT = 1000;
const REPLAY_PROBABILITY = 0.2; // 20% of requests replay a used key

export const options = {
  scenarios: {
    steady_load: {
      executor: 'constant-vus',
      vus: 10,
      duration: '30s',
    },
  },
  thresholds: {
    http_req_failed: ['rate<0.05'],
    http_req_duration: ['p(95)<2000'],
    checks: ['rate>0.95'],
  },
};

// Per-VU replay pool: entries are { key, body, transactionId }.
// Module-level variables in k6 are scoped per VU, which is exactly the
// "client that retries after losing the response" behaviour we model.
const pool = [];
let created = 0;

function buildBody() {
  return JSON.stringify({
    client_id: 'k6-load',
    source_account_id: SRC,
    destination_account_id: DST,
    amount_minor: AMOUNT,
    currency: 'VND',
  });
}

function newEntry() {
  created += 1;
  const uniqueness = `${Date.now().toString(36)}-${__VU}-${created}`;
  return {
    key: `k6-load-${uniqueness}`,
    body: buildBody(),
    transactionId: null,
  };
}

export default function () {
  const replay =
    pool.length > 0 && Math.random() < REPLAY_PROBABILITY;
  const entry = replay
    ? pool[Math.floor(Math.random() * pool.length)]
    : newEntry();
  if (!replay) {
    pool.push(entry);
  }

  const res = http.post(`${BASE_URL}/payments`, entry.body, {
    headers: {
      'Content-Type': 'application/json',
      'Idempotency-Key': entry.key,
    },
    tags: { name: replay ? 'payments-replay' : 'payments-create' },
  });

  let parsed = null;
  try {
    parsed = res.json();
  } catch (_) {
    parsed = null;
  }
  const txId = parsed ? parsed.transaction_id : null;

  const ok = check(res, {
    'status is 202': (r) => r.status === 202,
    'response carries transaction_id': () => Boolean(txId),
    // A replay must return the transaction created by the original
    // request - never a second one, never an error.
    'replay returns the original transaction_id': () => {
      if (!replay || !entry.transactionId) return true;
      return txId === entry.transactionId;
    },
  });

  if (ok && txId && !entry.transactionId) {
    entry.transactionId = txId;
  }

  // Pace each VU (~50 req/s aggregate worst case) so 30s of load stays
  // well inside the seed balance and drains right after the run.
  sleep(0.2);
}

export function handleSummary(data) {
  const checkValues = (data.metrics.checks && data.metrics.checks.values) || {};
  const passes = checkValues.passes || 0;
  const fails = checkValues.fails || 0;
  const passRate = passes + fails > 0 ? (passes / (passes + fails)) * 100 : null;
  const failed = data.metrics.http_req_failed
    ? data.metrics.http_req_failed.values.rate
    : null;
  return {
    stdout: [
      '',
      '--- k6 load summary ---',
      `checks pass rate : ${passRate !== null ? passRate.toFixed(2) + '%' : 'n/a'} (${passes} passes, ${fails} fails)`,
      `http failures    : ${failed !== null ? (failed * 100).toFixed(2) + '%' : 'n/a'}`,
      'Expect: all requests 202; replays returned the original transaction_id.',
      'After the run, give the workers a few seconds, then verify:',
      '  make invariants',
      '',
    ].join('\n'),
  };
}

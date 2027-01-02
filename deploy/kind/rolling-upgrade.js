// k6 load for deploy/kind/rolling-upgrade.sh: orders at a fixed arrival rate through the
// Service's NodePort while the Deployment rolls from the previous release to this commit.
//
// Each order has its own Idempotency-Key and merchant_reference. A client that loses its answer
// does what the API tells it to: it sends the same request again under the same key, so a
// connection cut by a stopping pod, a 503 or a 409 idempotency_key_in_use (the first attempt still
// running) is retried, up to TRIES attempts with a short back-off. An order is failed if its last
// attempt is not a 201; the threshold on failed_orders makes k6 exit non-zero on the first one.
// Every attempt that was not a 201 is counted in retried_attempts, by status, so the run shows
// what the rollout cost the client even when nothing failed.
import http from 'k6/http';
import { sleep } from 'k6';
import { Counter } from 'k6/metrics';

const API = __ENV.API;
const KEY = __ENV.KEY;
const RUN = __ENV.RUN;
const SKU = __ENV.SKU;
const RATE = parseInt(__ENV.RATE || '20', 10);
const DURATION = __ENV.DURATION || '240s';
const TRIES = parseInt(__ENV.TRIES || '10', 10);

if (!API || !KEY || !RUN || !SKU) {
  throw new Error('API, KEY, RUN and SKU are required');
}

const created = new Counter('orders_created');
const failed = new Counter('failed_orders');
const retried = new Counter('retried_attempts');

export const options = {
  discardResponseBodies: false,
  scenarios: {
    orders: {
      executor: 'constant-arrival-rate',
      rate: RATE,
      timeUnit: '1s',
      duration: DURATION,
      preAllocatedVUs: Math.max(50, RATE * 5),
      maxVUs: Math.max(100, RATE * 10),
      // An iteration still retrying when the arrivals stop is let finish.
      gracefulStop: '60s',
    },
  },
  thresholds: {
    failed_orders: ['count==0'],
    orders_created: ['count>0'],
  },
  summaryTrendStats: ['p(50)', 'p(99)', 'max'],
};

// A retry is what the API asks for after these: no answer at all (status 0: reset, refused or
// timed out), the service unavailable, or the same key still being worked on.
function retryable(res) {
  if (res.status === 0 || res.status === 502 || res.status === 503 || res.status === 504) {
    return true;
  }
  if (res.status === 409) {
    try {
      return res.json('code') === 'idempotency_key_in_use';
    } catch (e) {
      return false;
    }
  }
  return false;
}

export default function () {
  const ref = `upgrade-${RUN}-${__VU}-${__ITER}`;
  const body = JSON.stringify({
    items: [
      { sku: `${SKU}-mug`, quantity: 2, unit_amount: 1250 },
      { sku: `${SKU}-tea`, quantity: 1, unit_amount: 800 },
    ],
    currency: 'EUR',
    merchant_reference: ref,
    shipping_address: {
      name: 'Alice Example', line1: '1 Main Street', city: 'Springfield',
      postal_code: '12345', country: 'NL',
    },
    payment_method: 'pm_card_ok',
  });
  const params = {
    headers: {
      'Content-Type': 'application/json',
      Authorization: `Bearer ${KEY}`,
      'Idempotency-Key': ref,
    },
    timeout: '10s',
    tags: { name: 'POST /v1/orders' },
  };
  for (let attempt = 1; attempt <= TRIES; attempt++) {
    const res = http.post(`${API}/v1/orders`, body, params);
    if (res.status === 201) {
      created.add(1);
      return;
    }
    if (!retryable(res) || attempt === TRIES) {
      failed.add(1);
      console.error(`order ${ref} failed on attempt ${attempt}: ${res.status} ${res.error || ''} ${res.body || ''}`);
      return;
    }
    retried.add(1, { status: String(res.status) });
    sleep(0.2 * attempt);
  }
}

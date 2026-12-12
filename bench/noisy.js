// k6 load for fairness under load: one scenario per merchant, each creating orders at its own
// fixed arrival rate with its own API key, so a noisy merchant's flash sale runs beside quiet
// merchants' steady traffic. Like bench/orders.js it only times the API call; each merchant's saga
// latency is measured from the database afterwards (orders.merchant_id), so a runner can compare a
// quiet merchant's saga p99 alone and next to the noisy one.
//
//   k6 run -e MERCHANTS=acme:pf_key_a:400,globex:pf_key_g:20,initech:pf_key_i:20 bench/noisy.js
//
// MERCHANTS is a comma-separated list of merchant:api_key:rate, rate in orders a second. Each
// merchant becomes a scenario named after it and every request is tagged merchant=<name>. Leaving
// the noisy merchant out of the list is the solo run. Other settings:
//
//   API         payflow's base URL (default http://127.0.0.1:18085)
//   DURATION    how long every scenario runs (default 30s)
//   VARIANT     "steady" (default) or "slow-provider"
//   SUMMARY     where handleSummary writes the per-merchant JSON (default: not written)
//
// The slow-provider variant makes one payment provider slow for the whole run: setup() asks the
// simulator to add SLOW_MS (default 2000, at most 30000) to every operation of SLOW_PROVIDER
// ("secondary", the default, or "payment" for the primary), and teardown() clears the simulator's
// faults again (every fault, so start it with none of your own). Which merchants pay through the
// slow provider is payflow's routing configuration, not this script's: route the noisy merchant
// there with a merchants rule (PAYFLOW_ROUTING_RULES_0_ID=slow, ..._PROVIDER=secondary,
// ..._MERCHANTS=acme) and the others stay on the default provider. SIM is the simulator's base URL
// (default: API, where the in-process simulators answer) and SIM_KEY its bearer key.
//
// Outcomes are counted per merchant: orders_created (201), orders_rate_limited (429, the merchant
// over its API rate limit, which is expected for a noisy merchant and not an error) and
// orders_failed (anything else). A failed order fails the run through a threshold, so k6 exits
// non-zero. With SUMMARY set, handleSummary writes one object per merchant with its rate, those
// three counts and its API p50, p99 and max in milliseconds, for the runner to read.
import http from 'k6/http';
import { Counter } from 'k6/metrics';

const API = __ENV.API || 'http://127.0.0.1:18085';
const SIM = __ENV.SIM || API;
const DURATION = __ENV.DURATION || '30s';
const VARIANT = __ENV.VARIANT || 'steady';

const NAME = /^[a-z0-9][a-z0-9_-]{0,63}$/;
const PROVIDERS = ['payment', 'secondary'];
const OPERATIONS = ['authorize', 'reauthorize', 'capture', 'void', 'refund', 'lookup'];

function parseMerchants(spec) {
  if (!spec) {
    throw new Error('MERCHANTS is required: merchant:api_key:rate,...');
  }
  const seen = new Set();
  return spec.split(',').map((entry) => {
    const parts = entry.trim().split(':');
    if (parts.length !== 3) {
      throw new Error(`MERCHANTS entry "${entry}" is not merchant:api_key:rate`);
    }
    const [name, key, rateText] = parts;
    if (!NAME.test(name)) {
      throw new Error(`merchant "${name}" is not a merchant id`);
    }
    if (seen.has(name)) {
      throw new Error(`merchant ${name} is listed twice`);
    }
    seen.add(name);
    if (!key) {
      throw new Error(`merchant ${name} has no API key`);
    }
    if (!/^[1-9][0-9]*$/.test(rateText)) {
      throw new Error(`merchant ${name} has rate "${rateText}", not a positive whole number`);
    }
    return { name, key, rate: parseInt(rateText, 10) };
  });
}

function slowSettings() {
  if (VARIANT === 'steady') {
    return null;
  }
  if (VARIANT !== 'slow-provider') {
    throw new Error(`VARIANT is "${VARIANT}", not steady or slow-provider`);
  }
  const provider = __ENV.SLOW_PROVIDER || 'secondary';
  if (!PROVIDERS.includes(provider)) {
    throw new Error(`SLOW_PROVIDER is "${provider}", not one of ${PROVIDERS.join(', ')}`);
  }
  const msText = __ENV.SLOW_MS || '2000';
  const ms = /^[0-9]+$/.test(msText) ? parseInt(msText, 10) : NaN;
  if (!(ms >= 1 && ms <= 30000)) {
    throw new Error(`SLOW_MS is "${msText}", not 1 to 30000`);
  }
  if (!__ENV.SIM_KEY) {
    throw new Error('the slow-provider variant needs SIM_KEY, the simulator key');
  }
  return { provider, ms };
}

const MERCHANTS = parseMerchants(__ENV.MERCHANTS);
const SLOW = slowSettings();

function scenarios() {
  const out = {};
  for (const m of MERCHANTS) {
    out[m.name] = {
      executor: 'constant-arrival-rate',
      rate: m.rate,
      timeUnit: '1s',
      duration: DURATION,
      preAllocatedVUs: Math.max(10, Math.ceil(m.rate / 2)),
      maxVUs: Math.max(50, m.rate * 4),
      env: { MERCHANT: m.name },
      tags: { merchant: m.name },
    };
  }
  return out;
}

// A threshold on each merchant's sub-metric is what makes k6 keep it, and so what puts it in
// handleSummary's data. Only orders_failed's can fail.
function thresholds() {
  const out = { orders_failed: ['count==0'] };
  for (const m of MERCHANTS) {
    const tag = `{merchant:${m.name}}`;
    out[`http_req_duration${tag}`] = ['max>=0'];
    out[`orders_created${tag}`] = ['count>=0'];
    out[`orders_rate_limited${tag}`] = ['count>=0'];
    out[`orders_failed${tag}`] = ['count>=0'];
  }
  return out;
}

export const options = {
  discardResponseBodies: true,
  scenarios: scenarios(),
  thresholds: thresholds(),
  summaryTrendStats: ['p(50)', 'p(99)', 'max'],
};

const created = new Counter('orders_created');
const rateLimited = new Counter('orders_rate_limited');
const failed = new Counter('orders_failed');

const KEYS = Object.fromEntries(MERCHANTS.map((m) => [m.name, m.key]));

const body = JSON.stringify({
  items: [
    { sku: 'mug', quantity: 2, unit_amount: 1250 },
    { sku: 'tea', quantity: 1, unit_amount: 800 },
  ],
  currency: 'EUR',
  shipping_address: {
    name: 'Alice Example', line1: '1 Main Street', city: 'Springfield',
    postal_code: '12345', country: 'NL',
  },
  payment_method: 'pm_card_ok',
});

function sim(method, path, payload) {
  const res = http.request(method, `${SIM}/sim/control${path}`, payload && JSON.stringify(payload), {
    headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${__ENV.SIM_KEY}` },
    tags: { name: 'sim_control' },
  });
  if (res.status !== 200 && res.status !== 204) {
    throw new Error(`simulator ${method} ${path}: HTTP ${res.status}`);
  }
}

export function setup() {
  if (SLOW) {
    for (const op of OPERATIONS) {
      sim('PUT', `/faults/${SLOW.provider}.${op}`, { latency_ms: SLOW.ms });
    }
  }
}

export function teardown() {
  if (SLOW) {
    sim('DELETE', '/faults');
  }
}

export default function () {
  const merchant = __ENV.MERCHANT;
  const res = http.post(`${API}/v1/orders`, body, {
    headers: {
      'Content-Type': 'application/json',
      Authorization: `Bearer ${KEYS[merchant]}`,
      'Idempotency-Key': `noisy-${merchant}-${__VU}-${__ITER}-${Date.now()}`,
    },
  });
  if (res.status === 201) {
    created.add(1);
  } else if (res.status === 429) {
    rateLimited.add(1);
  } else {
    failed.add(1);
  }
}

function count(data, name) {
  const m = data.metrics[name];
  return m ? m.values.count : 0;
}

function ms(data, name, stat) {
  const m = data.metrics[name];
  return m && m.values[stat] !== undefined ? Math.round(m.values[stat] * 10) / 10 : null;
}

/** One entry per merchant: its rate, what its requests came to, and its API latency. */
export function perMerchant(data) {
  const out = {};
  for (const m of MERCHANTS) {
    const tag = `{merchant:${m.name}}`;
    out[m.name] = {
      rate: m.rate,
      created: count(data, `orders_created${tag}`),
      rate_limited: count(data, `orders_rate_limited${tag}`),
      failed: count(data, `orders_failed${tag}`),
      api_p50_ms: ms(data, `http_req_duration${tag}`, 'p(50)'),
      api_p99_ms: ms(data, `http_req_duration${tag}`, 'p(99)'),
      api_max_ms: ms(data, `http_req_duration${tag}`, 'max'),
    };
  }
  return out;
}

export function handleSummary(data) {
  const result = {
    variant: VARIANT,
    slow_provider: SLOW ? SLOW.provider : null,
    slow_ms: SLOW ? SLOW.ms : null,
    duration: DURATION,
    merchants: perMerchant(data),
  };
  const lines = Object.entries(result.merchants).map(
    ([name, r]) =>
      `${name.padEnd(12)} ${String(r.rate).padStart(5)}/s  created ${r.created}  ` +
      `rate_limited ${r.rate_limited}  failed ${r.failed}  ` +
      `api p50 ${r.api_p50_ms} ms  p99 ${r.api_p99_ms} ms`,
  );
  const out = { stdout: `${lines.join('\n')}\n` };
  if (__ENV.SUMMARY) {
    out[__ENV.SUMMARY] = `${JSON.stringify(result, null, 2)}\n`;
  }
  return out;
}

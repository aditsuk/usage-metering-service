import http from 'k6/http';
import { Counter, Trend } from 'k6/metrics';
import { SharedArray } from 'k6/data';
import { randomBytes } from 'k6/crypto';

const config = JSON.parse(open(__ENV.BENCHMARK_STAGE));
const tenants = new SharedArray('tenants', () => Object.entries(JSON.parse(open(__ENV.TENANTS_FILE))));
const keys = Object.fromEntries(tenants);
const inserted = new Counter('events_inserted');
const duplicates = new Counter('events_duplicate');
const attempted = new Counter('events_attempted');
const invalid = new Counter('invalid_responses');
const duplicateMismatch = new Counter('duplicate_pair_mismatch');
const timings = Object.fromEntries(
  ['app', 'pool_acquire', 'pool_busy', 'db_roundtrip'].map((name) => [name, new Trend(name)]),
);
const base = config.base_url;
const end = Date.parse(config.read_end);
const day = 86400000;
const pick = (items) => items[Math.floor(Math.random() * items.length)];

export const options = {
  scenarios: Object.fromEntries(config.scenarios.map((spec) => [
    spec.name, {
      executor: 'constant-arrival-rate',
      exec: spec.kind,
      rate: spec.rate,
      timeUnit: `${spec.unit}s`,
      duration: `${config.duration}s`,
      gracefulStop: `${config.request_timeout + 1}s`,
      preAllocatedVUs: spec.vus,
      maxVUs: spec.vus,
      env: { CASE: spec.case, SIZE: String(spec.batch), COHORT: spec.cohort },
      tags: { workload: spec.name },
    },
  ])),
  systemTags: ['name', 'status', 'method', 'scenario'],
  discardResponseBodies: true,
  noConnectionReuse: false,
  maxRedirects: 0,
  batchPerHost: 2,
  thresholds: config.smoke ? {
    http_req_failed: ['rate==0'],
    invalid_responses: ['count==0'],
    duplicate_pair_mismatch: ['count==0'],
    dropped_iterations: ['count==0'],
    events_inserted: ['count>0'],
    events_duplicate: ['count>0'],
  } : {},
};

function tenant() {
  if (__ENV.COHORT === 'heavy') return ['enterprise', keys.enterprise[0]];
  if (__ENV.COHORT === 'small') return ['small', pick(keys.small)];
  const draw = Math.random();
  const cohort = draw < 0.30 ? 'enterprise' : draw < 0.70 ? 'medium' : 'small';
  return [cohort, pick(keys[cohort])];
}

function params(tenant, endpoint, testCase, body = false) {
  return {
    headers: { 'X-API-Key': tenant[1], 'Content-Type': 'application/json' },
    tags: { name: endpoint, cohort: tenant[0], variant: testCase },
    timeout: `${config.request_timeout}s`,
    responseType: body ? 'text' : 'none',
  };
}

function recordTiming(response, tags) {
  const header = response.headers['Server-Timing'] || '';
  for (const field of header.split(',')) {
    const match = field.trim().match(/^(app|pool_acquire|pool_busy|db_roundtrip);(?:dur=|desc=")([0-9.]+)/);
    if (match) timings[match[1]].add(Number(match[2]), tags);
  }
}

function uuid() {
  const bytes = new Uint8Array(randomBytes(16));
  bytes[6] = (bytes[6] & 15) | 64;
  bytes[8] = (bytes[8] & 63) | 128;
  const h = Array.from(bytes, (b) => b.toString(16).padStart(2, '0')).join('');
  return `${h.slice(0, 8)}-${h.slice(8, 12)}-${h.slice(12, 16)}-${h.slice(16, 20)}-${h.slice(20)}`;
}

function event() {
  const kind = Math.random();
  const type = kind < 0.50 ? 1 : kind < 0.75 ? 2 : kind < 0.90 ? 3 : kind < 0.97 ? 4 : 5;
  const caps = [10, 7200, 1048576, 1048576, 5];
  let quantity = 1 + Math.floor(Math.random() * caps[type - 1]);
  if (type === 3 || type === 4) quantity *= 1024;
  const when = config.write_history_days
    ? end - 1 - Math.floor(Math.random() * config.write_history_days * day) : Date.now();
  return {
    event_id: uuid(), occurred_at: new Date(when).toISOString(), event_type: type, quantity,
    metadata: Math.random() < 0.3 ? { source: 'benchmark', region: pick(['us', 'eu', 'apac']) } : null,
  };
}

function recordWrite(response, tags, count) {
  recordTiming(response, tags);
  if (response.status !== 200) return null;
  let result;
  try { result = response.json(); } catch (_) { result = null; }
  if (!result || result.received !== count || !Number.isInteger(result.inserted)
      || !Number.isInteger(result.duplicates) || result.inserted < 0 || result.duplicates < 0
      || result.inserted + result.duplicates !== count) {
    invalid.add(1, tags);
    return null;
  }
  invalid.add(0, tags);
  inserted.add(result.inserted, tags);
  duplicates.add(result.duplicates, tags);
  return result;
}

export function write() {
  const selected = tenant();
  const count = Number(__ENV.SIZE);
  const endpoint = count === 1 ? 'POST /v1/events' : 'POST /v1/events/batch';
  const request = params(selected, endpoint, count === 1 ? 'single' : `batch-${count}`, true);
  const payload = count === 1 ? event() : { events: Array.from({ length: count }, event) };
  attempted.add(count, request.tags);
  recordWrite(http.post(base + endpoint.slice(5), JSON.stringify(payload), request), request.tags, count);
}

export function duplicate() {
  const request = params(tenant(), 'POST /v1/events', 'concurrent-duplicate', true);
  const body = JSON.stringify(event());
  const message = ['POST', base + '/v1/events', body, request];
  attempted.add(2, request.tags);
  const results = http.batch([message, message]).map((r) => recordWrite(r, request.tags, 1));
  duplicateMismatch.add(results.every(Boolean) && results[0].inserted + results[1].inserted === 1 ? 0 : 1, request.tags);
}

export function read() {
  let testCase = __ENV.CASE;
  if (testCase === 'mix') {
    testCase = Math.random() < 0.5 ? 'list' : `summary-${pick(config.summary_days)}`;
  }
  const listing = testCase === 'list';
  const days = listing ? config.list_days : Number(testCase.split('-')[1]);
  const path = listing ? '/v1/events' : '/v1/usage/summary';
  const query = `from=${encodeURIComponent(new Date(end - days * day).toISOString())}`
    + `&to=${encodeURIComponent(config.read_end)}`
    + (listing ? `&limit=${config.page_size}` : '&granularity=day');
  const request = params(tenant(), `GET ${path}`, listing ? `list-${days}d` : `${testCase}d`, config.smoke);
  const response = http.get(`${base}${path}?${query}`, request);
  recordTiming(response, request.tags);
  if (config.smoke && response.status === 200) {
    let valid = false;
    try { valid = Array.isArray(response.json(listing ? 'events' : 'buckets')); } catch (_) { /* Invalid JSON. */ }
    invalid.add(valid ? 0 : 1, request.tags);
  }
}

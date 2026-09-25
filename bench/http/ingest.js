// End-to-end load test of the claims API with plain k6 (no extension needed).
//
// Two scenarios run together:
//   ingest  - constant arrival rate of POST /v1/claims (RATE per second for DURATION). An open
//             model: k6 starts requests on schedule even if the API slows down, so latency
//             problems show up as latency instead of quietly lowering the request rate.
//   e2e     - a few probes per second that submit a claim and poll GET /v1/claims/{id} until the
//             decision is in Postgres: HTTP -> Kafka -> adjudicator -> Postgres.
//
//   k6 run -e RATE=1000 -e DURATION=60s bench/http/ingest.js

import http from "k6/http";
import { check, sleep } from "k6";
import { Counter, Trend } from "k6/metrics";

const BASE = __ENV.BASE_URL || "http://localhost:8090";
const RATE = parseInt(__ENV.RATE || "500");
const DURATION = __ENV.DURATION || "60s";
const RESULTS = __ENV.RESULTS_DIR || "bench/results";

const e2e = new Trend("claim_end_to_end", true);
const e2eTimeouts = new Counter("claim_end_to_end_timeouts");

export const options = {
  scenarios: {
    ingest: {
      executor: "constant-arrival-rate",
      rate: RATE,
      timeUnit: "1s",
      duration: DURATION,
      preAllocatedVUs: 100,
      maxVUs: 1000,
      exec: "ingest",
    },
    e2e: { executor: "constant-arrival-rate", rate: 5, timeUnit: "1s", duration: DURATION, preAllocatedVUs: 20, exec: "probe" },
  },
  thresholds: {
    "http_req_failed{scenario:ingest}": ["rate<0.001"],
    "http_req_duration{scenario:ingest}": ["p(95)<100", "p(99)<250"],
    claim_end_to_end: ["p(95)<1000"],
    dropped_iterations: ["count<10"],
  },
  summaryTrendStats: ["avg", "med", "p(95)", "p(99)", "max"],
};

const CODES = ["99213", "99214", "80053", "71046", "70553"];

function claimBody() {
  const n = Math.floor(Math.random() * 10000);
  return JSON.stringify({
    member_id: `M${String(n).padStart(6, "0")}`,
    provider_id: `P${n % 50}`,
    external_claim_id: `${__VU}-${__ITER}-${Date.now()}-${Math.random()}`,
    procedure_code: CODES[n % CODES.length],
    billed_cents: 5000 + (n % 20) * 1000,
    service_date: `2026-0${1 + (n % 9)}-${String(1 + (n % 28)).padStart(2, "0")}`,
  });
}

const params = { headers: { "Content-Type": "application/json" } };

export function ingest() {
  const res = http.post(`${BASE}/v1/claims`, claimBody(), { ...params, tags: { name: "POST /v1/claims" } });
  check(res, { "202 accepted": (r) => r.status === 202 });
}

export function probe() {
  const started = Date.now();
  const res = http.post(`${BASE}/v1/claims`, claimBody(), { ...params, tags: { name: "POST /v1/claims (probe)" } });
  if (res.status !== 202) return;
  const id = res.json("claim_id");
  for (let i = 0; i < 100; i++) {
    const got = http.get(`${BASE}/v1/claims/${id}`, { tags: { name: "GET /v1/claims/{id}" }, responseCallback: http.expectedStatuses(200, 404) });
    if (got.status === 200) {
      e2e.add(Date.now() - started);
      return;
    }
    sleep(0.02);
  }
  e2eTimeouts.add(1);
}

export function handleSummary(data) {
  const m = data.metrics;
  const ingestDur = m["http_req_duration{scenario:ingest}"] || m.http_req_duration;
  const fmt = (v) => v.toFixed(1);
  const md =
    `Open-model load: ${RATE} POST /v1/claims per second for ${DURATION}, plus 5 end-to-end probes per second.\n\n` +
    `| metric | value |\n|---|---:|\n` +
    `| requests completed | ${m.iterations.values.count.toLocaleString()} |\n` +
    `| failed requests | ${(m.http_req_failed.values.rate * 100).toFixed(3)}% |\n` +
    `| dropped iterations (k6 couldn't keep up) | ${m.dropped_iterations ? m.dropped_iterations.values.count : 0} |\n` +
    `| POST p50 / p95 / p99 ms | ${fmt(ingestDur.values.med)} / ${fmt(ingestDur.values["p(95)"])} / ${fmt(ingestDur.values["p(99)"])} |\n` +
    `| end-to-end (HTTP -> Kafka -> Postgres) p50 / p95 / p99 ms | ${fmt(m.claim_end_to_end.values.med)} / ${fmt(m.claim_end_to_end.values["p(95)"])} / ${fmt(m.claim_end_to_end.values["p(99)"])} |\n`;
  return { [`${RESULTS}/http-${RATE}.md`]: md, [`${RESULTS}/http.json`]: JSON.stringify(data), stdout: md };
}

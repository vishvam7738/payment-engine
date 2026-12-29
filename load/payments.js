// Sends new payments and measures how long the API takes to accept them. Run it
// with `make load`, which also measures how fast they are finished.
//
//   make load              300 new payments every second, for 30 seconds
//   make load RATE=1000    1000 every second
//   make load VUS=32       32 callers, each sending its next payment as soon as
//                          the last one is accepted: the most the API can take
import http from "k6/http";
import { check } from "k6";
import exec from "k6/execution";

const url = __ENV.API_URL || "http://api:8085";
const callers = Number(__ENV.VUS || 0);
const rate = Number(__ENV.RATE || 300);
const duration = __ENV.DURATION || "30s";

export const options = {
  scenarios: {
    payments: callers
      ? { executor: "constant-vus", vus: callers, duration }
      : { executor: "constant-arrival-rate", rate, timeUnit: "1s", duration, preAllocatedVUs: 200, maxVUs: 2000 },
  },
  thresholds: {
    checks: ["rate==1"], // every single payment must be accepted
    "http_req_duration{name:pay}": ["max>=0"], // always true: makes k6 measure payments on their own
  },
  summaryTrendStats: ["med", "p(95)", "p(99)", "max"],
};

// Only the lines that matter, read by scripts/load.sh.
export function handleSummary({ metrics }) {
  const pay = metrics["http_req_duration{name:pay}"].values;
  const ms = (name) => `${pay[name].toFixed(1)} ms`;
  const { count, rate: perSecond } = metrics.iterations.values;
  return {
    stdout: `Accepted   ${count} payments, ${perSecond.toFixed(0)} a second (${metrics.checks.values.fails} not accepted)
           half within ${ms("med")}, 95% within ${ms("p(95)")}, 99% within ${ms("p(99)")}
`,
  };
}

const headers = { "Content-Type": "application/json" };

function openAccounts(count, name, balance) {
  const body = JSON.stringify({ name, opening_balance: balance });
  const requests = Array.from({ length: count }, () => ["POST", `${url}/v1/accounts`, body, { headers }]);
  return http.batch(requests).map((r) => r.json("id"));
}

export function setup() {
  return { customers: openAccounts(500, "Load customer", 1_000_000_000), merchants: openAccounts(50, "Load shop", 0), run: Date.now() };
}

const pick = (list) => list[Math.floor(Math.random() * list.length)];

export default function ({ customers, merchants, run }) {
  const res = http.post(
    `${url}/v1/payments`,
    JSON.stringify({ customer_id: pick(customers), merchant_id: pick(merchants), amount: 100, description: "Load test" }),
    { headers: { ...headers, "Idempotency-Key": `load-${run}-${exec.scenario.iterationInTest}` }, tags: { name: "pay" } },
  );
  check(res, { accepted: (r) => r.status === 202 });
}

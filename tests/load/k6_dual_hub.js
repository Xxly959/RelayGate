import http from 'k6/http';
import { check, sleep } from 'k6';
import { Counter } from 'k6/metrics';

const BASE_URL = (__ENV.BASE_URL || 'http://nginx').replace(/\/+$/, '');

export const hub1Hits = new Counter('hub1_hits');
export const hub2Hits = new Counter('hub2_hits');
export const idempotencyReplaysOk = new Counter('idempotency_replays_ok');
export const conflict409Ok = new Counter('conflict_409_ok');
export const proxy401Ok = new Counter('proxy_401_ok');
export const unexpected5xx = new Counter('unexpected_5xx');

export const options = {
  scenarios: {
    dual_hub_health: {
      executor: 'constant-vus',
      vus: 5,
      duration: '30s',
      exec: 'dualHubHealth',
    },
    write_and_idempotency: {
      executor: 'ramping-vus',
      startVUs: 0,
      stages: [
        { duration: '5s', target: 10 },
        { duration: '20s', target: 10 },
        { duration: '5s', target: 0 },
      ],
      exec: 'writeAndIdempotency',
    },
    console_reads: {
      executor: 'ramping-vus',
      startVUs: 0,
      stages: [
        { duration: '5s', target: 15 },
        { duration: '20s', target: 15 },
        { duration: '5s', target: 0 },
      ],
      exec: 'consoleReads',
    },
    proxy_redis_lua: {
      executor: 'constant-vus',
      vus: 10,
      duration: '30s',
      exec: 'proxyRedisLua',
    },
  },
  thresholds: {
    unexpected_5xx: ['count==0'],
    http_req_failed: ['rate<0.01'],
    checks: ['rate>0.99'],
    hub1_hits: ['count>0'],
    hub2_hits: ['count>0'],
    'http_req_duration{scenario:dual_hub_health}': ['p(95)<200'],
    'http_req_duration{scenario:proxy_redis_lua}': ['p(95)<200'],
    'http_req_duration{scenario:write_and_idempotency}': ['p(95)<1500'],
    'http_req_duration{scenario:console_reads}': ['p(95)<1500'],
  },
};

function track5xx(res) {
  if (res.status >= 500 || res.status === 0) {
    unexpected5xx.add(1);
  }
}

export function dualHubHealth() {
  const rHealth = http.get(`${BASE_URL}/healthz`);
  track5xx(rHealth);
  let inst = '';
  try {
    inst = rHealth.json('hub_instance_id') || '';
  } catch (_) {}
  if (inst === 'hub-1') hub1Hits.add(1);
  if (inst === 'hub-2') hub2Hits.add(1);
  check(rHealth, {
    'healthz 200': (r) => r.status === 200,
    'healthz has hub instance': () => inst === 'hub-1' || inst === 'hub-2',
  });

  const rReady = http.get(`${BASE_URL}/readyz`);
  track5xx(rReady);
  check(rReady, {
    'readyz 200': (r) => r.status === 200,
    'readyz ok & runner>=1': (r) => {
      try {
        const b = r.json();
        return (
          b.status === 'ok' &&
          b.components &&
          b.components.db === 'ok' &&
          b.components.redis === 'ok' &&
          Number(b.components.runners_online || 0) >= 1
        );
      } catch (_) {
        return false;
      }
    },
  });
  sleep(0.1);
}

export function writeAndIdempotency() {
  const idemKey = `k6-${__VU}-${__ITER}-${Date.now()}`;
  const basePayload = {
    template_name: 'standard-delivery',
    template_version: 1,
    objective: `k6 load run ${__VU}-${__ITER}`,
    acceptance_criteria: ['deliverable.py --check exits 0'],
    draft_harness: 'mock',
    review_harness: 'mock',
    node_scenario_overrides: { draft: 'pass' },
  };
  const headers = {
    'Content-Type': 'application/json',
    'Idempotency-Key': idemKey,
  };

  const r1 = http.post(`${BASE_URL}/api/runs`, JSON.stringify(basePayload), { headers });
  track5xx(r1);
  let runId = '';
  try {
    runId = r1.json('id') || '';
  } catch (_) {}
  check(r1, {
    'create run 201': (r) => r.status === 201 && runId.length > 0,
  });

  const r2 = http.post(`${BASE_URL}/api/runs`, JSON.stringify(basePayload), { headers });
  track5xx(r2);
  let replayId = '';
  try {
    replayId = r2.json('id') || '';
  } catch (_) {}
  const replayOk = r2.status === 201 && runId.length > 0 && replayId === runId;
  if (replayOk) idempotencyReplaysOk.add(1);
  check(r2, {
    'idempotent replay 201 same id': () => replayOk,
  });

  const conflictPayload = Object.assign({}, basePayload, {
    objective: `${basePayload.objective} CONFLICT`,
  });
  const r3 = http.post(`${BASE_URL}/api/runs`, JSON.stringify(conflictPayload), {
    headers,
    responseCallback: http.expectedStatuses(409),
  });
  track5xx(r3);
  if (r3.status === 409) conflict409Ok.add(1);
  check(r3, {
    'idempotency conflict 409': (r) => r.status === 409,
  });

  if (runId) {
    const r4 = http.get(`${BASE_URL}/api/runs/${encodeURIComponent(runId)}`);
    track5xx(r4);
    check(r4, {
      'get run 200 matches id': (r) => {
        try {
          return r.status === 200 && r.json('id') === runId;
        } catch (_) {
          return false;
        }
      },
    });
  }
  sleep(0.25);
}

export function consoleReads() {
  for (const path of ['/api/templates', '/api/runners', '/api/runs']) {
    const res = http.get(`${BASE_URL}${path}`);
    track5xx(res);
    check(res, {
      [`GET ${path} 200`]: (r) => r.status === 200,
    });
  }
  sleep(0.2);
}

export function proxyRedisLua() {
  const res = http.post(
    `${BASE_URL}/proxy/v1/chat/completions`,
    JSON.stringify({ messages: [{ role: 'user', content: 'ping' }] }),
    {
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer rgp_k6_invalid_${__VU}_${__ITER}`,
      },
      responseCallback: http.expectedStatuses(401),
    }
  );
  track5xx(res);
  if (res.status === 401) proxy401Ok.add(1);
  check(res, {
    'proxy invalid token 401': (r) => r.status === 401,
  });
  sleep(0.05);
}

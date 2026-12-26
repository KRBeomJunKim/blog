// k6 부하 시나리오: CPU-bound / mem-bound / IO-bound 워크로드 비교용.
//
// 세 시나리오를 한 번의 실행으로 순차(startTime 분리)로 돌려, 각 워크로드가
// 동일한 부하 패턴(constant-arrival-rate, RPS 고정)에서 어떻게 다르게
// 동작하는지를 한 summary에 비교 가능한 형태로 출력한다.
//
// ─ 사용법 ───────────────────────────────────────────────────────────────
//   # 기본: workers=1로 띄운 서버에 RPS=2를 강제
//   k6 run loadtest/scenarios.js
//
//   # 매개변수 조정
//   k6 run -e BASE=http://localhost:8080 -e RPS=4 -e DURATION=30s \
//          -e SUM_N=2000000000 -e MEM_N=10000000 -e FETCH_DELAY=1 \
//          loadtest/scenarios.js
//
//   # 한 시나리오만 — 다른 두 개는 더미 startTime으로 밀어내거나
//   # k6의 --scenario 플래그로 선택
//   k6 run --scenario cpu_bound loadtest/scenarios.js
//
// ─ 권장 비교 ──────────────────────────────────────────────────────────
//   1) workers=1 + RPS=2  → CPU/Mem이 워커 1개에 막혀 큐잉/tail 폭증.
//                           IO는 같은 EL 위에서 동시에 흘려보내 평탄.
//   2) workers=4 + RPS=4  → CPU/Mem은 4 워커로 분산 처리, IO는 그대로 여유.
//   3) workers=1 + RPS=8  → 의도적 과부하. CPU/Mem은 timeout 다발, IO는 견딤.
//
// 서버 기동 예:
//   java -Dworkers=1 -cp ... my.zollin.async.Server
//
// ─ 측정 메트릭 ─────────────────────────────────────────────────────────
// 각 요청에 tags={workload: cpu|mem|io}를 붙이고, thresholds에 등록하여
// http_req_duration{workload:cpu} 같은 sub-metric을 summary에 자동 노출.
// 임계값은 PASS 판정용이 아니라 "summary에 보이게 하는 트릭"으로 느슨하게 잡음.

import http from 'k6/http';
import { check } from 'k6';

const BASE = __ENV.BASE_URL || __ENV.BASE || 'http://localhost:8080';
const RPS = parseInt(__ENV.RPS || '100');
const DURATION = __ENV.DURATION || '20s';
const GAP = parseInt(__ENV.GAP || '5'); // 시나리오 사이 간격(초)

// 고RPS 매개변수 — RPS=100에서 CPU/Mem은 한계의 3배 초과로 큐 누적,
// IO는 EL 비점유라 평탄. 워크로드 종류 차이가 두 자릿수 배율로 벌어진다.
//   /sum?n=1e8     ≈ 30ms/req    (CPU 100%, EL 점유, 한계 ~33 RPS)
//   /mem?n=2e6     ≈ 30ms/req    (DRAM stall, EL 점유)
//   /fetch?delay=1 ≈ 1.1s/req    (외부 응답 대기, EL 비차단; inflight 100+ 가능)
const SUM_N = __ENV.SUM_N || '100000000';
const MEM_N = __ENV.MEM_N || '2000000';
const FETCH_DELAY = __ENV.FETCH_DELAY || '1';

// /mixed (현실적 혼합) — fetch 비중을 압도적으로 키워 "현실적 핸들러는 EL 비점유
// 시간이 길다 → RPS=100도 견딘다"를 보여준다. EL 점유 비율 ~0.5%.
//   mem=5e5 (~5-10ms) + sum=5e7 (~15ms) + delay=3s (~3.1s) ≈ 3.13s/req
//   EL 점유 ~25ms × 100 RPS = 2.5s/s → 2 코어 한도 안. 나머지 ~99%는 idle.
const MIXED_MEM_N = __ENV.MIXED_MEM_N || '500000';
const MIXED_SUM_N = __ENV.MIXED_SUM_N || '50000000';
const MIXED_FETCH_DELAY = __ENV.MIXED_FETCH_DELAY || '3';

// 큐가 너무 늘어지면 통계가 한쪽으로 쏠리니 RPS=100에선 timeout을 줄여 컷.
const REQ_TIMEOUT = __ENV.REQ_TIMEOUT || '60s';

const DURATION_SEC = parseDurationSeconds(DURATION);
const COMMON = {
  executor: 'constant-arrival-rate',
  rate: RPS,
  timeUnit: '1s',
  duration: DURATION,
  // 평균 응답 ~3s + mixed inflight ~310개 커버. RPS×TIMEOUT 풀 산정은 RPS=100에서
  // VU 6000+개를 만들어 k6 OOM이 난다.
  preAllocatedVUs: Math.max(100, RPS * 5),
  maxVUs: Math.max(500, RPS * 15),
};

export const options = {
  scenarios: {
    cpu_bound: {
      ...COMMON,
      exec: 'cpuBound',
      startTime: '0s',
      tags: { workload: 'cpu' },
    },
    mem_bound: {
      ...COMMON,
      exec: 'memBound',
      startTime: `${DURATION_SEC + GAP}s`,
      tags: { workload: 'mem' },
    },
    io_bound: {
      ...COMMON,
      exec: 'ioBound',
      startTime: `${2 * DURATION_SEC + 2 * GAP}s`,
      tags: { workload: 'io' },
    },
    mixed_realistic: {
      ...COMMON,
      exec: 'mixedRealistic',
      startTime: `${3 * DURATION_SEC + 3 * GAP}s`,
      tags: { workload: 'mixed' },
    },
  },
  thresholds: {
    // sub-metric을 summary에 노출하기 위한 등록. 임계값은 의도적으로 느슨.
    'http_req_duration{workload:cpu}':   ['p(50)>=0', 'p(95)>=0', 'p(99)>=0'],
    'http_req_duration{workload:mem}':   ['p(50)>=0', 'p(95)>=0', 'p(99)>=0'],
    'http_req_duration{workload:io}':    ['p(50)>=0', 'p(95)>=0', 'p(99)>=0'],
    'http_req_duration{workload:mixed}': ['p(50)>=0', 'p(95)>=0', 'p(99)>=0'],
    'http_req_failed{workload:cpu}':     ['rate>=0'],
    'http_req_failed{workload:mem}':     ['rate>=0'],
    'http_req_failed{workload:io}':      ['rate>=0'],
    'http_req_failed{workload:mixed}':   ['rate>=0'],
    // 만약 PASS/FAIL 시그널이 필요하면 위 라인을 다음과 같이 교체:
    //   'http_req_failed{workload:cpu}': ['rate<0.05'],
    //   'http_req_duration{workload:cpu}': ['p(95)<5000'],
  },
  // 모든 시나리오의 모든 요청에 자동 부착되는 공통 태그
  tags: { run: __ENV.RUN_TAG || 'default' },
};

export function cpuBound() {
  const r = http.get(`${BASE}/sum?n=${SUM_N}`, {
    tags: { workload: 'cpu' },
    timeout: REQ_TIMEOUT,
  });
  check(r, { 'cpu 200': (resp) => resp.status === 200 });
}

export function memBound() {
  const r = http.get(`${BASE}/mem?n=${MEM_N}`, {
    tags: { workload: 'mem' },
    timeout: REQ_TIMEOUT,
  });
  check(r, { 'mem 200': (resp) => resp.status === 200 });
}

export function ioBound() {
  const r = http.get(`${BASE}/fetch?delay=${FETCH_DELAY}`, {
    tags: { workload: 'io' },
    timeout: REQ_TIMEOUT,
  });
  check(r, { 'io 200': (resp) => resp.status === 200 });
}

export function mixedRealistic() {
  const url = `${BASE}/mixed?mem=${MIXED_MEM_N}&sum=${MIXED_SUM_N}&delay=${MIXED_FETCH_DELAY}`;
  const r = http.get(url, {
    tags: { workload: 'mixed' },
    timeout: REQ_TIMEOUT,
  });
  check(r, { 'mixed 200': (resp) => resp.status === 200 });
}

function parseDurationSeconds(s) {
  // "30s" / "2m" / "1h" → seconds. k6 옵션은 string인데 산수를 위해 숫자가 필요.
  const m = String(s).trim().match(/^(\d+)\s*(s|m|h)?$/);
  if (!m) throw new Error(`bad DURATION: ${s}`);
  const n = parseInt(m[1]);
  switch (m[2] || 's') {
    case 's': return n;
    case 'm': return n * 60;
    case 'h': return n * 3600;
  }
}

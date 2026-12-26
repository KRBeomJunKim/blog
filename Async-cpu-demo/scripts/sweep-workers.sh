#!/usr/bin/env bash
# WORKERS 1..8 sweep × RUNS회. cpu/mem/io 3축 시나리오.
# 결과: results/k6-w<W>-r<R>.json
#
# 환경변수 override:
#   RUNS         반복 횟수 (default 3)
#   WORKER_LIST  워커 수 목록 (default "1 2 3 4 5 6 7 8")
#   RPS_VALUE    k6-job.yaml 의 RPS env 값 강제 치환 (default: yaml 그대로)
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
mkdir -p results

RUNS="${RUNS:-3}"
WORKER_LIST="${WORKER_LIST:-1 2 3 4 5 6 7 8}"
RPS_VALUE="${RPS_VALUE:-}"

# yaml 의 `- name: <KEY>` 다음 줄 value 를 awk 로 치환. (BSD sed 의 {n;...} 호환 회피)
override_env() {
  local key="$1" val="$2"
  awk -v key="$key" -v val="$val" '
    $0 ~ "^[[:space:]]*- name: " key "$" {
      print
      getline
      sub(/value: "[^"]*"/, "value: \"" val "\"")
      print
      next
    }
    { print }
  '
}

build_manifest() {
  local w="$1"
  local content
  content=$(cat k8s/k6-job.yaml)
  [[ -n "${RPS_VALUE:-}"               ]] && content=$(echo "$content" | override_env "RPS"               "$RPS_VALUE")
  [[ -n "${GAP_VALUE:-}"               ]] && content=$(echo "$content" | override_env "GAP"               "$GAP_VALUE")
  [[ -n "${SUM_N_VALUE:-}"             ]] && content=$(echo "$content" | override_env "SUM_N"             "$SUM_N_VALUE")
  [[ -n "${MEM_N_VALUE:-}"             ]] && content=$(echo "$content" | override_env "MEM_N"             "$MEM_N_VALUE")
  [[ -n "${FETCH_DELAY_VALUE:-}"       ]] && content=$(echo "$content" | override_env "FETCH_DELAY"       "$FETCH_DELAY_VALUE")
  [[ -n "${MIXED_MEM_N_VALUE:-}"       ]] && content=$(echo "$content" | override_env "MIXED_MEM_N"       "$MIXED_MEM_N_VALUE")
  [[ -n "${MIXED_SUM_N_VALUE:-}"       ]] && content=$(echo "$content" | override_env "MIXED_SUM_N"       "$MIXED_SUM_N_VALUE")
  [[ -n "${MIXED_FETCH_DELAY_VALUE:-}" ]] && content=$(echo "$content" | override_env "MIXED_FETCH_DELAY" "$MIXED_FETCH_DELAY_VALUE")
  echo "$content" | sed "s/__WORKERS__/$w/g"
}

restart_server() {
  kubectl rollout restart deployment/async-cpu-demo >/dev/null
  kubectl rollout status deployment/async-cpu-demo --timeout=180s >/dev/null
  sleep 10  # JVM 클래스 로딩/JIT 초기화 마무리 시간
  warmup_jvm
}

# JVM JIT 워밍업: 가벼운 부하로 hot path 컴파일 트리거.
# 매 워크로드 한 번씩 호출해 cpu/mem/io/mixed 코드 경로 모두 워밍.
warmup_jvm() {
  cat <<'WARMUP_EOF' | kubectl apply -f - >/dev/null 2>&1
apiVersion: batch/v1
kind: Job
metadata:
  name: warmup
spec:
  backoffLimit: 0
  ttlSecondsAfterFinished: 60
  template:
    spec:
      restartPolicy: Never
      containers:
        - name: curl
          image: curlimages/curl:latest
          args:
            - sh
            - -c
            - |
              # 4 워크로드 × 50회 = 200 req. JIT C1 충분 + C2 trigger.
              # 동시 호출 (워크로드별 8 parallel) 로 단축 — JIT 워밍업이 목적이지 latency 측정 아님.
              warm() {
                url="$1"; n="$2"
                for i in $(seq 1 "$n"); do
                  curl -sS --max-time 30 -o /dev/null "$url" &
                  if [ $((i % 8)) -eq 0 ]; then wait; fi
                done
                wait
              }
              warm "http://async-cpu-demo:8080/sum?n=100000000" 50
              warm "http://async-cpu-demo:8080/mem?n=2000000" 50
              warm "http://async-cpu-demo:8080/fetch?delay=1" 50
              warm "http://async-cpu-demo:8080/mixed?mem=1000000&sum=50000000&delay=1" 50
WARMUP_EOF
  kubectl wait --for=condition=complete --timeout=180s job/warmup >/dev/null 2>&1 || true
  kubectl delete job warmup --ignore-not-found >/dev/null 2>&1 || true
}

for w in $WORKER_LIST; do
  echo "================ WORKERS=$w ================"
  kubectl set env deployment/async-cpu-demo WORKERS="$w" >/dev/null
  kubectl rollout status deployment/async-cpu-demo --timeout=180s
  sleep 3
  echo "  warming up JVM..."
  warmup_jvm

  for r in $(seq 1 "$RUNS"); do
    echo "--- run $r/$RUNS ---"

    # 매 run 시작 전 server restart (이전 run 큐 잔존 청소)
    # 첫 run 은 위에서 set env 로 이미 fresh 라 skip
    if [[ "$r" -gt 1 ]]; then
      restart_server
    fi

    kubectl delete job k6-load --ignore-not-found >/dev/null 2>&1 || true
    build_manifest "$w" | kubectl apply -f - >/dev/null

    kubectl wait --for=condition=complete --timeout=1800s job/k6-load >/dev/null

    kubectl logs job/k6-load \
      | sed -n '/===K6_JSON_BEGIN===/,/===K6_JSON_END===/p' \
      | sed '1d;$d' > "results/k6-w${w}-r${r}.json"

    python3 - "results/k6-w${w}-r${r}.json" <<'PY'
import json, sys
d = json.load(open(sys.argv[1]))
def p(k): return f"{d[k]['p99']:.1f}" if d[k].get('p99') is not None else "n/a"
def m(k): return f"mixed p99={p('mixed')}ms" if 'mixed' in d else ""
print(f"  rps={d.get('rps')}  cpu={p('cpu')}  mem={p('mem')}  io={p('io')}  mixed={p('mixed')}  reqs={d.get('http_reqs')}  failed={d.get('failed')}")
PY
  done
done

echo "=== plot ==="
uv run --quiet --with matplotlib scripts/plot.py

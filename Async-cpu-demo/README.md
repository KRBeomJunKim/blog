# 비동기 서버의 스레드 수 실험

CPU 2개짜리 Netty 서버에서 이벤트 루프 스레드 수를 바꿔 가며, 작업 종류마다 처리량과 지연이 어떻게 달라지는지 잰다.

## 글

- [비동기 서버의 동작과 주의사항](https://sleepy-developer.tistory.com/60) — 「가장 이상적인 스레드의 개수는 몇개일까?」의 실험

| 글의 Case | 경로 | 코드 |
|---|---|---|
| 1. CPU | `/sum` | `workload/SumWorkload.java` |
| 2. Memory | `/mem` | `workload/MemWorkload.java` |
| 3. IO | `/fetch` | `workload/FetchWorkload.java` |
| 4. Mixed | `/mixed` | `DemoHandler.java` 의 `handleMixed` |

## 환경

- JDK 21, Netty 4.2, k6 0.54
- 쿠버네티스 파드 하나(CPU 2, 메모리 8GB), `c5a.2xlarge` 노드
- 초당 요청 8개, 작업마다 20초씩 3번. 재기 전에 작업마다 50번씩 미리 부른다

## 실행

```bash
docker build -t async-cpu-demo:v4 .    # 클러스터가 받을 수 있는 이름으로 바꾸고 k8s/app.yaml 의 image 도 맞춘다
kubectl apply -f k8s/app.yaml
RPS_VALUE=8 WORKER_LIST="1 2 3 4" ./scripts/sweep-workers.sh
```

- 결과 JSON 과 그래프가 `results/` 에 생긴다. 그래프는 `uv` 로 `scripts/plot.py` 를 돌려 그린다.
- 작업 하나의 크기는 `SUM_N_VALUE` · `MEM_N_VALUE` · `MIXED_*_VALUE` 로 바꾼다. 글의 결과를 낸 크기는 기록에 남아 있지 않아, 기본값으로 돌리면 수치가 다를 수 있다.
- IO · Mixed 작업의 요청은 글과 다르다. 글의 IO 작업은 `httpbin.org/delay/1` 을 한 번 부르지만, `k8s/k6-job.yaml` 은 `jsonplaceholder.typicode.com` 을 차례로 20번 부른다(`FETCH_COUNT`). 글의 그래프를 잰 뒤에 스크립트를 고쳤고, 그래프를 어느 쪽으로 쟀는지는 기록에 남아 있지 않다. `httpbin.org` 를 부르는 앞선 시나리오는 `loadtest/scenarios.js` 다.
- 두 작업 모두 바깥으로 나가는 요청이 막힌 클러스터에서는 실패한다.

## 결과

글에 실린 그래프와 원자료는 `archive/results-rps8-cpu2/` 에 있다.

![스레드 수와 처리량](archive/results-rps8-cpu2/workers-vs-throughput.png)

![스레드 수와 지연](archive/results-rps8-cpu2/workers-vs-latency.png)

`results/`(초당 32개)와 `archive/results-rps4/`(초당 4개)는 글에 싣지 않은 측정이다.

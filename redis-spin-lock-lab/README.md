# Redis 분산락 실험

Redis 분산락에서 기다리는 방식(Spin · Pub/Sub), 락에 넣는 값, 펜싱 토큰을 하나씩 바꿔 가며 결과를 비교한다.

## 글

- [Redis 분산락, Pub/Sub vs Spin Lock](https://sleepy-developer.tistory.com/64) — 기다리는 방식만 바꾼 비용 비교. `Main.java` 의 `cost` · `rate` · `contend`, `Locks.java`, `Stats.java`
- [Redis 분산락, Key와 Value에는 어떤 값을 넣어야 할까](https://sleepy-developer.tistory.com/65) — 락 값에 따라 남의 락을 지우는지. `Main.java` 의 `p2-release`
- [Fencing Token - Redis 분산락이 정합성을 보장하지 못하는 이유](https://sleepy-developer.tistory.com/66) — 락을 쥔 서버를 멈췄을 때의 재고 차감. `Fencing.java`, `run.zsh`

`Main.java` 의 나머지 명령(`p1-*` · `p3-*` · `p4-pool`)과 `run2.zsh` · `run3.zsh` 는 글에 싣지 않은 추가 실험이다.

## 환경

- Java 21, Lettuce, Spring Integration `RedisLockRegistry` 7.1.1
- 기다리는 방식 · 락 값 실험: ElastiCache Redis OSS 7.1 `cache.t4g.small` 1대, 같은 가용 영역의 EC2 `c7g.large`. 서버 여러 대는 한 JVM 안의 클라이언트 여러 개로 흉내 낸다
- 펜싱 실험: 로컬 Redis 8.12. 서버 한 대가 JVM 프로세스 하나다

## 실행

```bash
# 빌드 — build/libs/lab.jar 가 생긴다
../Async-cpu-demo/gradlew -p . fatJar
```

기다리는 방식. `registry-spin` 을 `registry-pubsub` 으로 바꿔 한 번 더 돌린다.

```bash
LAB="java -Dredis.host=127.0.0.1 -Dredis.port=6379 -jar build/libs/lab.jar"
$LAB cost registry-spin 10000             # 경합 없이 1만 번
$LAB rate registry-spin 16 20             # 스레드 16개가 각자 자기 키를 20초
$LAB contend registry-spin 8 50 30 100    # 서버 8대가 같은 키를 30초, 잡으면 50ms
$LAB contend hand-spin 8 50 30 10         # 재시도 간격 10ms
```

락 값.

```bash
$LAB p2-release cad 10               # 서버마다 다른 값
$LAB p2-release cad-threadname 10    # 서버끼리 같은 스레드 이름
```

펜싱 토큰. macOS 에 Homebrew 로 Redis 를 설치했을 때의 경로(`/opt/homebrew/opt/redis`)가 스크립트에 적혀 있다.

```bash
redis-server --port 6390 --save "" --daemonize yes    # 락
redis-server --port 6391 --save "" --daemonize yes    # 재고
./run.zsh                                             # 결과: build/exp/raw.txt
```

## 결과

기다리는 방식.

| 실험 | 값 | SPIN | PUB_SUB |
|---|---|---|---|
| 경합 없이 1만 번 | 명령/회 | 6 | 7 |
| | CPU/1천 회 | 63 ms | 63 ms |
| 16 스레드 20초 | 초당 횟수 | 12,467 | 12,216 |
| | CPU/1천 회 | 30.4 ms | 34.7 ms |
| 서버 8대가 같은 키 | 명령/획득 | 13.4 | 34.9 |
| | CPU/1천 회 | 416 ms | 661 ms |

락 값. 작업(1.5초)이 만료(1초)보다 길고, 서버 3대가 10번씩 잡는다.

| 락 값 | 셋이 동시에 | 남의 락을 지움 |
|---|---|---|
| 서버마다 다른 값 | 0 | 0 |
| 스레드 이름 | 17 | 27 |

펜싱 토큰. 재고 100개에서 A 가 6초 멈춘 사이 B 가 하나를 판다. 두 개가 팔렸으니 98이 맞다.

| 저장소 | 10번 모두 같은 결과 |
|---|---|
| 오는 대로 쓴다(`plain`) | 재고 99 |
| 작은 토큰의 쓰기를 거절한다(`fenced`) | 재고 98 |

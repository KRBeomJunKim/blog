# MySQL Named Lock 해제 시점 실험

같은 코드를 도는 두 요청이 Named Lock 을 언제 풀고 언제 잡느냐에 따라 중복 행을 만드는지 본다.

## 글

- [트랜잭션 안의 Named Lock은 커밋 전에 풀린다](https://sleepy-developer.tistory.com/63) — 「직접 재현해봤습니다」의 실험 1~3

글에 있는 서버 두 대 실험과 failover 실험의 코드는 여기에 없다.

## 환경

- MySQL 8.4, 격리 수준 REPEATABLE READ(기본값)
- 도커

## 실행

```bash
./run.sh
```

이미 떠 있는 MySQL 에서 돌리려면 접속 명령을 넘긴다. 데이터베이스 `named_lock_lab` 을 만들고 끝나면 지운다.

```bash
MYSQL="mysql -h127.0.0.1 -uroot" ./run.sh
```

## 결과

요청 A 가 커밋 직전에 2초 멈춘 사이 B 가 같은 쌍을 넣는다. 최종 행 수가 2면 중복이다.

| 실험 | B 가 조회한 행 | 최종 행 수 |
|---|---|---|
| 1. 해제한 뒤 커밋 | 0 | 2 |
| 2. 커밋한 뒤 해제, 락 전에 다른 테이블 읽기 | 0 | 2 |
| 3. 커밋한 뒤 해제, 락이 첫 문장 | 1 | 1 |

원자료는 `result.txt` 에 있다.

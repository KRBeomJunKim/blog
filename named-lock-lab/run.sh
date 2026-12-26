#!/usr/bin/env bash
# MySQL Named Lock 을 푸는 시점과 스냅샷이 찍히는 시점에 따라 중복 INSERT 가 생기는지 본다.
# 요청 A 와 B 는 같은 코드를 돈다. A 에만 SLEEP 을 넣어 커밋 앞의 틈을 늘린다.
#
#   ./run.sh                       도커로 MySQL 8.4 를 띄워 실행하고 지운다
#   MYSQL="mysql -uroot" ./run.sh  이미 떠 있는 MySQL 에서 실행한다(데이터베이스 named_lock_lab 을 만들고 지운다)
set -euo pipefail

CONTAINER=named-lock-lab
DB=named_lock_lab

if [[ -z "${MYSQL:-}" ]]; then
  docker run -d --rm --name "$CONTAINER" -e MYSQL_ALLOW_EMPTY_PASSWORD=yes mysql:8.4 >/dev/null
  trap 'docker stop "$CONTAINER" >/dev/null' EXIT
  MYSQL="docker exec -i $CONTAINER mysql -h127.0.0.1 -uroot"
  until $MYSQL -e 'SELECT 1' >/dev/null 2>&1; do sleep 1; done
else
  trap '$MYSQL -e "DROP DATABASE IF EXISTS $DB"' EXIT
fi

$MYSQL <<SQL
CREATE DATABASE $DB;
USE $DB;
CREATE TABLE pair (id BIGINT AUTO_INCREMENT PRIMARY KEY, a INT NOT NULL, b INT NOT NULL);
CREATE TABLE other (id INT PRIMARY KEY);
INSERT INTO other VALUES (1);
SQL

query() { $MYSQL -N "$DB"; }

# 이미 있는 쌍을 조회하고, 없을 때만 넣는다
CHECK_AND_INSERT="
SELECT COUNT(*) INTO @c FROM pair WHERE a = 1 AND b = 2;
SELECT '조회한 행', @c;
INSERT INTO pair(a, b) SELECT 1, 2 FROM DUAL WHERE @c = 0;"
LOCK="DO GET_LOCK('k', 10);"
RELEASE="DO RELEASE_LOCK('k');"

# run 제목 A의_SQL B의_SQL
run() {
  echo "== $1"
  echo "TRUNCATE pair" | query
  echo "$2" | query | sed 's/^/  A: /' &
  local a=$!
  sleep 0.5
  echo "$3" | query | sed 's/^/  B: /' &
  local b=$!
  wait "$a" "$b"
  echo "  최종 행 수: $(echo 'SELECT COUNT(*) FROM pair' | query)"
}

release_first() { echo "BEGIN; $LOCK $CHECK_AND_INSERT $RELEASE $1 COMMIT;"; }
read_before_lock() { echo "BEGIN; SELECT COUNT(*) INTO @o FROM other; $LOCK $CHECK_AND_INSERT $1 COMMIT; $RELEASE"; }
lock_first() { echo "BEGIN; $LOCK $CHECK_AND_INSERT $1 COMMIT; $RELEASE"; }

SLEEP="DO SLEEP(2);"
run "실험 1. 옛 구조 — 해제한 뒤 커밋" "$(release_first "$SLEEP")" "$(release_first "")"
run "실험 2. 커밋한 뒤 해제, 락 전에 다른 테이블 읽기" "$(read_before_lock "$SLEEP")" "$(read_before_lock "")"
run "실험 3. 커밋한 뒤 해제, 락이 첫 문장" "$(lock_first "$SLEEP")" "$(lock_first "")"

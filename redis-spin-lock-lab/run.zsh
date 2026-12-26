#!/bin/zsh
cd "${0:A:h}"
JAR=build/libs/lab.jar
RC=/opt/homebrew/opt/redis/bin/redis-cli
RS=/opt/homebrew/opt/redis/bin/redis-server
OUT=${OUT:-build/exp}; mkdir -p "$OUT"
J=(java -Dredis.port=6390 -Dstock.port=6391 -cp $JAR lab.Fencing)
F() { $J "$@" 2>/dev/null }
waitlog() { until $RC -p 6391 lrange p5:log 0 -1 | grep -q "$1"; do sleep 0.02; done }
# onecase 모드 멈춤초 다른서버수 [멈출지점]
onecase() {
  local mode=$1 pause=$2 n=$3 at=${4:-"A 재고 읽음"}
  F reset
  $J worker A $mode 2000 >/dev/null 2>&1 & local A=$!
  waitlog "$at"; [[ $mode != check ]] && sleep 0.3
  kill -STOP $A
  local pids=()
  for x in B C D E F G H I; do
    (( ${#pids} >= n )) && break
    $J worker $x $mode 500 >/dev/null 2>&1 & pids+=($!)
  done
  sleep $pause; kill -CONT $A
  wait $A $pids
  F report
}
{
echo "## E1 기본 반복 (멈춤 6초, 서버 2대) x10"
for i in {1..10}; do for m in plain fenced; do echo "### E1 $i $m"; onecase $m 6 1; done; done
echo "## E2 멈춤 길이 (서버 2대)"
for p in 0.5 1 2 2.5 2.7 3 3.5 4 6 10; do for m in plain fenced; do echo "### E2 pause=$p $m"; onecase $m $p 1; done; done
echo "## E3 쓰기 직전 확인 (확인 OK 직후 6초 멈춤) x3"
for i in 1 2 3; do echo "### E3 $i check"; onecase check 6 1 "A 락 확인 OK"; done
echo "## E4 서버 5대 (A 멈춤 6초, 나머지 4대) x3"
for i in 1 2 3; do for m in plain fenced; do echo "### E4 $i $m"; onecase $m 6 4; done; done
echo "## E5 락 Redis 재시작으로 토큰이 되돌아감 (fenced)"
F reset
for x in S1 S2 S3; do F worker $x fenced 100 >/dev/null; done
echo "(사전 판매 3건 후) fence=$($RC -p 6391 hget p5:stock:item fence) seq=$($RC -p 6390 get p5:fence:item)"
$J worker A fenced 2000 >/dev/null 2>&1 & A=$!
waitlog "A 재고 읽음"; sleep 0.3; kill -STOP $A
$RC -p 6390 shutdown nosave >/dev/null 2>&1; sleep 0.5
$RS --port 6390 --save "" --appendonly no --daemonize yes --dir "$TMPDIR"; sleep 0.5
echo "(락 Redis 재시작 후) seq=$($RC -p 6390 get p5:fence:item) lock=$($RC -p 6390 exists p5:lock:item)"
$J worker B fenced 500 >/dev/null 2>&1 & B=$!
sleep 6; kill -CONT $A; wait $A $B
F report
} > $OUT/raw.txt 2>&1
echo done >> $OUT/raw.txt

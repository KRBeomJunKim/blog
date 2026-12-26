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
echo "## E6 멈춤 경계에서 쓰기만 펜싱(fenced) vs 읽기도 펜싱(fenced2), 서버 2대"
for p in 2.6 2.7 2.8 2.9 3 3.2 3.5 6; do for m in fenced fenced2; do for i in 1 2 3; do echo "### E6 pause=$p $m $i"; onecase $m $p 1; done; done; done
echo "## E7 서버 5대, 읽기도 펜싱 (A 멈춤 6초) x3"
for i in 1 2 3; do echo "### E7 $i fenced2"; onecase fenced2 6 4; done
echo "## E8 서버 5대, 멈춤 3초 경계 x3"
for i in 1 2 3; do for m in plain fenced fenced2; do echo "### E8 $i $m"; onecase $m 3 4; done; done
} > $OUT/raw2.txt 2>&1
echo done >> $OUT/raw2.txt

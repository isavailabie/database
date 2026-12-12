#!/bin/bash
set -eu
cd ~/rw-lab-20261212
D=dec; rm -rf $D; mkdir -p $D
cp -a v3 $D/src-v3arr && cp /tmp/tsdb-v3arr.cpp $D/src-v3arr/src/tsdb.cpp
cmake -S $D/src-v3arr -B $D/build-v3arr -DCMAKE_BUILD_TYPE=Release >/dev/null
taskset -c 12-15 cmake --build $D/build-v3arr --target tsdb -j4 >/dev/null
for v in base cand v3 v3arr; do
  b=build-$v; [ -d $b ] || b=$D/build-$v
  inc=$v/include; [ -d $inc ] || inc=v3/include
  taskset -c 12-15 g++ -std=c++20 -O3 -DNDEBUG -pthread -I$inc -Iv3/benchmarks /tmp/decode_scan.cpp $b/libtsdb.a -o $D/decode-$v
done
sha256sum $D/decode-* $D/src-v3arr/src/tsdb.cpp > $D/sha256
$D/decode-base $D/db 250000 1 > $D/build-db.log
for r in 0 1 2 3 4 5; do
  for v in $(echo base cand v3 v3arr | tr ' ' '\n' | shuf --random-source=<(yes $r)); do
    taskset -c 8 $D/decode-$v $D/db 250000 5 > $D/run-$v-$r.log
  done
done
taskset -c 8 perf stat -e cycles,instructions,L1-dcache-load-misses -o $D/perfstat-base.txt $D/decode-base $D/db 250000 5 >/dev/null
taskset -c 8 perf stat -e cycles,instructions,L1-dcache-load-misses -o $D/perfstat-cand.txt $D/decode-cand $D/db 250000 5 >/dev/null
taskset -c 8 perf stat -e cycles,instructions,L1-dcache-load-misses -o $D/perfstat-v3.txt $D/decode-v3 $D/db 250000 5 >/dev/null
taskset -c 8 perf stat -e cycles,instructions,L1-dcache-load-misses -o $D/perfstat-v3arr.txt $D/decode-v3arr $D/db 250000 5 >/dev/null
rm -rf $D/db; touch $D/DONE

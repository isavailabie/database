#!/bin/bash
set -eu
cd ~/rw-lab-20261212
D=dec2; rm -rf $D; mkdir -p $D
for v in base cand v3; do
  mkdir -p $D/src-$v-fast; cp -a $v/. $D/src-$v-fast/; cp /tmp/tsdb-$v-fast.cpp $D/src-$v-fast/src/tsdb.cpp
  cmake -S $D/src-$v-fast -B $D/build-$v-fast -DCMAKE_BUILD_TYPE=Release >/dev/null
  taskset -c 12-15 cmake --build $D/build-$v-fast --target tsdb -j4 >/dev/null
  taskset -c 12-15 g++ -std=c++20 -O3 -DNDEBUG -pthread -I$v/include -Iv3/benchmarks /tmp/decode_scan.cpp $D/build-$v-fast/libtsdb.a -o $D/decode-$v-fast
done
cp dec/decode-base dec/decode-cand dec/decode-v3 $D/
# Same flags as the official correctness build (-O2), engine compiled directly
for v in base v3-fast; do
  s=$D/src-$v/src/tsdb.cpp; i=$D/src-$v/include; [ $v = base ] && s=base/src/tsdb.cpp && i=base/include
  taskset -c 12-15 g++ -std=c++20 -O2 -pthread -I$i -Iv3/benchmarks /tmp/decode_scan.cpp $s -o $D/decode-$v-O2
done
sha256sum $D/decode-* > $D/sha256
$D/decode-base $D/db 250000 1 > /dev/null
vs="base cand v3 base-fast cand-fast v3-fast base-O2 v3-fast-O2"
for r in 0 1 2 3 4 5; do
  for v in $(echo $vs | tr ' ' '\n' | shuf --random-source=<(yes $r)); do
    taskset -c 8 $D/decode-$v $D/db 250000 5 > $D/run-$v-$r.log
  done
done
for v in base v3-fast; do taskset -c 8 perf stat -x, -e cycles,instructions,stalled-cycles-backend -o $D/perf-$v.txt $D/decode-$v $D/db 250000 5 >/dev/null; done
rm -rf $D/db; touch $D/DONE

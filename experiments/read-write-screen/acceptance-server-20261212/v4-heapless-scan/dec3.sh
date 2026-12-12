#!/bin/bash
set -eu
cd ~/rw-lab-20261212
D=dec3; rm -rf $D; mkdir -p $D
cmake -S v4 -B build-v4 -DCMAKE_BUILD_TYPE=Release >/dev/null
taskset -c 12-15 cmake --build build-v4 --target tsdb -j4 >/dev/null
taskset -c 12-15 g++ -std=c++20 -O3 -DNDEBUG -pthread -Iv4/include -Iv4/benchmarks v4/benchmarks/decode_scan.cpp build-v4/libtsdb.a -o $D/decode-v4
cp dec/decode-base $D/decode-base
for v in base v4; do taskset -c 12-15 g++ -std=c++20 -O2 -pthread -I$v/include -Iv4/benchmarks v4/benchmarks/decode_scan.cpp $v/src/tsdb.cpp -o $D/decode-$v-O2; done
$D/decode-base $D/db 250000 1 > /dev/null
for r in 0 1 2 3 4 5; do for v in $(echo base v4 base-O2 v4-O2 | tr ' ' '\n' | shuf --random-source=<(yes $r)); do taskset -c 8 $D/decode-$v $D/db 250000 5 > $D/run-$v-$r.log; done; done
for v in base v4; do taskset -c 8 perf stat -x, -e cycles,instructions,stalled-cycles-backend -o $D/perf-$v.txt $D/decode-$v $D/db 250000 5 >/dev/null; done
rm -rf $D/db; touch $D/DONE

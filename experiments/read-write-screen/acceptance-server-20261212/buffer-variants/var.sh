#!/bin/bash
set -eu
cd ~/rw-lab-20261212
V=var; rm -rf $V; mkdir -p $V/dbs
for v in array uptr; do
  cp -a cand $V/src-$v && cp /tmp/tsdb-cand-$v.cpp $V/src-$v/src/tsdb.cpp
  cmake -S $V/src-$v -B $V/build-$v -DCMAKE_BUILD_TYPE=Release >/dev/null
  taskset -c 12-15 cmake --build $V/build-$v --target tsdb tsdb_bulk_bench -j4 >/dev/null
done
for v in base cand array uptr; do
  b=build-$v; [ -d $b ] || b=$V/build-$v
  inc=$v/include; [ -d $inc ] || inc=cand/include
  taskset -c 12-15 g++ -std=c++20 -O3 -DNDEBUG -pthread -I$inc cand/benchmarks/mixed.cpp $b/libtsdb.a -o $V/mixed-$v
  taskset -c 12-15 g++ -std=c++20 -O3 -DNDEBUG -pthread -I$inc cand/benchmarks/read_shapes.cpp $b/libtsdb.a -o $V/shapes-$v
done
sha256sum $V/src-*/src/tsdb.cpp cand/src/tsdb.cpp > $V/sources.sha256
build-cand/tsdb_bulk_bench write $V/dbs/shape 1000003 32000 > $V/shape-write.log
for v in base cand array uptr; do taskset -c 8-11 $V/shapes-$v $V/dbs/shape 1000003 3 > $V/shapes-$v.log; done
build-cand/tsdb_bench 1000003 --series 10000 --batch-points 16000 --hot-series 8 --hot-fraction 0.5 --path $V/dbs/seed > $V/seed.log
cp -a $V/dbs/seed $V/dbs/pristine
orders=("base cand array uptr" "cand array uptr base" "array uptr base cand" "uptr base cand array" "base uptr array cand")
for r in 0 1 2 3 4; do
  for v in ${orders[$r]}; do
    cat /proc/loadavg > $V/load-$v-$r.txt
    taskset -c 8-11 $V/mixed-$v 30 --writers 4 --readers 16 --hot --keep --expected-points 1000003 --path $V/dbs/seed > $V/mixed-$v-$r.log 2>&1
    rm -rf $V/dbs/seed; cp -a $V/dbs/pristine $V/dbs/seed
  done
done
rm -rf $V/dbs; touch $V/DONE

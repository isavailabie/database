#!/bin/bash
set -eu
cd ~/rw-lab-20261212
V=var2; rm -rf $V; mkdir -p $V/dbs
cp -a base $V/src-basebuf && cp /tmp/tsdb-basebuf.cpp $V/src-basebuf/src/tsdb.cpp
cmake -S $V/src-basebuf -B $V/build-basebuf -DCMAKE_BUILD_TYPE=Release >/dev/null
taskset -c 12-15 cmake --build $V/build-basebuf --target tsdb -j4 >/dev/null
taskset -c 12-15 g++ -std=c++20 -O3 -DNDEBUG -pthread -Ibase/include cand/benchmarks/mixed.cpp $V/build-basebuf/libtsdb.a -o $V/mixed-basebuf
taskset -c 12-15 g++ -std=c++20 -O3 -DNDEBUG -pthread -Ibase/include cand/benchmarks/read_shapes.cpp $V/build-basebuf/libtsdb.a -o $V/shapes-basebuf
cp var/mixed-base var/shapes-base $V/
sha256sum $V/src-basebuf/src/tsdb.cpp base/src/tsdb.cpp > $V/sources.sha256
build-cand/tsdb_bulk_bench write $V/dbs/shape 1000003 32000 > $V/shape-write.log
for v in base basebuf; do taskset -c 8-11 $V/shapes-$v $V/dbs/shape 1000003 3 > $V/shapes-$v.log; done
build-cand/tsdb_bench 1000003 --series 10000 --batch-points 16000 --hot-series 8 --hot-fraction 0.5 --path $V/dbs/seed > $V/seed.log
cp -a $V/dbs/seed $V/dbs/pristine
for r in 0 1 2 3 4 5; do
  if [ $((r%2)) = 0 ]; then order="base basebuf"; else order="basebuf base"; fi
  for v in $order; do
    cat /proc/loadavg > $V/load-$v-$r.txt
    taskset -c 8-11 $V/mixed-$v 30 --writers 4 --readers 16 --hot --keep --expected-points 1000003 --path $V/dbs/seed > $V/mixed-$v-$r.log 2>&1
    rm -rf $V/dbs/seed; cp -a $V/dbs/pristine $V/dbs/seed
  done
done
rm -rf $V/dbs; touch $V/DONE

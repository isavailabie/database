#!/bin/bash
set -u
cd ~/rw-lab-20261212
R=v4res; rm -rf $R dbs4; mkdir -p $R dbs4
log(){ echo "$(date '+%F %T') $*" >> $R/progress.log; }
CPUS=8-11
log build
taskset -c 12-15 cmake --build build-v4 -j4 > $R/build.log 2>&1 || { log "build FAILED"; touch $R/DONE; exit 1; }
taskset -c 12-15 g++ -std=c++20 -O3 -DNDEBUG -pthread -Iv4/include v4/benchmarks/read_shapes.cpp build-v4/libtsdb.a -o build-v4/tsdb_read_shapes
taskset -c 12-15 g++ -std=c++20 -O3 -DNDEBUG -pthread -Iv4/include v4/benchmarks/mixed.cpp build-v4/libtsdb.a -o build-v4/tsdb_mixed_paced
rm -rf off-v4; mkdir -p off-v4
g++ -std=c++20 -O2 -pthread -Dtsdb=project2_native -Iv4/include -c v4/src/tsdb.cpp -o off-v4/native.o
g++ -std=c++20 -O2 -Iofficial/include -Iv4/include -c v4/benchmark/official/adapter.cpp -o off-v4/adapter.o
ar rcs off-v4/libstudent.a off-v4/native.o off-v4/adapter.o
cmake -S official -B off-v4/build -DTSDB_IMPL_LIB=$PWD/off-v4/libstudent.a >/dev/null && cmake --build off-v4/build -j4 >/dev/null
log official; python3 -B official/run_benchmark.py --worker off-v4/build/tsdb_worker --profile standard --report-json $R/official-v4.json > $R/official-v4.log 2>&1; log "official exit=$?"
log ctest; ( cd build-v4 && taskset -c $CPUS ctest --output-on-failure > ../$R/ctest-v4.log 2>&1 ); log "ctest exit=$?"
sha256sum v4/src/tsdb.cpp v4/include/tsdb.h build-*/libtsdb.a build-*/tsdb_mixed_paced build-*/tsdb_read_shapes > $R/binaries.sha256
build-v4/tsdb_bulk_bench write dbs4/shape 1000003 32000 > $R/shape-write.log
build-v4/tsdb_bulk_bench verify dbs4/shape 1000003 32000 > $R/shape-verify.log
for rr in 0 1 2; do for v in base cand v4; do taskset -c $CPUS build-$v/tsdb_read_shapes dbs4/shape 1000003 3 > $R/shapes-$v-$rr.log; done; done
for rr in 0 1 2; do for v in base cand v4; do for w in 1 100; do taskset -c $CPUS build-$v/tsdb_aggregate_bench 4000 100 $w 3 > $R/agg-$v-w$w-$rr.log; done; done; done
log mixed
build-v4/tsdb_bench 1000003 --series 10000 --batch-points 16000 --hot-series 8 --hot-fraction 0.5 --path dbs4/hot > $R/seed-hot.log
build-v4/tsdb_bench 1000003 --series 10000 --batch-points 16000 --path dbs4/uni > $R/seed-uni.log
cp -a dbs4/hot dbs4/hot.pristine; cp -a dbs4/uni dbs4/uni.pristine
orders=("base cand v4" "cand v4 base" "v4 base cand" "base v4 cand" "v4 cand base" "cand base v4")
for r in 0 1 2 3 4 5; do
  for kind in hot uni; do
    for v in ${orders[$r]}; do
      flag=""; [ $kind = hot ] && flag="--hot"
      echo "$(date '+%T') $(cat /proc/loadavg)" > $R/load-$kind-$v-$r.txt
      taskset -c $CPUS build-$v/tsdb_mixed_paced 30 --writers 4 --readers 16 $flag --keep --expected-points 1000003 --path dbs4/$kind > $R/mixed-$kind-$v-$r.log 2>&1
      rm -rf dbs4/$kind; cp -a dbs4/$kind.pristine dbs4/$kind
    done
  done
  log "round $r done"
done
rm -rf dbs4; log done; touch $R/DONE

#!/bin/bash
set -u
cd ~/rw-lab-20261212
R=v3res; rm -rf $R dbs3; mkdir -p $R dbs3
log(){ echo "$(date '+%F %T') $*" >> $R/progress.log; }
CPUS=8-11
log build
cmake -S v3 -B build-v3 -DCMAKE_BUILD_TYPE=Release > $R/build.log 2>&1 && taskset -c 12-15 cmake --build build-v3 -j4 >> $R/build.log 2>&1 || { log "build FAILED"; touch $R/DONE; exit 1; }
for v in v3; do
  taskset -c 12-15 g++ -std=c++20 -O3 -DNDEBUG -pthread -Iv3/include cand/benchmarks/read_shapes.cpp build-v3/libtsdb.a -o build-v3/tsdb_read_shapes
  taskset -c 12-15 g++ -std=c++20 -O3 -DNDEBUG -pthread -Iv3/include cand/benchmarks/mixed.cpp build-v3/libtsdb.a -o build-v3/tsdb_mixed_paced
done
mkdir -p off-v3
g++ -std=c++20 -O2 -pthread -Dtsdb=project2_native -Iv3/include -c v3/src/tsdb.cpp -o off-v3/native.o
g++ -std=c++20 -O2 -Iofficial/include -Iv3/include -c v3/benchmark/official/adapter.cpp -o off-v3/adapter.o
ar rcs off-v3/libstudent.a off-v3/native.o off-v3/adapter.o
cmake -S official -B off-v3/build -DTSDB_IMPL_LIB=$PWD/off-v3/libstudent.a >/dev/null && cmake --build off-v3/build -j4 >/dev/null
log official; python3 -B official/run_benchmark.py --worker off-v3/build/tsdb_worker --profile standard --report-json $R/official-v3.json > $R/official-v3.log 2>&1; log "official exit=$?"
log ctest; ( cd build-v3 && taskset -c $CPUS ctest --output-on-failure > ../$R/ctest-v3.log 2>&1 ); log "ctest exit=$?"
sha256sum build-*/libtsdb.a build-*/tsdb_mixed_paced build-*/tsdb_read_shapes build-*/tsdb_aggregate_bench > $R/binaries.sha256
# read shapes on one shared closed database
build-v3/tsdb_bulk_bench write dbs3/shape 1000003 32000 > $R/shape-write.log
for rr in 0 1 2; do for v in base cand v3; do taskset -c $CPUS build-$v/tsdb_read_shapes dbs3/shape 1000003 3 > $R/shapes-$v-$rr.log; done; done
for rr in 0 1 2; do for v in base cand v3; do for w in 1 100; do taskset -c $CPUS build-$v/tsdb_aggregate_bench 4000 100 $w 3 > $R/agg-$v-w$w-$rr.log; done; done; done
log mixed
build-v3/tsdb_bench 1000003 --series 10000 --batch-points 16000 --hot-series 8 --hot-fraction 0.5 --path dbs3/hot > $R/seed-hot.log
build-v3/tsdb_bench 1000003 --series 10000 --batch-points 16000 --path dbs3/uni > $R/seed-uni.log
cp -a dbs3/hot dbs3/hot.pristine; cp -a dbs3/uni dbs3/uni.pristine
orders=("base cand v3" "cand v3 base" "v3 base cand" "base v3 cand" "v3 cand base" "cand base v3")
for r in 0 1 2 3 4 5; do
  for kind in hot uni; do
    for v in ${orders[$r]}; do
      flag=""; [ $kind = hot ] && flag="--hot"
      echo "$(date '+%T') $(cat /proc/loadavg)" > $R/load-$kind-$v-$r.txt
      taskset -c $CPUS build-$v/tsdb_mixed_paced 30 --writers 4 --readers 16 $flag --keep --expected-points 1000003 --path dbs3/$kind > $R/mixed-$kind-$v-$r.log 2>&1
      rm -rf dbs3/$kind; cp -a dbs3/$kind.pristine dbs3/$kind
    done
  done
  log "round $r done"
done
rm -rf dbs3; log done; touch $R/DONE

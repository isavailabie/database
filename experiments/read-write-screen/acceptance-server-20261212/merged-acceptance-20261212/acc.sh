#!/bin/bash
set -u
cd ~/rw-lab-20261212
R=acc; rm -rf $R dbsacc; mkdir -p $R dbsacc
log(){ echo "$(date '+%F %T') $*" >> $R/progress.log; }
CPUS=8-11
log build
cmake -S v4 -B build-acc -DCMAKE_BUILD_TYPE=Release > $R/build.log 2>&1 && taskset -c 12-15 cmake --build build-acc -j4 >> $R/build.log 2>&1 || { log "build FAILED"; touch $R/DONE; exit 1; }
sha256sum v4/src/tsdb.cpp v4/include/tsdb.h build-acc/libtsdb.a > $R/binaries.sha256
# fresh official worker from the merged project2 tree
rm -rf off-acc; mkdir -p off-acc
g++ -std=c++20 -O2 -pthread -Dtsdb=project2_native -Iv4/include -c v4/src/tsdb.cpp -o off-acc/native.o
g++ -std=c++20 -O2 -Iofficial/include -Iv4/include -c v4/benchmark/official/adapter.cpp -o off-acc/adapter.o
ar rcs off-acc/libstudent.a off-acc/native.o off-acc/adapter.o
cmake -S official -B off-acc/build -DTSDB_IMPL_LIB=$PWD/off-acc/libstudent.a >/dev/null && cmake --build off-acc/build -j4 >/dev/null
log official; python3 -B official/run_benchmark.py --worker off-acc/build/tsdb_worker --profile standard --report-json $R/official.json > $R/official.log 2>&1; log "official exit=$?"
log ctest; ( cd build-acc && taskset -c $CPUS ctest --output-on-failure > ../$R/ctest.log 2>&1 ); log "ctest exit=$?"
# import sensitivity and query shapes on this machine, 5 rounds, candidate only for writes
build-acc/tsdb_bulk_bench write dbsacc/shape 1000003 32000 > $R/shape-write.log
build-acc/tsdb_bulk_bench verify dbsacc/shape 1000003 32000 > $R/shape-verify.log
for rr in 0 1 2; do taskset -c $CPUS build-acc/tsdb_read_shapes dbsacc/shape 1000003 3 > $R/shapes-$rr.log; done
for rr in 0 1 2; do for w in 1 100; do taskset -c $CPUS build-acc/tsdb_aggregate_bench 4000 100 $w 3 > $R/agg-w$w-$rr.log; done; done
log batches
for b in 16000 32000 100000; do
  rm -rf dbsacc/db-$b dbsacc/db-$b.write-samples.csv
  taskset -c $CPUS build-acc/tsdb_bulk_bench write dbsacc/db-$b 1000003 $b > $R/bulk-$b-write.log 2>&1
  cp dbsacc/db-$b.write-samples.csv $R/bulk-$b-samples.csv 2>/dev/null
  taskset -c $CPUS build-acc/tsdb_bulk_bench verify dbsacc/db-$b 1000003 $b > $R/bulk-$b-verify.log 2>&1
  rm -rf dbsacc/db-$b dbsacc/db-$b.write-samples.csv
  log "batch $b done"
done
# one-hour mixed service, hot and uniform, 4 writers / 16 readers with expiration every 60 s
build-acc/tsdb_bench 10000000 --series 10000 --batch-points 16000 --hot-series 8 --hot-fraction 0.5 --path dbsacc/svc-hot > $R/svc-hot-seed.log
build-acc/tsdb_bench 10000000 --series 10000 --batch-points 16000 --path dbsacc/svc-uni > $R/svc-uni-seed.log
log svc-hot
taskset -c $CPUS build-acc/tsdb_mixed_bench 3600 --writers 4 --readers 16 --hot --keep --series 10000 --expected-points 10000000 --expire-interval 60 --sample-csv $R/svc-hot-samples.csv --path dbsacc/svc-hot > $R/svc-hot.log 2>&1; log "svc-hot exit=$?"
log svc-uni
taskset -c $CPUS build-acc/tsdb_mixed_bench 3600 --writers 4 --readers 16 --keep --series 10000 --expected-points 10000000 --expire-interval 60 --sample-csv $R/svc-uni-samples.csv --path dbsacc/svc-uni > $R/svc-uni.log 2>&1; log "svc-uni exit=$?"
rm -rf dbsacc; log done; touch $R/DONE

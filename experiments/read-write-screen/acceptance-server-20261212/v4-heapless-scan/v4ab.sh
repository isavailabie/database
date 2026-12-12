#!/bin/bash
set -u
cd ~/rw-lab-20261212
R=v4ab; rm -rf $R dbs5; mkdir -p $R dbs5
log(){ echo "$(date '+%F %T') $*" >> $R/progress.log; }
CPUS=8-11
build-v4/tsdb_bench 1000003 --series 10000 --batch-points 16000 --hot-series 8 --hot-fraction 0.5 --path dbs5/hot > $R/seed-hot.log
build-v4/tsdb_bench 1000003 --series 10000 --batch-points 16000 --path dbs5/uni > $R/seed-uni.log
cp -a dbs5/hot dbs5/hot.pristine; cp -a dbs5/uni dbs5/uni.pristine
for r in 0 1 2 3 4 5 6 7; do
  if [ $((r%2)) = 0 ]; then order="base v4"; else order="v4 base"; fi
  for kind in hot uni; do
    for v in $order; do
      flag=""; [ $kind = hot ] && flag="--hot"
      echo "$(date '+%T') $(cat /proc/loadavg)" > $R/load-$kind-$v-$r.txt
      taskset -c $CPUS build-$v/tsdb_mixed_paced 30 --writers 4 --readers 16 $flag --keep --expected-points 1000003 --path dbs5/$kind > $R/mixed-$kind-$v-$r.log 2>&1
      rm -rf dbs5/$kind; cp -a dbs5/$kind.pristine dbs5/$kind
    done
  done
  log "round $r done"
done
rm -rf dbs5; log done; touch $R/DONE

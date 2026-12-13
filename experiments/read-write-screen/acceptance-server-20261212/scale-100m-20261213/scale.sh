#!/bin/bash
set -u
cd ~/rw-lab-20261212
R=scale; rm -rf $R dbsS; mkdir -p $R dbsS
log(){ echo "$(date '+%F %T') $*" >> $R/progress.log; }
CPUS=4-7
free(){ df -Pk /home | awk 'NR==2{printf "%d", $4*1024}'; }
for b in 16000 32000 100000; do
  for kind in uniform hot; do
    flag=""; [ $kind = hot ] && flag="--hot-series 8 --hot-fraction 0.5"
    db=dbsS/$kind-$b
    log "seed $kind $b (free $(free))"
    taskset -c $CPUS build-acc/tsdb_bench 100000000 --series 10000 --batch-points $b $flag --path $db > $R/seed-$kind-$b.log 2>&1
    log "seed $kind $b exit=$? $(grep -oE 'seconds=[0-9.]+|recovered_points=[0-9]+' $R/seed-$kind-$b.log | head -2 | tr '\n' ' ')"
    taskset -c $CPUS build-acc/tsdb_mixed_bench 3600 --writers 4 --readers 16 $([ $kind = hot ] && echo --hot) --keep --series 10000 --expected-points 100000000 --expire-interval 60 --sample-csv $R/samples-$kind-$b.csv --path $db > $R/mixed-$kind-$b.log 2>&1
    log "mixed $kind $b exit=$?"
    rm -rf $db
  done
done
rm -rf dbsS; log done; touch $R/DONE

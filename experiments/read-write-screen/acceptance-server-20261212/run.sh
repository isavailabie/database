#!/bin/bash
set -u
cd ~/rw-lab-20261212
R=results; CPUS=8-11
log(){ echo "$(date '+%F %T') $*" | tee -a $R/progress.log; }
snap(){ { date '+%F %T'; cat /proc/loadavg; vmstat 1 2 | tail -1; } >> $R/machine-$1.log; }
log start; snap start
for v in base cand; do
  log "official $v"; snap official-$v
  python3 -B official/run_benchmark.py --worker off-$v/build/tsdb_worker --profile standard --report-json $R/official-$v.json > $R/official-$v.log 2>&1; echo "official $v exit=$?" >> $R/progress.log
done
log "ctest cand"
( cd build-cand && taskset -c $CPUS ctest --output-on-failure > ../$R/ctest-cand.log 2>&1; echo "ctest exit=$?" >> ../$R/progress.log )
for v in base cand; do cp build-$v/tsdb_mixed_paced build-$v/tsdb_mixed_bench; done
mkdir -p dbs
log "matrix"; snap matrix
taskset -c $CPUS python3 -B cand/benchmark/read_matrix.py --baseline build-base --candidate build-cand \
  --baseline-gate $R/official-base.json --candidate-gate $R/official-cand.json --output $R/matrix --scratch dbs \
  --rounds 5 --points 1000003 --samples 3 --mixed-seconds 30 > $R/matrix.log 2>&1; echo "matrix exit=$?" >> $R/progress.log
log "paced"; snap paced
taskset -c $CPUS python3 -B - > $R/paced.log 2>&1 <<'PY'
import hashlib,json,pathlib,shutil,subprocess
L=pathlib.Path('dbs/paced'); L.mkdir(parents=True); seed=L/'seed'; pristine=L/'pristine'
s=subprocess.run(['build-cand/tsdb_bench','1000003','--series','10000','--batch-points','16000','--hot-series','8','--hot-fraction','0.5','--path',str(seed)],capture_output=True,text=True); print(s.stdout); s.check_returncode()
shutil.copytree(seed,pristine); runs=[]; expected=None
for r in range(5):
  for v in (('base','cand') if r%2==0 else ('cand','base')):
    b=pathlib.Path(f'build-{v}/tsdb_mixed_paced')
    cmd=[str(b),'30','--writers','4','--readers','16','--history-reads-per-sec','1000','--hot','--keep','--expected-points','1000003','--path',str(seed)]
    p=subprocess.run(cmd,capture_output=True,text=True,timeout=400)
    runs.append(dict(round=r+1,version=v,cmd=cmd,sha256=hashlib.sha256(b.read_bytes()).hexdigest(),code=p.returncode,output=p.stdout+p.stderr))
    pathlib.Path('results/paced.json').write_text(json.dumps(runs,indent=2))
    print(r+1,v,p.returncode,flush=True)
    if p.returncode==0:
      m=dict(t.split('=',1) for t in p.stdout.splitlines()[-1].split() if '=' in t); w=(m['scans'],m['scanned_points'])
      if expected and w!=expected: print('WORK MISMATCH',w,expected)
      expected=expected or w
    shutil.rmtree(seed); shutil.copytree(pristine,seed)
PY
echo "paced exit=$?" >> $R/progress.log
snap end; rm -rf dbs; log done; touch $R/DONE

"""Wait for existing suites; qualify the finite convergence candidate serially.
No signals to external schedulers, no automatic adoption or publication.
"""
import pathlib,json,subprocess,time,os,signal,traceback,hashlib,shutil,math
R=pathlib.Path(__file__).resolve().parents[1];OLD=R.parent/'optimization-lab-20261206';P=R.parent/'optimization-lab-20261207';O=R/'qualification';O.mkdir(exist_ok=False)
state={'status':'waiting_existing_suites','records':[],'started':time.strftime('%F %T %z')}
def save():
 t=O/'state.tmp';t.write_text(json.dumps(state,indent=2));t.replace(O/'state.json')
def run(label,cmd,timeout=1800):
 d=O/label;d.mkdir();actual=list(map(str,['/usr/bin/time','-v','-o',d/'resources.log','taskset','-c','0-3']+cmd));(d/'command.json').write_text(json.dumps(actual));state['active']={'label':label};save();started=time.time()
 with (d/'run.log').open('w') as f:
  process=subprocess.Popen(actual,stdout=f,stderr=subprocess.STDOUT,start_new_session=True,env=dict(os.environ,TMPDIR=str(O),LC_ALL='C'))
  try:rc=process.wait(timeout)
  except subprocess.TimeoutExpired:os.killpg(process.pid,signal.SIGKILL);process.wait();rc=124
 (d/'exit.status').write_text(str(rc)+'\n');metrics={}
 for token in (d/'run.log').read_text().split():
  if '=' not in token:continue
  k,v=token.split('=',1)
  try:v=float(v) if any(x in v for x in '.eE') else int(v)
  except ValueError:continue
  assert math.isfinite(v);metrics[k]=v
 row={'label':label,'exit':rc,'metrics':metrics,'started_epoch':started,'finished_epoch':time.time()};state['records'].append(row);state['active']=None;save();print(label,rc,flush=True);assert rc==0,label;return metrics

def await_suite(directory,status_file,exit_file,accepted):
 while not (directory/exit_file).exists():
  path=directory/status_file
  if path.exists():
   try:s=json.loads(path.read_text())
   except json.JSONDecodeError:time.sleep(5);continue
   if s.get('status') in ['needs_inspection','fail','failed']:raise RuntimeError('Existing suite needs inspection: '+str(directory))
  time.sleep(30)
 assert (directory/exit_file).read_text().strip()=='0',str(directory)+' failed'
 assert json.loads((directory/status_file).read_text())['status'] in accepted

save()
try:
 while (R/'optimization-hold').exists():
  state['status']='waiting_optimization_screen';save();time.sleep(15)
 await_suite(OLD/'full-results','sweep.json','sweep.exit',['complete'])
 await_suite(OLD/'full-results/wal-tail-supplements','results.json','suite.exit',['complete'])
 state['status']='preflight';save();expected=json.loads((R/'CANDIDATE-SHA256.json').read_text());source=R/'candidate';assert all(hashlib.sha256((source/p).read_bytes()).hexdigest()==h for p,h in expected.items())
 for mode,flag in [('service','OFF'),('unlocked-validation','ON')]:
  b=R/'build'/mode;run(mode+'-configure',['cmake','-S',source,'-B',b,'-DCMAKE_BUILD_TYPE=Release','-DTSDB_DEFAULT_UNLOCKED_FLUSH='+flag]);run(mode+'-build',['cmake','--build',b,'-j','4'])
  for i in range(3):
   run(mode+f'-ctest-r{i+1}',['ctest','--test-dir',b,'--verbose'],3600);text=(O/(mode+f'-ctest-r{i+1}')/'run.log').read_text();assert '0 tests failed out of 13' in text and '[77/77]' in text and 'static_fault_injections=50 real_process_crashes=180 fault_injections=230' in text
  for i in range(2):run(mode+f'-extra-crash-r{i+1}',[b/'tsdb_flush_crash_test'],600)
  for i in range(7):run(mode+f'-extra-stress-r{i+1}',[b/'tsdb_flush_compaction_stress'],600)
 run('shared-seed-oracle-build',['g++','-std=c++20','-O3','-DNDEBUG','-I'+str(P/'control/include'),'-I'+str(P/'control/benchmarks'),source/'benchmarks/seed_audit.cpp',P/'build/control/libtsdb.a','-pthread','-o',R/'build/shared_seed_audit'])
 run('shared-seed-oracle',[R/'build/shared_seed_audit',OLD/'pilot-shared-100m-db',100000000,10000])
 variants={'formal-baseline':(OLD/'baseline',OLD/'build/baseline'),'balanced-control':(P/'control',P/'build/control'),'candidate':(source,R/'build/service')}
 # All external helpers use the production build (OFF); bulk mode is explicit.
 for v,(src,b) in variants.items():
  for name,cpp in [('bulk_probe',R/'tools/bulk_probe.cpp'),('capacity_audit_checksum',R/'tools/capacity_audit_checksum.cpp'),('open_probe',OLD/'tools/open_probe.cpp')]:
   run(v+'-'+name+'-build',['g++','-std=c++20','-O3','-DNDEBUG','-I'+str(src/'include'),'-I'+str(src/'benchmarks'),cpp,b/'libtsdb.a','-pthread','-o',b/('final_'+name)])
  for batch in [16000,32000,100000]:
   db=O/f'{v}-smoke-b{batch}-db';m=run(v+f'-bulk-smoke-b{batch}',[b/'final_bulk_probe','write',db,1000003,batch]);assert m['points']==1000003 and m['batch_points']==batch
   m=run(v+f'-bulk-smoke-b{batch}-verify',[b/'final_bulk_probe','verify',db,1000003,batch]);assert m['verified_points']==1000003;shutil.rmtree(db)
 b=R/'build/service'
 m=run('candidate-capacity-driver-smoke',[b/'tsdb_capacity_bench',800000,400000,1,O/'capacity-smoke-db','--series',10000,'--query-ids',10,'--query-range',100,'--query-repeats',100,'--batch-points',16000]);assert m['capacity_driver_version']==3 and m['bulk_unlocked_flush']==1 and m['total_points']==1200000 and m['query_points']==1000
 run('candidate-capacity-driver-smoke-values',[b/'final_bulk_probe','verify',O/'capacity-smoke-db',1200000,16000]);shutil.rmtree(O/'capacity-smoke-db')
 state['binary_sha256']={v:{x.name:hashlib.sha256(x.read_bytes()).hexdigest() for x in b.glob('*') if x.is_file() and (x.name.startswith(('tsdb_','final_')) or x.name=='libtsdb.a')} for v,(_,b) in variants.items()};state['status']='paired_screen';save();fingerprint=None
 names=list(variants)
 for repeat in range(3):
  order=names if repeat==0 else list(reversed(names)) if repeat==1 else names[1:]+names[:1]
  for v in order:
   src,b=variants[v];m=run(f'r{repeat+1}-{v}-open100m',[b/'final_open_probe',OLD/'pilot-shared-100m-db',100000000]);fp=tuple(m[k] for k in ['verified_points','data_hash','query_points','query_hash'])
   if fingerprint is None:fingerprint=fp
   assert fp==fingerprint
  for hot in [False,True]:
   for v in order:
    src,b=variants[v];label=f'r{repeat+1}-{v}-'+('hot' if hot else 'uniform');db=O/(label+'-db');assert shutil.disk_usage(R).free>8*1024**3
    m=run(label+'-seed',[b/'tsdb_bench',10000000,'--series',10000,'--batch-points',16000,'--path',db]+(['--hot-series',8,'--hot-fraction',0.5] if hot else []));assert m['recovered_points']==10000000
    if v=='candidate':assert m['unlocked_flush']==1
    m=run(label+'-mixed',[b/'tsdb_mixed_bench',30,'--writers',4,'--readers',16,'--series',10000,'--path',db,'--keep','--expected-points',10000000,'--expire-interval',5,'--sample-interval',1,'--sample-csv',O/(label+'-samples.csv')]+(['--hot'] if hot else []));assert all(m[k]==0 for k in ['write_errors','scan_errors','expire_errors']);assert m['verified_final_points']==10000000+m['written']-m['expired_points']
    if v=='candidate':assert m['unlocked_flush']==0
    run(label+'-values',[b/'tsdb_mixed_audit',db,int(hot),10000000,10000,m['final_cutoff'],m['write_start_timestamp'],m['written'],m['verified_final_points']]);shutil.rmtree(db)
 for v,(src,b) in variants.items():
  for window in [1,100]:run(v+f'-aggregate10m-w{window}',[b/'tsdb_aggregate_bench',100000,100,window,3],1800)
 assert all(hashlib.sha256((source/p).read_bytes()).hexdigest()==h for p,h in expected.items()),'Candidate source changed during tests'
 state.update(status='qualified_correctness_complete',finished=time.strftime('%F %T %z'));save();(O/'suite.exit').write_text('0\n')
except BaseException:
 state.update(status='needs_inspection',failure=traceback.format_exc());save();(O/'suite.exit').write_text('1\n');raise

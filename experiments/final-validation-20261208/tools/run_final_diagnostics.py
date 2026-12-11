"""Finite final diagnostics after the configured acceptance; serial CPU0-3."""
import pathlib,json,time,subprocess,os,signal,traceback,hashlib,shutil,fcntl,argparse
p=argparse.ArgumentParser();p.add_argument("--batches",nargs="+",type=int,choices=[16000,32000,100000],default=[16000,32000]);p.add_argument("--full-output",default="full-results");p.add_argument("--output-name",default="diagnostics");p.add_argument("--skip-baseline-checksum",action="store_true");args=p.parse_args();assert len(args.batches)==len(set(args.batches));assert all(x and pathlib.Path(x).name==x and x not in [".",".."] for x in [args.full_output,args.output_name]);baseline_cases=[] if args.skip_baseline_checksum else ["01-baseline-batch16000"]
R=pathlib.Path(__file__).resolve().parents[1];OLD=R.parent/'optimization-lab-20261206';O=R/args.output_name;O.mkdir(exist_ok=False);B=R/'build/service';state={'status':'waiting_final_full','records':[],'planned_batches':args.batches,'baseline_checksum_cases':baseline_cases,'full_output':args.full_output};lock=(O/'job.lock').open('w');fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
def save():
 p=O/'state.tmp';p.write_text(json.dumps(state,indent=2));p.replace(O/'state.json')
def digest(p):
 h=hashlib.sha256()
 with p.open('rb') as f:
  for x in iter(lambda:f.read(4194304),b''):h.update(x)
 return h.hexdigest()
def run(label,cmd,timeout=1800):
 d=O/label;d.mkdir();command=list(map(str,['/usr/bin/time','-v','-o',d/'resources.log','taskset','-c','0-3']+cmd));(d/'command.json').write_text(json.dumps(command));state['active']={'label':label};save()
 with (d/'run.log').open('w') as f:
  p=subprocess.Popen(command,stdout=f,stderr=subprocess.STDOUT,start_new_session=True,env=dict(os.environ,LC_ALL='C',TMPDIR=str(O)))
  try:rc=p.wait(timeout)
  except subprocess.TimeoutExpired:os.killpg(p.pid,signal.SIGKILL);p.wait();rc=124
 (d/'exit.status').write_text(str(rc)+'\n');m={}
 for token in (d/'run.log').read_text().split():
  if '=' not in token:continue
  k,v=token.split('=',1)
  try:m[k]=float(v) if any(c in v for c in '.eE') else int(v)
  except ValueError:pass
 state['records'].append({'label':label,'exit':rc,'metrics':m});state['active']=None;save();assert rc==0,label;return m

def archive_db(db,key):
 dst=pathlib.Path('/mnt/hdfs3/gp3-project2-final-20261208/diagnostics')/key;assert db.is_dir() and not db.is_symlink() and not dst.exists();checks={str(p.relative_to(db)):{'bytes':p.stat().st_size,'sha256':digest(p)} for p in sorted(db.rglob('*')) if p.is_file()};dst.parent.mkdir(parents=True,exist_ok=True);shutil.copytree(db,dst)
 for name,info in checks.items():
  p=dst/name;assert p.stat().st_size==info['bytes'] and digest(p)==info['sha256']
  with p.open('rb') as f:os.fsync(f.fileno())
 (db.parent/(db.name+'-archive.json')).write_text(json.dumps({'archive':str(dst),'verified':True,'files':checks},indent=2));shutil.rmtree(db);db.symlink_to(dst,target_is_directory=True)
save()
try:
 while not (R/args.full_output/'suite.exit').exists():time.sleep(30)
 assert (R/args.full_output/'suite.exit').read_text().strip()=='0';state['status']='running';save()
 run('wal-tail-helper-build',['g++','-std=c++20','-O3','-DNDEBUG','-I'+str(R/'candidate/include'),'-I'+str(R/'candidate/benchmarks'),R/'tools/wal_tail_probe.cpp',B/'libtsdb.a','-pthread','-o',B/'final_wal_tail_probe'])
 state['binary_sha256']={str(b/name):digest(b/name) for b in [B,OLD/'build/baseline'] for name in ['libtsdb.a','final_bulk_probe','final_capacity_audit_checksum']};state['wal_helper_sha256']=digest(B/'final_wal_tail_probe');state['wal_source_sha256']=digest(R/'tools/wal_tail_probe.cpp');save()
 for batch in args.batches:
  for hot in [False,True]:
   name=f'wal-b{batch}-'+('hot' if hot else 'uniform');db=O/(name+'-db');assert shutil.disk_usage(O).free>8*1024**3
   m=run(name+'-seed',[B/'tsdb_bench',100000000,'--series',10000,'--batch-points',batch,'--path',db]+(['--hot-series',8,'--hot-fraction',0.5] if hot else []));assert m['points']==m['recovered_points']==100000000 and m['unlocked_flush']==1
   m=run(name+'-crash',[B/'final_wal_tail_probe','crash',db,int(hot),batch]);assert m['tail_in_memtable']==batch
   m=run(name+'-verify',[B/'final_wal_tail_probe','verify',db,int(hot),batch]);assert m['seed_points']==100000000 and m['tail_points']==batch and m['verified_points']==100000000+batch and m['wal_bytes_before']==m['wal_bytes_replayed']>0;archive_db(db,name)
 # Fair peers use identical helper source, dataset and post-Flush observation policy.
 refs={'formal-baseline':OLD/'build/baseline','candidate':B}
 for repeat in [1,2,3]:
  for batch in args.batches:
   for v in (list(refs) if repeat%2 else list(reversed(refs))):
    assert shutil.disk_usage(O).free>35*1024**3;name=f'bulk800m-r{repeat}-b{batch}-{v}';db=O/(name+'-db');m=run(name,[refs[v]/'final_bulk_probe','write',db,800000000,batch],3600);assert m['points']==800000000 and m['batch_points']==batch
    m=run(name+'-values',[refs[v]/'final_bulk_probe','verify',db,800000000,batch],1800);assert m['verified_points']==800000000;archive_db(db,name)
 # Restore archived baseline capacity at its ORIGINAL absolute path (WAL_DIR is absolute).
 for key in baseline_cases:
  db=OLD/'full-results'/key/'capacity-run/db';assert db.is_symlink();target=db.resolve();manifest=json.loads((OLD/'full-results'/key/'evidence/database-archive-manifest.json').read_text());entry=next(x for x in manifest if x['relative']=='capacity-run/db');checks=entry['files'];assert shutil.disk_usage(O).free>35*1024**3
  for name,info in checks.items():assert (target/name).stat().st_size==info['bytes'] and digest(target/name)==info['sha256']
  db.unlink();shutil.copytree(target,db)
  for name,info in checks.items():assert digest(db/name)==info['sha256']
  run(key+'-checksum-query',[OLD/'build/baseline/final_capacity_audit_checksum',db,100],1800)
  # Only the verified temporary SSD restoration is removed; immutable archive stays.
  shutil.rmtree(db);db.symlink_to(target,target_is_directory=True)
 state.update(status='complete',completed=time.strftime('%F %T %z'));save();(O/'suite.exit').write_text('0\n')
except BaseException:
 state.update(status='needs_inspection',failure=traceback.format_exc());save();(O/'suite.exit').write_text('1\n');raise

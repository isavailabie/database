"""Serial final acceptance after separately reviewed qualification. Never overwrites a run."""
import pathlib,json,time,subprocess,hashlib,os,signal,shutil,traceback,fcntl,tarfile,argparse
parser=argparse.ArgumentParser();parser.add_argument("--batches",nargs="+",type=int,choices=[16000,32000,100000],default=[16000,32000]);parser.add_argument("--output-name",default="full-results");args=parser.parse_args();assert len(args.batches)==len(set(args.batches));assert args.output_name and pathlib.Path(args.output_name).name==args.output_name and args.output_name not in [".",".."]
R=pathlib.Path(__file__).resolve().parents[1];O=R/args.output_name;O.mkdir(exist_ok=True);TOOLS=R/'tools/full-suite';B=R/'build/service';SRC=R/'candidate';ARCH=pathlib.Path('/mnt/hdfs3/gp3-project2-final-20261208/full')/args.output_name
lock=(O/'job.lock').open('w');fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
assert not (O/'state.json').exists(), 'Existing evidence must never be overwritten'
state={'status':'waiting_reviewed_qualification','cases':{},'planned_batches':args.batches,'output_name':args.output_name,'started':time.strftime('%F %T %z')}
def save():
 p=O/'state.tmp';p.write_text(json.dumps(state,indent=2));p.replace(O/'state.json')
def digest(p):
 h=hashlib.sha256()
 with p.open('rb') as f:
  for chunk in iter(lambda:f.read(4194304),b''):h.update(chunk)
 return h.hexdigest()
def run(cmd,log,timeout):
 with log.open('w') as f:
  f.write('COMMAND '+json.dumps(list(map(str,cmd)))+'\n');f.flush();p=subprocess.Popen(list(map(str,cmd)),stdout=f,stderr=subprocess.STDOUT,start_new_session=True,env=dict(os.environ,LC_ALL='C',TMPDIR=str(O),TSDB_VERIFIED_ARCHIVE_ROOT=str(ARCH)));state['active']={'pid':p.pid,'command':list(map(str,cmd))};save()
  try:rc=p.wait(timeout)
  except subprocess.TimeoutExpired:os.killpg(p.pid,signal.SIGKILL);p.wait();rc=124
 state['active']=None;save();return rc
save()
try:
 while not (R/'qualification-review.json').exists():time.sleep(30)
 review=json.loads((R/'qualification-review.json').read_text());assert review['proceed_full'] is True
 q=json.loads((R/'qualification/state.json').read_text());assert q['status']=='qualified_correctness_complete' and (R/'qualification/suite.exit').read_text().strip()=='0'
 expected=json.loads((R/'CANDIDATE-SHA256.json').read_text());assert all(digest(SRC/p)==h for p,h in expected.items());assert review['candidate_manifest_sha256']==digest(R/'CANDIDATE-SHA256.json')
 ARCH.mkdir(parents=True,exist_ok=True);preflight=O/'preflight';preflight.mkdir();shutil.copyfile(R/'qualification/service-ctest-r3/run.log',preflight/'ctest.log');assert '0 tests failed out of 13' in (preflight/'ctest.log').read_text()
 state.update(status='running',qualification_review=review,binary_sha256={p.name:digest(p) for p in B.iterdir() if p.is_file() and (p.name.startswith(('tsdb_','final_')) or p.name=='libtsdb.a')});save()
 for batch in args.batches:
  key='candidate-batch'+str(batch);case=O/key
  while True:
   disk=os.statvfs(O);available=disk.f_bavail*disk.f_frsize
   if available>=45*1024**3:break
   state['status']='waiting_for_disk_space';state['disk_wait']={'case':key,'available_bytes':available,'required_bytes':45*1024**3};save();time.sleep(30)
  state['status']='running';state.pop('disk_wait',None);row={'status':'running','batch_points':batch};state['cases'][key]=row;save()
  rc=run(['bash',TOOLS/'complete_acceptance.sh',B,SRC,case,batch,preflight],O/(key+'-driver.log'),32400);row.update(pipeline_returncode=rc,status='measured');save()
  # Independent audit reports time/RSS gates separately. Never removes failed test evidence.
  rc=run(['python3',TOOLS/'verify_acceptance_results.py',case],case/'evidence/consistency-audit.log',1800);(case/'evidence/consistency-audit.exit').write_text(str(rc)+'\n');row['audit_exit']=rc;save();assert rc==0,'Final raw consistency failure: '+key
  row['gates']=json.loads((case/'verified-summary.json').read_text());checksum=case/'checksum-query-audit';checksum.mkdir();rc=run(['/usr/bin/time','-v','-o',checksum/'resources.log','taskset','-c','0-3',B/'tsdb_capacity_checksum_audit',case/'capacity-run/db',100],checksum/'run.log',1800);(checksum/'exit.status').write_text(str(rc)+'\n');row['checksum_audit_exit']=rc;save();assert rc==0,'Full value/checksum query audit failed';row['status']='archiving';save();manifest=json.loads((case/'evidence/database-archive-manifest.json').read_text()) if (case/'evidence/database-archive-manifest.json').exists() else []
  for rel in ['uniform-db','hot-db','uniform-crash-db','hot-crash-db','resource-crosscheck/uniform/db','resource-crosscheck/hot/db','capacity-run/db']:
   src=case/rel
   if not src.exists():continue
   dst=ARCH/key/rel
   if src.is_symlink():
    assert any(x['relative']==rel and x['verified'] and src.resolve()==pathlib.Path(x.get('archive_path',x.get('archive'))).resolve() for x in manifest);continue
   assert not dst.exists();checks={str(p.relative_to(src)):{'bytes':p.stat().st_size,'sha256':digest(p)} for p in sorted(src.rglob('*')) if p.is_file()};dst.parent.mkdir(parents=True,exist_ok=True);shutil.copytree(src,dst)
   for f,info in checks.items():
    path=dst/f;assert path.stat().st_size==info['bytes'] and digest(path)==info['sha256']
    with path.open('rb') as file:os.fsync(file.fileno())
   manifest.append({'relative':rel,'original':str(src),'archive':str(dst),'files':checks,'verified':True});(case/'evidence/database-archive-manifest.json').write_text(json.dumps(manifest,indent=2));shutil.rmtree(src);src.symlink_to(dst,target_is_directory=True)
  archive=O/(key+'-evidence.tar.gz')
  with tarfile.open(archive,'w:gz') as tar:
   for p in sorted(case.rglob('*')):
    if p.is_file() and not p.is_symlink() and not any(x=='db' or x.endswith('-db') for x in p.relative_to(case).parts):tar.add(p,arcname=str(p.relative_to(case)),recursive=False)
  row.update(status='complete',archive_sha256=digest(archive),completed=time.strftime('%F %T %z'));save()
 assert all(digest(SRC/p)==h for p,h in expected.items());state.update(status='complete',completed=time.strftime('%F %T %z'));save();(O/'suite.exit').write_text('0\n')
except BaseException:
 state.update(status='needs_inspection',failure=traceback.format_exc());save();(O/'suite.exit').write_text('1\n');raise

"""Supplemental functional checks on CPU4-7/tmpfs during paced growth only.
These do not replace the queued SSD qualification or any performance result.
"""
import pathlib,json,subprocess,tempfile,os,time,hashlib,traceback,signal,shutil
R=pathlib.Path(__file__).resolve().parents[1];OLD=R.parent/'optimization-lab-20261206/full-results';O=R/'supplemental-linux-preflight';O.mkdir(exist_ok=False);work=pathlib.Path(tempfile.mkdtemp(prefix='tsdb-final-linux-preflight-',dir='/tmp'));s={'status':'starting','scope':'Supplemental Linux functional tests only; tmpfs andCPU4-7, not SSD acceptance or performance','records':[],'work':str(work)}
def save():
 p=O/'state.tmp';p.write_text(json.dumps(s,indent=2));p.replace(O/'state.json')
def digest(p):return hashlib.sha256(p.read_bytes()).hexdigest()
def run(label,args,timeout):
 d=work/label;d.mkdir();command=list(map(str,['taskset','-c','4-7']+args));(d/'command.json').write_text(json.dumps(command));s['active']=label;save();started=time.time()
 with (d/'run.log').open('w') as f:
  p=subprocess.Popen(command,stdout=f,stderr=subprocess.STDOUT,start_new_session=True,env=dict(os.environ,TMPDIR=str(work),LC_ALL='C'))
  try:rc=p.wait(timeout)
  except subprocess.TimeoutExpired:os.killpg(p.pid,signal.SIGKILL);p.wait();rc=124
 (d/'exit.status').write_text(str(rc)+'\n');s['records'].append({'label':label,'exit':rc,'elapsed_seconds':time.time()-started});s['active']=None;save();shutil.copytree(d,O/label);assert rc==0,label
save()
try:
 assert set([4,5,6,7]).issubset(os.sched_getaffinity(0));assert next(x for x in pathlib.Path('/proc/mounts').read_text().splitlines() if x.split()[1]=='/tmp').split()[2]=='tmpfs'
 progress=OLD/'13-balanced-batch32000/capacity-run/candidate.log';text=progress.read_text();assert 'stage_initial_points=800000000' in text and 'stage_growth_points=' not in text;deadline=progress.stat().st_mtime+7200-600;assert deadline-time.time()>1800
 expected=json.loads((R/'CANDIDATE-SHA256.json').read_text());assert all(digest(R/'candidate'/p)==h for p,h in expected.items());s.update(status='running',source_manifest_sha256=digest(R/'CANDIDATE-SHA256.json'),paced_growth_context='old13 initial800M already finished; complete before its timed query phase');save()
 for mode,flag in [('service','OFF'),('unlocked','ON')]:
  assert time.time()+600<deadline;b=work/('build-'+mode);run(mode+'-configure',['cmake','-S',R/'candidate','-B',b,'-DCMAKE_BUILD_TYPE=Release','-DTSDB_DEFAULT_UNLOCKED_FLUSH='+flag],120);run(mode+'-build',['cmake','--build',b,'-j','4'],600);run(mode+'-ctest',['ctest','--test-dir',b,'--verbose'],600);text=(O/(mode+'-ctest')/'run.log').read_text();assert '0 tests failed out of 13' in text and '[77/77]' in text and 'static_fault_injections=50 real_process_crashes=180 fault_injections=230' in text;s[mode+'_library_sha256']=digest(b/'libtsdb.a');shutil.copyfile(b/'CMakeCache.txt',O/(mode+'-CMakeCache.txt'))
 assert all(digest(R/'candidate'/p)==h for p,h in expected.items());s.update(status='pass',finished=time.strftime('%F %T %z'));save();(O/'suite.exit').write_text('0\n');shutil.rmtree(work)
except BaseException:
 s.update(status='needs_inspection',failure=traceback.format_exc());save();(O/'suite.exit').write_text('1\n');raise

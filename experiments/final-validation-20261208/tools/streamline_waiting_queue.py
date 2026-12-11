"""One-shot authorized schedule migration. Signal only proven owned controllers.
The active measurement wrapper and every descendant remain running untouched.
"""
import pathlib,os,json,signal,time,subprocess,hashlib
R=pathlib.Path(__file__).resolve().parents[1]; OLD=R.parent/'optimization-lab-20261206'; O=R/'schedule-migration';O.mkdir(exist_ok=False)
def identity(pid):
 p=pathlib.Path('/proc')/str(pid);raw=(p/'stat').read_text();return dict(pid=pid,uid=p.stat().st_uid,cwd=str((p/'cwd').resolve()),argv=(p/'cmdline').read_bytes().decode().strip('\0').split('\0'),start=raw[raw.rfind(')')+2:].split()[19],children=(p/'task'/str(pid)/'children').read_text().split())
def stop_controller(pid,cwd,script,expected_child=None):
 before=identity(pid);assert before['uid']==os.getuid() and before['cwd']==str(cwd) and before['argv'][1] in [script,str(cwd/script)]
 assert before['children']==([] if expected_child is None else [str(expected_child)])
 fd=os.pidfd_open(pid);assert identity(pid)==before
 (O/(str(pid)+'-identity.json')).write_text(json.dumps(before,indent=2));signal.pidfd_send_signal(fd,signal.SIGTERM);os.close(fd)
 for _ in range(100):
  if not pathlib.Path('/proc',str(pid)).exists():return
  time.sleep(.1)
 raise RuntimeError('controller did not exit')
# Preserve already generated logs. Neither controller has a measured child.
for pid,name,script in [(607517,'full-results','tools/run_final_full.py'),(499955,'diagnostics','tools/run_final_diagnostics.py')]:
 s=json.loads((R/name/'state.json').read_text());assert not s.get('active') and not s.get('records') and not s.get('cases')
 if name=='full-results':assert not (R/'qualification-review.json').exists()
 stop_controller(pid,R,script);(R/name).rename(R/(name+'-superseded-streamlined'))
 log=(R/(name+'-streamlined-driver.log')).open('w');p=subprocess.Popen(['python3',script],cwd=R,stdin=subprocess.DEVNULL,stdout=log,stderr=subprocess.STDOUT,start_new_session=True);(O/(name+'-pid')).write_text(str(p.pid));log.close()
# The active wrapper owns an independent process group, so stopping its Python
# parent cannot signal it. Its raw pipeline.exit is the authoritative status.
s=json.loads((OLD/'full-results/sweep.json').read_text());assert s['active']['pid']==643360 and s['cases']['13-balanced-batch32000']['status']=='running';child=identity(643360);assert child['uid']==os.getuid() and child['argv'][1]==str(OLD/'tools/full-suite/complete_acceptance.sh') and os.getpgid(643360)==643360
(O/'active-wrapper-identity.json').write_text(json.dumps(child,indent=2));(O/'prior-sweep.json').write_text(json.dumps(s,indent=2));(O/'prior-driver-source.py').write_bytes((OLD/'full-results/driver-source.py').read_bytes())
stop_controller(607515,OLD,'tools/full_sweep.py',643360)
assert identity(643360)['start']==child['start'];(O/'measurement-preserved.json').write_text(json.dumps({'wrapper_pid':643360,'start':child['start'],'signalled':False,'time':time.strftime('%F %T %z')},indent=2))
# Continue only after the exact current measurement wrapper exits naturally.
while pathlib.Path('/proc/643360').exists():
 assert identity(643360)['start']==child['start'];time.sleep(10)
case=OLD/'full-results/13-balanced-batch32000';rc=int((case/'pipeline.exit').read_text());assert rc in [0,1]
assert (case/'capacity-run/exit.status').exists() and (case/'capacity-audit/audit.exit').exists()
s=json.loads((OLD/'full-results/sweep.json').read_text());assert s['active']['pid']==643360
s['cases']['13-balanced-batch32000'].update(status='measured',pipeline_returncode=rc,finished_measurement_observed=time.strftime('%F %T %z'),scheduler_continuation='raw pipeline.exit after untouched wrapper exited; not a new measured run')
s['active']=None;s.setdefault('schedule_changes',[]).append({'reason':'User approved streamlined schedule; baseline32 duplicate omitted and100k deferred','measurement_wrapper_untouched':643360,'proof':str(O),'time':time.strftime('%F %T %z')});p=OLD/'full-results/sweep.tmp';p.write_text(json.dumps(s,indent=2));p.replace(OLD/'full-results/sweep.json')
(O/'resuming.json').write_text(json.dumps({'pipeline_exit':rc,'time':time.strftime('%F %T %z')},indent=2))
os.chdir(OLD);os.execv('/usr/bin/python3',['python3',str(OLD/'tools/full_sweep.py')])

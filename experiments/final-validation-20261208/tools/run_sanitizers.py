"""Run the entire Linux sanitizer suite after qualification, before delivery review."""
import pathlib,json,subprocess,time,os,traceback,hashlib
R=pathlib.Path(__file__).resolve().parents[1];O=R/'sanitizers';O.mkdir(exist_ok=False);state={'status':'waiting_qualification','records':[]}
def save():
 p=O/'state.tmp';p.write_text(json.dumps(state,indent=2));p.replace(O/'state.json')
save()
try:
 while not (R/'qualification/suite.exit').exists():time.sleep(30)
 assert (R/'qualification/suite.exit').read_text().strip()=='0';state['status']='running';save();b=R/'build/asan-ubsan';env=dict(os.environ,LC_ALL='C',TMPDIR=str(O),ASAN_OPTIONS='detect_leaks=1:halt_on_error=1',UBSAN_OPTIONS='halt_on_error=1:print_stacktrace=1')
 manifest=json.loads((R/'CANDIDATE-SHA256.json').read_text());assert all(hashlib.sha256((R/'candidate'/p).read_bytes()).hexdigest()==h for p,h in manifest.items())
 runtime=R/'sanitizer-runtime/root/usr/lib64'
 if runtime.is_dir():
  for key in ['LIBRARY_PATH','LD_LIBRARY_PATH']:env[key]=str(runtime)+(os.pathsep+env[key] if env.get(key) else '')
  state['runtime_sha256']={p.name:hashlib.sha256(p.read_bytes()).hexdigest() for p in runtime.iterdir() if p.is_file()};state['runtime_provenance']=json.loads((R/'sanitizer-runtime/provenance.json').read_text());save()
 for label,args,timeout in [('configure',['cmake','-S',R/'candidate','-B',b,'-DCMAKE_BUILD_TYPE=RelWithDebInfo','-DTSDB_SANITIZE=ON','-DTSDB_DEFAULT_UNLOCKED_FLUSH=ON'],300),('build',['cmake','--build',b,'-j','4'],1800),('ctest',['ctest','--test-dir',b,'--verbose'],3600)]:
  d=O/label;d.mkdir();command=list(map(str,['/usr/bin/time','-v','-o',d/'resources.log','taskset','-c','0-3']+args));(d/'command.json').write_text(json.dumps(command));state['active']=label;save()
  with (d/'run.log').open('w') as f:p=subprocess.run(command,stdout=f,stderr=subprocess.STDOUT,env=env,timeout=timeout)
  (d/'exit.status').write_text(str(p.returncode)+'\n');state['records'].append({'label':label,'exit':p.returncode});state['active']=None;save();assert p.returncode==0,label
 text=(O/'ctest/run.log').read_text();assert '0 tests failed out of 13' in text and '[77/77]' in text and 'static_fault_injections=50 real_process_crashes=180 fault_injections=230' in text;assert not any(x in text for x in ['ERROR: AddressSanitizer','runtime error:','UndefinedBehaviorSanitizer:']);assert all(hashlib.sha256((R/'candidate'/p).read_bytes()).hexdigest()==h for p,h in manifest.items());state['status']='pass';save();(O/'suite.exit').write_text('0\n')
except BaseException:
 state.update(status='needs_inspection',failure=traceback.format_exc());save();(O/'suite.exit').write_text('1\n');raise

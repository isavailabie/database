"""Restore immutable evidence into a disposable tree and independently redo audits."""
from pathlib import Path, PurePosixPath
import argparse, hashlib, json, shutil, subprocess, sys, tarfile, tempfile
R=Path(__file__).resolve().parents[1]
p=argparse.ArgumentParser();p.add_argument('--scope',choices=['all','historical','short','qualification'],default='all');args=p.parse_args()
def sha(path):return hashlib.sha256(path.read_bytes()).hexdigest()
def unpack(archive,destination):
 destination.mkdir(parents=True,exist_ok=True)
 with tarfile.open(archive) as t:
  for m in t.getmembers():
   q=PurePosixPath(m.name)
   if q.is_absolute() or '..' in q.parts or not (m.isfile() or m.isdir()):raise RuntimeError('unsafe archive member '+m.name)
  t.extractall(destination)
def run(script,*extra):
 result=subprocess.run([sys.executable,str(script),*extra],capture_output=True,text=True)
 if result.returncode:raise RuntimeError(str(script)+'\n'+result.stdout+'\n'+result.stderr)
 print(script.name+': PASS',flush=True)
manifest=json.loads((R/'backups/optimization-source-archive-manifest.json').read_text())
with tempfile.TemporaryDirectory(prefix='project2-reproduce-') as tmp:
 root=Path(tmp);final=root/'experiments/final-validation-20261208'
 if args.scope in ['all','historical']:
  unpack(R/'backups/repository-before-convergence-95ef73e.tar.gz',root)
  entry=manifest['optimization-lab-20261206'];archive=R/entry['archive'];assert sha(archive)==entry['sha256'];lab=root/'experiments/optimization-lab-20261206';unpack(archive,lab)
  for name,h in entry['files'].items():assert sha(lab/name)==h
  raw=R/'evidence/historical-full-raw-evidence.tar.gz';assert sha(raw)=='19a22a7154286ebad05a39120ba33874601834abefcb43332564754e0a36b136';target=final/'evidence/historical-full';unpack(raw,target);run(lab/'tools/verify_full_sweep.py',str(target))
 if args.scope in ['all','short']:
  raw=R/'evidence/short-screen-raw-evidence-v2.tar.gz';assert sha(raw)=='05100db39d677454fde2f41a161770fdd1617d7ed86806555f54549c7d786a46';lab=root/'short-screen';unpack(raw,lab)
  for script,extra in [('audit_linux_screen.py',[]),('audit_combined.py',['--linux']),('audit_affinity_screen.py',[]),('audit_long_service.py',[]),('audit_selective_screen.py',[])]:run(lab/'tools'/script,*extra)
 if args.scope in ['all','qualification']:
  raw=R/'evidence/qualification-and-sanitizer-evidence.tar.gz';assert sha(raw)=='892659b6d5b42a039923ff822b0e3ff9f71991dc7c3a0ba6c3f3907a6a7189e1';unpack(raw,final);unpack(R/'backups/frozen-candidate-41-files.tar.gz',final/'candidate');(final/'tools').mkdir(exist_ok=True)
  for name in ['audit_qualification.py','audit_bulk_samples.py']:shutil.copyfile(R/'tools'/name,final/'tools'/name)
  run(final/'tools/audit_qualification.py')
  san=json.loads((final/'sanitizers/state.json').read_text());log=(final/'sanitizers/ctest/run.log').read_text();assert san['status']=='pass' and [x['exit'] for x in san['records']]==[0,0,0] and '0 tests failed out of 13' in log and '[77/77]' in log and 'static_fault_injections=50 real_process_crashes=180 fault_injections=230' in log
  assert not any(x in log for x in ['ERROR: AddressSanitizer','runtime error:','UndefinedBehaviorSanitizer:']);print('sanitizer raw evidence: PASS')
print('AUDITS REPRODUCED; resource/time failures remain failures, not erased.')

"""Review frozen-source qualification, then serialize the three batch acceptance stages.
Stops for inspection on any failure; never retries or rewrites a measured result.
"""
from pathlib import Path
import hashlib,json,os,subprocess,sys,time,traceback
R=Path(__file__).resolve().parents[1];O=R/'queue-review';O.mkdir(exist_ok=False)
state={'status':'waiting_qualification','records':[]}
def sha(p):return hashlib.sha256(p.read_bytes()).hexdigest()
def save():
 p=O/'state.tmp';p.write_text(json.dumps(state,indent=2)+'\n');p.replace(O/'state.json')
def frozen():
 assert sha(R/'CANDIDATE-SHA256.json')==manifest_hash,'manifest changed'
 assert all(sha(R/'candidate'/p)==h for p,h in manifest.items()),'source changed'
def wait_suite(name,allowed):
 directory=R/name
 while not (directory/'suite.exit').exists():
  if (directory/'state.json').exists():
   x=json.loads((directory/'state.json').read_text());assert x['status'] not in ['needs_inspection','fail','failed'],name+' needs inspection'
  frozen();time.sleep(30)
 assert (directory/'suite.exit').read_text().strip()=='0',name+' failed'
 assert json.loads((directory/'state.json').read_text())['status'] in allowed,name+' unexpected state'
 frozen()
def run(label,args):
 state['status']=label;save();log=O/(label+'.log');assert not log.exists()
 with log.open('w') as f:p=subprocess.run([sys.executable,*map(str,args)],stdout=f,stderr=subprocess.STDOUT,env=dict(os.environ,LC_ALL='C'))
 state['records'].append({'label':label,'exit':p.returncode,'log_sha256':sha(log)});save();assert p.returncode==0,label
 frozen()
def atomic_new(path,value):
 assert not path.exists();temp=path.with_suffix('.tmp');temp.write_text(json.dumps(value,indent=2)+'\n');temp.replace(path)
save()
try:
 manifest_hash=sha(R/'CANDIDATE-SHA256.json');manifest=json.loads((R/'CANDIDATE-SHA256.json').read_text());frozen()
 wait_suite('qualification',['qualified_correctness_complete']);wait_suite('sanitizers',['pass'])
 run('audit-qualification',[R/'tools/audit_qualification.py']);audit=json.loads((R/'audited-qualification/audit.json').read_text());assert audit['status']=='pass' and audit['source_manifest_sha256']==manifest_hash
 # Preregistered short-screen guardrails applied to an independent larger fixture.
 comparisons=[]
 for distribution in ['uniform','hot']:
  by={x['variant']:x for x in audit['metrics'] if x['distribution']==distribution}
  for metric,minimum,maximum in [('mixed_write_throughput_median',.95,None),('mixed_scan_throughput_median',.95,None),('mixed_write_p99_us_median',None,1.10),('mixed_scan_p99_us_median',None,1.10)]:
   ratio=by['candidate'][metric]/by['balanced-control'][metric];ok=(minimum is None or ratio>=minimum) and (maximum is None or ratio<=maximum);comparisons.append(dict(distribution=distribution,metric=metric,candidate_to_balanced_ratio=ratio,passes=ok))
 review={'proceed_full':all(x['passes'] for x in comparisons),'candidate_manifest_sha256':manifest_hash,'qualification_audit_sha256':sha(R/'audited-qualification/audit.json'),'sanitizer_log_sha256':sha(R/'sanitizers/ctest/run.log'),'review_kind':'Explicit conservative throughput and p99 guardrails; full resource gates still measured separately','comparisons':comparisons}
 atomic_new(O/'qualification-review-decision.json',review);assert review['proceed_full'],'Qualification performance guardrail needs inspection'
 if (R/'qualification-review.json').exists():assert json.loads((R/'qualification-review.json').read_text())==review,'Prior review differs'
 else:atomic_new(R/'qualification-review.json',review)
 state['status']='waiting_16k_32k_full_and_diagnostics';save();wait_suite('full-results',['complete']);wait_suite('diagnostics',['complete']);run('audit-16k-32k',[R/'tools/audit_final_results.py'])
 # User's noon delivery policy:100k must not delay the first repository delivery.
 state['status']='waiting_first_stage_push_before_100k';save()
 while not (R/'first-stage-push-receipt.json').exists():frozen();time.sleep(30)
 receipt=json.loads((R/'first-stage-push-receipt.json').read_text());assert receipt['candidate_manifest_sha256']==manifest_hash and receipt['remote_verified'] is True and len(receipt['commit'])==40
 state['first_stage_push']=receipt;save()
 # Last performance stage. All optimization is frozen and prior performance work is done.
 run('full-100k',[R/'tools/run_final_full.py','--batches',100000,'--output-name','full-results-100k'])
 run('diagnostics-100k',[R/'tools/run_final_diagnostics.py','--batches',100000,'--full-output','full-results-100k','--output-name','diagnostics-100k','--skip-baseline-checksum'])
 run('audit-100k',[R/'tools/audit_final_results.py','--batches',100000,'--full-output','full-results-100k','--diagnostics-output','diagnostics-100k','--output-name','audited-final-100k','--skip-baseline-checksum'])
 run('audit-all-batches',[R/'tools/audit_all_batches.py']);state['status']='all_tests_audited_delivery_pending';save();(O/'suite.exit').write_text('0\n')
except BaseException:
 state.update(status='needs_inspection',failure=traceback.format_exc());save();(O/'suite.exit').write_text('1\n');raise

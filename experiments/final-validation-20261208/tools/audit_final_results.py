"""Audit final two full cases and every additional diagnostic without editing raw data."""
import pathlib,json,hashlib,re,math,csv,statistics,tarfile,subprocess,sys,tempfile,shutil,argparse
p=argparse.ArgumentParser();p.add_argument("--batches",nargs="+",type=int,choices=[16000,32000,100000],default=[16000,32000]);p.add_argument("--full-output",default="full-results");p.add_argument("--diagnostics-output",default="diagnostics");p.add_argument("--output-name",default="audited-final");p.add_argument("--skip-baseline-checksum",action="store_true");args=p.parse_args();assert len(args.batches)==len(set(args.batches));assert all(x and pathlib.Path(x).name==x and x not in [".",".."] for x in [args.full_output,args.diagnostics_output,args.output_name]);BATCHES=args.batches;BASELINE_CASES=[] if args.skip_baseline_checksum else ["01-baseline-batch16000"];EXPECTED_DIAGNOSTIC_STAGES=1+18*len(BATCHES)+len(BASELINE_CASES)
from audit_bulk_samples import verify as verify_bulk_samples
R=pathlib.Path(__file__).resolve().parents[1];F=R/args.full_output;D=R/args.diagnostics_output;OUT=R/args.output_name;OUT.mkdir(exist_ok=True)
def need(x,message):
 if not x:raise RuntimeError(message)
def sha(p):
 h=hashlib.sha256()
 with p.open('rb') as f:
  for block in iter(lambda:f.read(4194304),b''):h.update(block)
 return h.hexdigest()
def metrics(text):
 result={}
 for token in text.split():
  if '=' not in token:continue
  k,v=token.split('=',1)
  try:v=float(v) if any(c in v for c in '.eE') else int(v)
  except ValueError:continue
  need(math.isfinite(v),'nonfinite '+k);result[k]=v
 return result
def checksum(directory,logname='run.log'):
 t=(directory/logname).read_text();need((directory/'exit.status').read_text().strip()=='0','checksum exit');lines=[x.split() for x in t.splitlines() if x.startswith('QUERY ')];need(len(lines)==100 and [int(x[1]) for x in lines]==list(range(1,101)),'checksum query samples');need(all(int(x[3])==10000000 for x in lines),'checksum query size');result=metrics(next(x for x in t.splitlines() if x.startswith('RESULT ')));need(result['verified_points']==1200000000 and result['query_points']==10000000 and result['query_repeats']==100,'checksum model scope');need(all(int(x[4])==result['expected_checksum'] for x in lines),'query checksum mismatch');times=sorted(float(x[2]) for x in lines);need(all(math.isfinite(x) and x>0 for x in times),'checksum times')
 for p in [50,95,99]:need(result[f'query_p{p}_us']==times[math.ceil(p/100*100)-1],'checksum quantile mismatch')
 return result
san=R/'sanitizers';san_state=json.loads((san/'state.json').read_text());need(san_state['status']=='pass' and (san/'suite.exit').read_text().strip()=='0','Linux sanitizer suite incomplete');need([(x['label'],x['exit']) for x in san_state['records']]==[('configure',0),('build',0),('ctest',0)],'sanitizer stage coverage');san_log=(san/'ctest/run.log').read_text();need('0 tests failed out of 13' in san_log and '[77/77]' in san_log and not any(x in san_log for x in ['ERROR: AddressSanitizer','runtime error:','UndefinedBehaviorSanitizer:']),'sanitizer evidence');qual_audit=json.loads((R/'audited-qualification/audit.json').read_text());need(qual_audit['status']=='pass','independent qualification audit missing')
full=json.loads((F/'state.json').read_text());need(full['status']=='complete' and (F/'suite.exit').read_text().strip()=='0','final full incomplete');need(set(full['cases'])=={'candidate-batch'+str(b) for b in BATCHES},'full batch coverage');need(full.get('planned_batches')==BATCHES,'full plan mismatch');manifest=json.loads((R/'CANDIDATE-SHA256.json').read_text());cases={};queries=[]
q=json.loads((R/'qualification/state.json').read_text());need(q['status']=='qualified_correctness_complete','qualification provenance missing')
for name,h in q['binary_sha256']['candidate'].items():need(full['binary_sha256'].get(name)==h,'full binary differs from qualified binary '+name)
for batch in BATCHES:
 key='candidate-batch'+str(batch);row=full['cases'][key];case=F/key;need(row['status']=='complete' and row['audit_exit']==0 and row['checksum_audit_exit']==0,'full case failed');archive=F/(key+'-evidence.tar.gz');need(sha(archive)==row['archive_sha256'],'raw archive checksum')
 with tarfile.open(archive) as tar:
  for member in tar.getmembers():
   path=pathlib.PurePosixPath(member.name);need(member.isfile() and not path.is_absolute() and '..' not in path.parts,'unsafe evidence member');need(hashlib.sha256(tar.extractfile(member).read()).hexdigest()==sha(case/member.name),'raw evidence changed '+member.name)
 with tarfile.open(case/'evidence/source.tar.gz') as tar:
  for name,h in manifest.items():need(hashlib.sha256(tar.extractfile(name).read()).hexdigest()==h,'measured source mismatch '+name)
 # Re-run the checker in an isolated evidence copy, never overwrite the measured summary.
 with tempfile.TemporaryDirectory(prefix=key+'-',dir=OUT) as temp:
  copy=pathlib.Path(temp)/key;shutil.copytree(case,copy,symlinks=True);p=subprocess.run([sys.executable,str(R/'tools/full-suite/verify_acceptance_results.py'),str(copy)],capture_output=True,text=True);need(p.returncode==0,p.stdout+p.stderr);checked=json.loads((copy/'verified-summary.json').read_text());need(checked==json.loads((case/'verified-summary.json').read_text())==row['gates'],'summary mismatch')
 cases[key]=checked;queries.append(dict(configuration=key,**checksum(case/'checksum-query-audit')))
diag=json.loads((D/'state.json').read_text());need(diag['status']=='complete' and (D/'suite.exit').read_text().strip()=='0' and len(diag['records'])==EXPECTED_DIAGNOSTIC_STAGES,'diagnostics incomplete');need(diag.get('planned_batches')==BATCHES and diag.get('baseline_checksum_cases')==BASELINE_CASES,'diagnostic plan mismatch');rows={};proof={}
for row in diag['records']:
 label=row['label'];need(label not in rows,'duplicate diagnostic');d=D/label;need(row['exit']==int((d/'exit.status').read_text())==0,label+' exit');need(row['metrics']==metrics((d/'run.log').read_text()),label+' metrics mismatch');command=json.loads((d/'command.json').read_text());need(command[:2]==['/usr/bin/time','-v'] and command[4:7]==['taskset','-c','0-3'],label+' command');resource=(d/'resources.log').read_text();match=re.search(r'Maximum resident set size \(kbytes\):\s*(\d+)',resource);need(match is not None and int(match[1])>0 and re.search(r'Exit status:\s*0\b',resource),label+' resources');rows[label]=dict(row,os_peak_rss_bytes=int(match[1])*1024)
 for name in ['run.log','command.json','resources.log','exit.status']:proof[str((d/name).relative_to(R))]=sha(d/name)
for name in ['libtsdb.a','final_bulk_probe','final_capacity_audit_checksum']:
 matches=[h for path,h in diag['binary_sha256'].items() if path.endswith('/build/service/'+name)];need(matches==[full['binary_sha256'][name]],'diagnostic binary mismatch '+name)
wal=[];bulk=[]
for batch in BATCHES:
 for hot in [False,True]:
  name=f'wal-b{batch}-'+('hot' if hot else 'uniform');seed=rows[name+'-seed']['metrics'];tail=rows[name+'-crash']['metrics'];v=rows[name+'-verify']['metrics'];need(seed['points']==seed['recovered_points']==100000000 and seed['batch_points']==batch and seed['unlocked_flush']==1,'WAL seed scope');need(tail['tail_in_memtable']==tail['tail_points']==batch and tail['wal_bytes_before_crash']>0,'WAL tail not proved');need(v['verified_points']==100000000+batch and v['seed_points']==100000000 and v['tail_points']==batch and v['wal_bytes_before']==v['wal_bytes_replayed']==tail['wal_bytes_before_crash']>0,'WAL replay proof');wal.append(dict(batch_points=batch,distribution='hot' if hot else 'uniform',**v))
 for v in ['formal-baseline','candidate']:
  samples=[]
  for repeat in [1,2,3]:
   name=f'bulk800m-r{repeat}-b{batch}-{v}';m=rows[name]['metrics'];sample=D/(name+'-db.write-samples.csv');verify_bulk_samples(m,sample,D/name/'resources.log');proof[str(sample.relative_to(R))]=sha(sample);a=rows[name+'-values']['metrics'];need(m['points']==a['verified_points']==800000000 and m['batch_points']==batch,'bulk model scope');need(math.isclose(m['points_per_second'],800000000/m['total_seconds_including_drain'],rel_tol=1e-10) and math.isclose(m['total_seconds_including_drain'],m['loop_seconds']+m['drain_seconds'],rel_tol=1e-4),'bulk timing');need(m['highest_complete_second_points']>0 and m['peak_single_batch_points_per_second']>0,'bulk peaks');need(m['bulk_unlocked_flush']==int(v=='candidate'),'bulk profile');need(m['preclose_visible_commits']==math.ceil(800000000/batch) and m['preclose_wal_syncs']>0 and m['preclose_flush_count']>0,'bulk WAL/commit observability');samples.append(dict(m,os_peak_rss_bytes=rows[name]['os_peak_rss_bytes']))
  out={'variant':v,'batch_points':batch}
  for k in ['total_seconds_including_drain','points_per_second','highest_complete_second_points','peak_single_batch_points_per_second','write_p50_us','write_p95_us','write_p99_us','write_max_us','preclose_wal_syncs','preclose_visible_commits','preclose_wal_bytes_written','preclose_flush_count','preclose_compaction_count','preclose_wal_sync_ns','preclose_flush_ns','preclose_compaction_ns','os_peak_rss_bytes']:
   out[k+'_median']=statistics.median(m[k] for m in samples);out[k+'_min']=min(m[k] for m in samples);out[k+'_max']=max(m[k] for m in samples)
  bulk.append(out)
for key in BASELINE_CASES:queries.append(dict(configuration=key,**checksum(D/(key+'-checksum-query'))))
for name,data in [('bulk.csv',bulk),('wal.csv',wal),('checksum-query.csv',queries)]:
 with (OUT/name).open('w',newline='') as f:
  w=csv.DictWriter(f,fieldnames=list(data[0]),lineterminator='\n');w.writeheader();w.writerows(data)
report={'status':'configured_batch_stage_complete','not_all_resource_gates_necessarily_pass':True,'full_cases':cases,'planned_batches':BATCHES,'global_completion_requires_delivery_audit':True,'matched_nonempty_wal_cases':2*len(BATCHES),'paired800M_trials':6*len(BATCHES),'diagnostic_stages':EXPECTED_DIAGNOSTIC_STAGES,'bulk':bulk,'checksum_queries':queries,'source_manifest_sha256':sha(R/'CANDIDATE-SHA256.json'),'Linux_sanitizers':'13_of_13_pass','sanitizer_raw_log_sha256':sha(san/'ctest/run.log'),'qualification_audit_sha256':sha(R/'audited-qualification/audit.json'),'raw_diagnostic_sha256':proof,'scope_notes':['Shared host; physical SSD model unverified','512MiB is a measured RSS gate, not a cgroup restriction','All query percentiles describe100 warmed samples','Full capacity initial_seconds excludes final drain; separate800M bulk includes Flush/settle/Close','Matched WAL oracles include independent model workspace and do not replace primary engine RSS/time']};(OUT/'audit.json').write_text(json.dumps(report,indent=2)+'\n');print('CONFIGURED STAGE AUDIT PASS',BATCHES,'diagnostic_stages',EXPECTED_DIAGNOSTIC_STAGES,'global delivery still requires all configured stages')

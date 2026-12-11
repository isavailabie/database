"""Independent final qualification audit. Does not approve or modify measured evidence."""
import pathlib,json,hashlib,re,math,statistics,csv
from audit_bulk_samples import verify as verify_bulk_samples
R=pathlib.Path(__file__).resolve().parents[1];O=R/'qualification';OUT=R/'audited-qualification';OUT.mkdir(exist_ok=True)
def need(ok,message):
 if not ok:raise RuntimeError(message)
def sha(p):return hashlib.sha256(p.read_bytes()).hexdigest()
def metrics(text):
 out={}
 for token in text.split():
  if '=' not in token:continue
  k,v=token.split('=',1)
  try:v=float(v) if any(c in v for c in '.eE') else int(v)
  except ValueError:continue
  need(math.isfinite(v),'nonfinite metric '+k);out[k]=v
 return out
s=json.loads((O/'state.json').read_text());need(s['status']=='qualified_correctness_complete' and (O/'suite.exit').read_text().strip()=='0','qualification incomplete');need(len(s['records'])==128,'qualification stage count mismatch');rows={};proof={}
for row in s['records']:
 label=row['label'];need(label not in rows,'duplicate label');d=O/label;need(row['exit']==int((d/'exit.status').read_text())==0,label+' exit');command=json.loads((d/'command.json').read_text());need(command[:2]==['/usr/bin/time','-v'] and command[4:7]==['taskset','-c','0-3'],label+' CPU/time command');need(row['metrics']==metrics((d/'run.log').read_text()),label+' metrics');resource=(d/'resources.log').read_text();match=re.search(r'Maximum resident set size \(kbytes\):\s*(\d+)',resource);need(match is not None and int(match[1])>0 and re.search(r'Exit status:\s*0\b',resource),label+' RSS/exit evidence');rows[label]=dict(row,os_peak_rss_bytes=int(match[1])*1024)
 for name in ['exit.status','command.json','run.log','resources.log']:proof[str((d/name).relative_to(R))]=sha(d/name)
manifest=json.loads((R/'CANDIDATE-SHA256.json').read_text());need(all(sha(R/'candidate'/p)==h for p,h in manifest.items()),'candidate source changed')
for mode,flag in [('service','OFF'),('unlocked-validation','ON')]:
 for i in [1,2,3]:
  t=(O/f'{mode}-ctest-r{i}/run.log').read_text();need('0 tests failed out of 13' in t and '[77/77]' in t and 'static_fault_injections=50 real_process_crashes=180 fault_injections=230' in t and '36 background-flush crashes recovered correctly' in t,'CTest coverage '+mode)
 for i in [1,2]:need('36 background-flush crashes recovered correctly' in (O/f'{mode}-extra-crash-r{i}/run.log').read_text(),'extra crashes')
 cache=(R/f'build/{mode}/CMakeCache.txt').read_text();need('TSDB_DEFAULT_UNLOCKED_FLUSH:BOOL='+flag in cache,'default mode')
 for target in ['tsdb','tsdb_tests','tsdb_bench','tsdb_mixed_bench','tsdb_flush_crash_test','tsdb_flush_compaction_stress']:
  flags=(R/f'build/{mode}/CMakeFiles/{target}.dir/flags.make').read_text();need(('-DTSDB_DEFAULT_UNLOCKED_FLUSH=1' in flags)==(flag=='ON'),'translation unit macro mismatch '+target)
need(rows['shared-seed-oracle']['metrics']['verified_points']==100000000,'shared fixture independent oracle')
refs=['formal-baseline','balanced-control','candidate'];table=[];agg=[];fingerprint=None
for v in refs:
 for batch in [16000,32000,100000]:
  label=f'{v}-bulk-smoke-b{batch}';need(rows[label]['metrics']['points']==rows[label+'-verify']['metrics']['verified_points']==1000003,'partial batch smoke');command=json.loads((O/label/'command.json').read_text());sample=O/(pathlib.Path(command[9]).name+'.write-samples.csv');verify_bulk_samples(rows[label]['metrics'],sample,O/label/'resources.log');proof[str(sample.relative_to(R))]=sha(sample)
 for i in [1,2,3]:
  m=rows[f'r{i}-{v}-open100m']['metrics'];fp=tuple(m[k] for k in ['verified_points','data_hash','query_points','query_hash']);need(fp[0]==100000000,'open full scan count')
  if fingerprint is None:fingerprint=fp
  need(fp==fingerprint,'fingerprint mismatch')
  for mode in ['uniform','hot']:
   p=f'r{i}-{v}-{mode}';seed=rows[p+'-seed']['metrics'];m=rows[p+'-mixed']['metrics'];a=rows[p+'-values']['metrics'];need(seed['points']==seed['recovered_points']==10000000 and seed['batch_points']==16000,'seed scope');need(m['seconds']>=30 and m['writers']==4 and m['readers']==16 and m['expire_calls']>=5 and m['historical_read_points']>0,'mixed scope');need(all(m[k]==0 for k in ['write_errors','scan_errors','expire_errors']),'mixed errors');need(m['verified_final_points']==10000000+m['written']-m['expired_points']==a['verified_points'],'mixed independent count');need(a['verified_appended_points']==m['written'] and min(a[f'writer{k}_points'] for k in range(4))>0 and sum(a[f'writer{k}_points'] for k in range(4))==m['written'],'writer progress')
   if v=='candidate':need(seed['unlocked_flush']==1 and m['unlocked_flush']==0,'bulk/service profile')
 for mode in ['uniform','hot']:
  row={'variant':v,'distribution':mode}
  for key in ['open_seconds','verify_seconds','query_seconds']:
   values=[rows[f'r{i}-{v}-open100m']['metrics'][key] for i in [1,2,3]];row[key+'_median']=statistics.median(values);row[key+'_min']=min(values);row[key+'_max']=max(values)
  for stage,keys in [('seed',['seconds','throughput','write_p99_us']),('mixed',['write_throughput','scan_throughput','write_p99_us','scan_p99_us'])]:
   for key in keys:
    values=[rows[f'r{i}-{v}-{mode}-{stage}']['metrics'][key] for i in [1,2,3]];row[stage+'_'+key+'_median']=statistics.median(values);row[stage+'_'+key+'_min']=min(values);row[stage+'_'+key+'_max']=max(values)
  row['mixed_max_OS_peak_RSS_MiB']=max(rows[f'r{i}-{v}-{mode}-mixed']['os_peak_rss_bytes'] for i in [1,2,3])/1048576;table.append(row)
 for window in [1,100]:
  label=f'{v}-aggregate10m-w{window}';lines=[x for x in (O/label/'run.log').read_text().splitlines() if x.startswith('operation=')];need(len(lines)==5 and {x.split()[0] for x in lines}=={'operation='+x for x in ['count','sum','min','max','avg']},'aggregate operation coverage')
  for line in lines:
   m=metrics(line);need(m['points']==10000000 and m['series']==100 and m['window_ms']==window and m['repeats']==3 and m['results_per_run']==10000000/window,'aggregate scope');need(0<m['min_seconds']<=m['median_seconds']<=m['max_seconds'],'aggregate duration');agg.append({'variant':v,'window':window,'operation':line.split()[0].split('=')[1],'median_seconds':m['median_seconds'],'OS_peak_RSS_MiB':rows[label]['os_peak_rss_bytes']/1048576})
for name,data in [('metrics.csv',table),('aggregate.csv',agg)]:
 with (OUT/name).open('w',newline='') as f:
  w=csv.DictWriter(f,fieldnames=list(data[0]),lineterminator='\n');w.writeheader();w.writerows(data)
(OUT/'audit.json').write_text(json.dumps({'status':'pass','stages':128,'scope':'Qualification only; full acceptance and paired800M diagnostics required separately','source_manifest_sha256':sha(R/'CANDIDATE-SHA256.json'),'fingerprint':fingerprint,'metrics':table,'aggregate':agg,'raw_evidence_sha256':proof},indent=2)+'\n');print('QUALIFICATION RAW AUDIT PASS; performance tradeoffs still require review')

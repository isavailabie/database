"""Audit immutable downloaded freeze/iteration3 evidence; no raw files modified."""
import pathlib,json,re,hashlib,math,statistics,csv
R=pathlib.Path(__file__).resolve().parents[1];E=R/'evidence';T=E/'optimization-lab-20261207-iteration3';F=E/'optimization-lab-20261207';OUT=R/'audited-prior';OUT.mkdir(exist_ok=True)
def need(value,msg):
 if not value:raise RuntimeError(msg)
def parse(text):
 out={}
 for token in text.split():
  if '=' not in token:continue
  k,v=token.split('=',1)
  try:v=float(v) if any(x in v for x in '.eE') else int(v)
  except ValueError:continue
  need(math.isfinite(v),'nonfinite '+k);out[k]=v
 return out

def audit(root,filename,expected_count,expected_status):
 s=json.loads((root/filename).read_text());need(s['status']==expected_status and (root/'suite.exit').read_text().strip()=='0','suite status');need(len(s['records'])==expected_count,'record count');seen=set()
 for row in s['records']:
  label=row['label'];need(label not in seen,'duplicate stage');seen.add(label);d=root/label
  need(row['exit']==int((d/'exit.status').read_text())==0,label+' exit mismatch')
  command=json.loads((d/'command.json').read_text());need(command[:2]==['/usr/bin/time','-v'] and command[4:7]==['taskset','-c','0-3'],label+' CPU/time wrapper')
  need(parse((d/'run.log').read_text())==row['metrics'],label+' metrics mismatch')
  resources=(d/'resources.log').read_text();rss=re.search(r'Maximum resident set size \(kbytes\):\s*(\d+)',resources);need(rss is not None and int(rss[1])>0 and re.search(r'Exit status:\s*0\b',resources),label+' resource evidence');row['audited_os_peak_rss_bytes']=int(rss[1])*1024
 return s,{r['label']:r for r in s['records']}

original=json.loads((F/'freeze-validation/results.json').read_text());need(original['status']=='needs_inspection' and original['records'][-1]['exit']==8 and (F/'freeze-validation/suite.exit').read_text().strip()=='1','original failing run missing')
freeze,fr=audit(F/'freeze-validation-fixed','results.json',34,'pass')
for i in [1,2,3]:
 text=(F/'freeze-validation-fixed'/f'freeze-fixed-ctest-r{i}'/'run.log').read_text();need('0 tests failed out of 11' in text,'freeze CTest coverage')
for variant in ['freeze-received','freeze-fixed']:
 for i in [1,2,3]:
  text=(F/'freeze-validation-fixed'/f'{variant}-boundary-r{i}'/'run.log').read_text();need(text.count('PASS sharded=')==2 and 'verified_points=1100' in text,'deterministic WAL/view boundary')
third,tr=audit(T/'results','state.json',169,'complete');need(all(x['status']=='preflight_pass' for x in third['candidates'].values()),'candidate rejection missed')
variants=['control','query-only','aggregate-spill','freeze-query','freeze-query-spill','freeze-fixed'];table=[];aggregates=[]
for v in variants:
 if v in third['candidates']:
  need(hashlib.sha256((T/v/'src/tsdb.cpp').read_bytes()).hexdigest()==third['candidates'][v]['source_sha256'],'measured source mismatch '+v)
 for repeat in [1,2,3]:
  m=tr[f'r{repeat}-{v}-open']['metrics'];ref=tr[f'r{repeat}-control-open']['metrics'];need(all(m[k]==ref[k] for k in ['verified_points','data_hash','query_points','query_hash']) and m['verified_points']==100000000,'shared full data fingerprint')
  for mode in ['uniform','hot']:
   prefix=f'r{repeat}-{v}-{mode}';seed=tr[prefix+'-seed']['metrics'];mixed=tr[prefix+'-mixed']['metrics'];values=tr[prefix+'-values']['metrics'];need(seed['points']==seed['recovered_points']==10000000 and seed['batch_points']==16000,'seed scope')
   need(mixed['writers']==4 and mixed['readers']==16 and mixed['seconds']>=30 and mixed['expire_calls']>=5 and mixed['historical_read_points']>0,'mixed scope')
   need(all(mixed[k]==0 for k in ['write_errors','scan_errors','expire_errors']),'mixed errors');need(mixed['verified_final_points']==10000000+mixed['written']-mixed['expired_points']==values['verified_points'],'full point accounting');need(values['verified_appended_points']==mixed['written'] and sum(values[f'writer{i}_points'] for i in range(4))==mixed['written'] and all(values[f'writer{i}_points']>0 for i in range(4)),'writer/value oracle')
 for mode in ['uniform','hot']:
  row={'variant':v,'distribution':mode,'open_median_seconds':statistics.median(tr[f'r{i}-{v}-open']['metrics']['open_seconds'] for i in [1,2,3]),'single_series_full_fingerprint_scan_median_seconds':statistics.median(tr[f'r{i}-{v}-open']['metrics']['verify_seconds'] for i in [1,2,3]),'joint_query_median_seconds':statistics.median(tr[f'r{i}-{v}-open']['metrics']['query_seconds'] for i in [1,2,3])}
  for key in ['write_throughput','scan_throughput','write_p99_us','scan_p99_us']:
   values=[tr[f'r{i}-{v}-{mode}-mixed']['metrics'][key] for i in [1,2,3]];row[key+'_median']=statistics.median(values);row[key+'_min']=min(values);row[key+'_max']=max(values)
  row['mixed_os_peak_rss_MiB_max']=max(tr[f'r{i}-{v}-{mode}-mixed']['audited_os_peak_rss_bytes'] for i in [1,2,3])/1048576;table.append(row)
 for window in [1,100]:
  name=f'{v}-aggregate10m-w{window}';d=T/'results'/name;lines=[x for x in (d/'run.log').read_text().splitlines() if x.startswith('operation=')];need(len(lines)==5,'aggregate operation coverage')
  for line in lines:
   m=parse(line);need(m['points']==10000000 and m['series']==100 and m['window_ms']==window and m['repeats']==3 and m['results_per_run']==10000000/window,'aggregate scope');need(0<m['min_seconds']<=m['median_seconds']<=m['max_seconds'],'aggregate duration')
   aggregates.append({'variant':v,'window':window,'operation':line.split()[0].split('=',1)[1],'median_seconds':m['median_seconds'],'min_seconds':m['min_seconds'],'max_seconds':m['max_seconds'],'results_per_run':m['results_per_run'],'os_peak_rss_MiB':tr[name]['audited_os_peak_rss_bytes']/1048576})
for filename,rows in [('iteration3-metrics.csv',table),('iteration3-aggregate.csv',aggregates)]:
 with (OUT/filename).open('w',newline='') as f:
  w=csv.DictWriter(f,fieldnames=list(rows[0]),lineterminator='\n');w.writeheader();w.writerows(rows)
(OUT/'audit.json').write_text(json.dumps({'status':'pass','freeze_successful_stages':34,'iteration3_successful_stages':169,'raw_logs_exits_commands_rss_metrics_and_oracles_consistent':True,'prior_original_freeze_failure_preserved':True,'scope':'diagnostics, not complete final acceptance','third_rows':table,'aggregate_rows':aggregates},indent=2));print('AUDIT PASS:34freeze+169iteration3 stages; raw evidence remains unchanged. Negative single-series/mixed metrics retained.')

from pathlib import Path
from statistics import median
P=Path('experiments/read-write-screen/multi')
def read(name):return (P/(name+'.log')).read_text().splitlines()
def metrics(t):return dict(x.split('=',1) for x in t.split() if '=' in x)
def compare(key,f,v):
 a,b=[[f(i,n) for i in range(3)] for n in ['base',v]]
 print(key, round(median(a),6),round(median(b),6),round(100*(median(b)/median(a)-1),1),[round(100*(y/x-1),1) for x,y in zip(a,b)])
for k in ['write_throughput','scan_throughput','write_p99_us','scan_p99_us']:
 compare(k,lambda i,v:float(metrics(read(f'mixed-{i}-{v}')[-1])[k]),'wal-read')
for n in [1,100,10000]:
 for j in [2,3]:
  compare(f'scan{n}-{j}',lambda i,v:float(next(l for l in read(f'scan-{i}-{v}') if l.startswith(str(n)+' 0 ')).split()[j]),'scan-plan')
for w in [1,100]:
 for op in ['count','sum','min','max','avg']:
  compare(f'agg{w}-{op}',lambda i,v:float(metrics(next(l for l in read(f'aggregate-{i}-{v}-{w}') if l.startswith('operation='+op+' ')))['median_seconds']),'agg-series')
if (P/'bulk-wal-direct-2-100000-values.log').exists():
 for b in [16000,32000,100000]:
  for k in ['seconds','write_p99_us']:
   compare(f'bulk{b}-{k}',lambda i,v:float(metrics(read(f'bulk-{v}-{i}-{b}')[-1])[k]),'wal-direct')
for n in [1,100,10000]:
 for j in [2,3]:
  compare(f'paired-scan{n}-{j}',lambda i,v:float(next(l for l in read(f'pair-{i}-{v}-scan') if l.startswith(str(n)+' 0 ')).split()[j]),'combined')
for w in [1,100]:
 for op in ['count','sum','min','max','avg']:
  compare(f'paired-agg{w}-{op}',lambda i,v:float(metrics(next(l for l in read(f'pair-{i}-{v}-agg{w}') if l.startswith('operation='+op+' ')))['median_seconds']),'combined')
for op in ['count','sum','min','max','avg']:
 compare(f'first-agg100-{op}',lambda i,v:float(metrics(next(l for l in read(f'first-{i}-{v}') if l.startswith('operation='+op+' ')))['first_seconds']),'combined')

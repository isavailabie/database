"""Recompute bulk request quantiles and fixed complete-second peaks from raw samples."""
import csv,hashlib,math,pathlib,json,sys

def need(ok,message):
 if not ok:raise RuntimeError(message)
def verify(metrics,path,resources=None):
 path=pathlib.Path(path)
 with path.open(newline='') as f:
  reader=csv.DictReader(f);need(reader.fieldnames==['batch_points','completion_second','write_seconds'],'sample columns');samples=list(reader)
 count=int(metrics['points']);batch=int(metrics['batch_points']);need(len(samples)==math.ceil(count/batch)==metrics['write_samples'],'batch sample count');bins={};latencies=[];rates=[];total=0;previous=-1
 for i,s in enumerate(samples):
  n=int(s['batch_points']);second=int(s['completion_second']);seconds=float(s['write_seconds']);need(n==min(batch,count-i*batch),'sample batch size');need(second>=max(previous,0),'sample completion order');need(second<=int(metrics['loop_seconds']),'sample outside loop');need(math.isfinite(seconds) and seconds>0,'sample duration');previous=second;total+=n;bins[second]=bins.get(second,0)+n;latencies.append(seconds*1e6);rates.append(n/max(seconds,1e-9))
 need(total==count,'sample point sum');need(sum(latencies)/1e6<=metrics['loop_seconds']*(1+1e-9),'request time exceeds loop time');latencies.sort()
 for p in [50,95,99]:need(math.isclose(metrics[f'write_p{p}_us'],latencies[math.ceil(p/100*len(latencies))-1],rel_tol=1e-12),'request quantile mismatch')
 need(math.isclose(metrics['write_max_us'],max(latencies),rel_tol=1e-12),'request maximum mismatch');need(math.isclose(metrics['peak_single_batch_points_per_second'],max(rates),rel_tol=1e-12),'single-batch peak mismatch');complete=max([n for second,n in bins.items() if second<int(metrics['loop_seconds'])] or [0]);need(complete==metrics['highest_complete_second_points'],'complete-second peak mismatch');need(metrics['sample_file_output_after_timing']==1,'sample output scope missing')
 if resources is not None:
  line=next(x for x in pathlib.Path(resources).read_text().splitlines() if 'Elapsed (wall clock)' in x);parts=[float(x) for x in line.rsplit(': ',1)[1].strip().split(':')];elapsed=sum(value*60**i for i,value in enumerate(reversed(parts)));rounding=1.05 if len(parts)==3 else .05;need(metrics['total_seconds_including_drain']<=elapsed+rounding,'reported timed work exceeds full-process OS elapsed time')
 return {'status':'pass','samples':len(samples),'points':total,'sample_sha256':hashlib.sha256(path.read_bytes()).hexdigest(),'complete_second_peak':complete,'request_p99_us':latencies[math.ceil(.99*len(latencies))-1]}

if __name__=='__main__':
 need(len(sys.argv) in [3,4],'usage: audit_bulk_samples.py RUN_LOG SAMPLES_CSV [GNU_TIME_RESOURCES]');lines=pathlib.Path(sys.argv[1]).read_text().splitlines();line=next(x for x in lines if x.startswith('RESULT '));m={}
 for token in line.split():
  if '=' not in token:continue
  k,v=token.split('=',1)
  try:m[k]=float(v) if any(c in v for c in '.eE') else int(v)
  except ValueError:pass
 print(json.dumps(verify(m,sys.argv[2],sys.argv[3] if len(sys.argv)==4 else None),indent=2))

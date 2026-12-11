"""Read-only shared-filesystem availability trace; no benchmark control or signals."""
import pathlib,os,json,time,datetime
R=pathlib.Path(__file__).resolve().parents[1];path=R/'shared-filesystem-availability.jsonl';target=R.parent/'optimization-lab-20261206/full-results'
with path.open('x') as f:
 while True:
  s=os.statvfs(target);row={'time_utc':datetime.datetime.now(datetime.timezone.utc).isoformat(),'epoch':time.time(),'available_bytes':s.f_bavail*s.f_frsize,'free_including_reserved_bytes':s.f_bfree*s.f_frsize,'total_bytes':s.f_blocks*s.f_frsize};f.write(json.dumps(row)+'\n');f.flush()
  done=R/'diagnostics/suite.exit'
  if done.exists() and done.read_text().strip()=='0':break
  time.sleep(10)

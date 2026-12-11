"""Read-only progress monitoring. Never signals, starts, or modifies benchmark jobs."""
import pathlib,json,time,datetime
R=pathlib.Path(__file__).resolve().parents[1];OLD=R.parent/'optimization-lab-20261206/full-results';last=None
files={'old':OLD/'sweep.json','wal':OLD/'wal-tail-supplements/results.json','qualification':R/'qualification/state.json','sanitizers':R/'sanitizers/state.json','final_full':R/'full-results/state.json','diagnostics':R/'diagnostics/state.json'}
def read(path):
 try:return json.loads(path.read_text())
 except (FileNotFoundError,json.JSONDecodeError):return {}
while True:
 raw={name:read(p) for name,p in files.items()};snap={}
 for name,s in raw.items():
  a=s.get('active') or {};snap[name]={'status':s.get('status'),'records':len(s.get('records',[])),'active':a.get('label') if isinstance(a,dict) else a}
  if isinstance(a,dict) and a.get('command'):snap[name]['command']=a['command'][:2]
  if name in ['old','final_full']:snap[name]['cases']={k:v.get('status') for k,v in s.get('cases',{}).items()}
 for name,s in raw.items():
  failures=[x.get('label',x.get('key')) for x in s.get('records',[]) if x.get('status')=='fail' or x.get('exit',0)!=0]
  if failures:snap[name]['failed_records']=failures
 main=raw['old'];active=[k for k,v in main.get('cases',{}).items() if v.get('status') in ['running','measured','audited','archiving']]
 for key in active:
  s=read(OLD/key/'results.json');snap['course_progress']={'case':key,'status':s.get('status'),'records':[(x['label'],x.get('status')) for x in s.get('records',[])]}
 for key,row in raw['final_full'].get('cases',{}).items():
  if row.get('status')=='running':
   c=read(R/'full-results'/key/'results.json');snap['final_course_progress']={'case':key,'status':c.get('status'),'records':[(x['label'],x.get('status')) for x in c.get('records',[])]}
 if snap!=last:print('PROGRESS',datetime.datetime.now().isoformat(),json.dumps(snap,sort_keys=True),flush=True);last=snap
 if any(s.get('status') in ['needs_inspection','fail','failed'] for s in raw.values()) or any(v.get('failed_records') for v in snap.values()) or any(snap.get(k,{}).get('status') in ['fail','failed'] for k in ['course_progress','final_course_progress']):
  print('NEEDS_INSPECTION: raw jobs are left untouched',flush=True);break
 if raw['diagnostics'].get('status')=='complete' and raw['final_full'].get('status')=='complete' and raw['sanitizers'].get('status')=='pass':
  print('ALL_FINAL_MEASUREMENTS_READY_FOR_AUDIT',flush=True);break
 time.sleep(30)

"""Require all three batch conclusions; keep failed resource gates explicit."""
from pathlib import Path
import hashlib,json
R=Path(__file__).resolve().parents[1];O=R/'audited-all-batches';O.mkdir(exist_ok=True)
def sha(p):return hashlib.sha256(p.read_bytes()).hexdigest()
manifest_hash=sha(R/'CANDIDATE-SHA256.json');manifest=json.loads((R/'CANDIDATE-SHA256.json').read_text());assert len(manifest)==41 and all(sha(R/'candidate'/p)==h for p,h in manifest.items())
reports=[]
for directory,expected in [('audited-final',[16000,32000]),('audited-final-100k',[100000])]:
 p=R/directory/'audit.json';x=json.loads(p.read_text());assert x['status']=='configured_batch_stage_complete' and x['planned_batches']==expected and x['source_manifest_sha256']==manifest_hash and x['Linux_sanitizers']=='13_of_13_pass';reports.append((p,x))
assert sum(x['matched_nonempty_wal_cases'] for _,x in reports)==6
assert sum(x['paired800M_trials'] for _,x in reports)==18
assert sum(x['diagnostic_stages'] for _,x in reports)==57
cases={k:v for _,x in reports for k,v in x['full_cases'].items()};assert set(cases)=={'candidate-batch'+str(b) for b in [16000,32000,100000]}
# A gate failure is retained in this report and must be explained in delivery.
report=dict(status='all_required_batch_tests_audited',delivery_pending=True,all_resource_gates_passed=None,source_manifest_sha256=manifest_hash,planned_batches=[16000,32000,100000],matched_nonempty_wal_cases=6,paired800M_trials=18,diagnostic_stages=57,full_cases=cases,stage_audit_sha256={str(p.relative_to(R)):sha(p) for p,_ in reports},note='Structural consistency and values are verified. Each measured RSS/time/resource gate is preserved verbatim; this status does not mean all resource gates passed.')
(O/'audit.json').write_text(json.dumps(report,indent=2)+'\n');print('ALL THREE BATCH STAGES AUDITED; delivery and resource-gate explanation pending')

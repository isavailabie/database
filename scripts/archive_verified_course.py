"""Opt-in post-verification archival between timed phases; never times HDD databases."""
import pathlib,json,hashlib,os,shutil,sys,time

def need(ok,message):
 if not ok:raise RuntimeError(message)
def digest(path):
 h=hashlib.sha256()
 with path.open('rb') as f:
  for block in iter(lambda:f.read(4194304),b''):h.update(block)
 return h.hexdigest()
def sync_directory(path):
 fd=os.open(path,os.O_RDONLY|os.O_DIRECTORY)
 try:os.fsync(fd)
 finally:os.close(fd)
def persist(path,data):
 temporary=path.with_name(path.name+'.tmp')
 with temporary.open('w') as f:json.dump(data,f,indent=2);f.flush();os.fsync(f.fileno())
 temporary.replace(path);sync_directory(path.parent)

def archive(case,root):
 case=pathlib.Path(case).resolve(strict=True);root=pathlib.Path(root).resolve(strict=True);need(case.is_dir(),'case missing');need(root.is_dir(),'configured archive root missing');need(case.stat().st_dev!=root.stat().st_dev,'archive must use a separate filesystem')
 result=json.loads((case/'results.json').read_text());need(result['status']=='pass' and len(result['records'])==8 and all(x['returncode']==0 and x['status']=='pass' for x in result['records']),'course not fully passed')
 for name in ['course.exit','evidence/mixed-audit.exit','mixed-audit/uniform.exit','mixed-audit/hot.exit']+[f'resource-crosscheck/{mode}/{stage}.exit' for mode in ['uniform','hot'] for stage in ['crash','recovery']]:need((case/name).read_text().strip()=='0','unverified stage '+name)
 manifest=case/'evidence/database-archive-manifest.json';records=json.loads(manifest.read_text()) if manifest.exists() else []
 for rel in ['uniform-db','hot-db','uniform-crash-db','hot-crash-db','resource-crosscheck/uniform/db','resource-crosscheck/hot/db']:
  source=case/rel;dest=root/case.name/rel;need(not dest.is_relative_to(case),'archive must be outside measurement case')
  prior=next((x for x in records if x['relative']==rel),None)
  if source.is_symlink():
   need(prior is not None and prior['verified'] and source.resolve()==dest.resolve(),'unattested archive link');continue
  need(source.is_dir() and not dest.exists(),'fresh archive path required: '+str(dest));need(not any(p.is_symlink() for p in source.rglob('*')),'nested symlink in database')
  checks={str(p.relative_to(source)):{'bytes':p.stat().st_size,'sha256':digest(p)} for p in sorted(source.rglob('*')) if p.is_file()};need(checks,'empty database archive')
  dest.parent.mkdir(parents=True,exist_ok=True);staging=dest.with_name(dest.name+'.copying-'+str(os.getpid()));need(not staging.exists(),'staging already exists');shutil.copytree(source,staging)
  for name,info in checks.items():
   p=staging/name;need(p.stat().st_size==info['bytes'] and digest(p)==info['sha256'],'archive verification failed: '+str(p))
   with p.open('rb') as f:os.fsync(f.fileno())
  for p in sorted([p for p in staging.rglob('*') if p.is_dir()],key=lambda x:len(x.parts),reverse=True):sync_directory(p)
  sync_directory(staging);staging.rename(dest);sync_directory(dest.parent)
  entry={'relative':rel,'original_path':str(source),'archive_path':str(dest),'original':str(source),'archive':str(dest),'files':checks,'verified':True,'fsync_files_and_directories':True,'archived_after_course_and_all_value_oracles':True,'time':time.strftime('%F %T %z')};records.append(entry);persist(manifest,records)
  # The immutable verified copy and manifest exist before the measurement copy is removed.
  shutil.rmtree(source);source.symlink_to(dest,target_is_directory=True);sync_directory(source.parent)
  print('ARCHIVED_VERIFIED_COURSE',rel,sum(x['bytes'] for x in checks.values()),flush=True)
 return records

if __name__=='__main__':
 need(len(sys.argv)==3,'usage: archive_verified_course.py CASE ARCHIVE_ROOT');archive(sys.argv[1],sys.argv[2])

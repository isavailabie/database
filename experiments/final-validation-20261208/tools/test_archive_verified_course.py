"""Exercise archive migration and failure preservation on the host's two filesystems."""
import pathlib,tempfile,shutil,json,importlib.util,sys,hashlib
R=pathlib.Path(__file__).resolve().parents[1];spec=importlib.util.spec_from_file_location('archiver',R/'tools/full-suite/archive_verified_course.py');module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
work=pathlib.Path(tempfile.mkdtemp(prefix='archive-fixture-',dir=R));archive=pathlib.Path(sys.argv[1])/work.name;archive.mkdir(parents=True,exist_ok=False)
rels=['uniform-db','hot-db','uniform-crash-db','hot-crash-db','resource-crosscheck/uniform/db','resource-crosscheck/hot/db']
def fixture(name):
 case=work/name;case.mkdir();(case/'evidence').mkdir();(case/'results.json').write_text(json.dumps({'status':'pass','records':[{'label':str(i),'returncode':0,'status':'pass'} for i in range(8)]}))
 markers=['course.exit','evidence/mixed-audit.exit','mixed-audit/uniform.exit','mixed-audit/hot.exit']+[f'resource-crosscheck/{mode}/{stage}.exit' for mode in ['uniform','hot'] for stage in ['crash','recovery']]
 for name in markers:p=case/name;p.parent.mkdir(parents=True,exist_ok=True);p.write_text('0\n')
 originals={}
 for rel in rels:
  p=case/rel;(p/'sst').mkdir(parents=True);data=(rel+'-synthetic-fixture-').encode()*1000;(p/'sst/data.sst').write_bytes(data);(p/'WAL_DIR').write_text(str(p/'wal'));originals[rel]={'sst/data.sst':data,'WAL_DIR':str(p/'wal').encode()}
 return case,originals
try:
 case,originals=fixture('successful');records=module.archive(case,archive);assert len(records)==6
 for rel,files in originals.items():
  source=case/rel;assert source.is_symlink() and source.resolve()==(archive/case.name/rel).resolve()
  for name,data in files.items():assert (source/name).read_bytes()==data
 for row in records:
  for name,info in row['files'].items():p=pathlib.Path(row['archive_path'])/name;assert hashlib.sha256(p.read_bytes()).hexdigest()==info['sha256'] and p.stat().st_size==info['bytes']
 assert module.archive(case,archive)==records
 denied,_=fixture('unverified');(denied/'mixed-audit/uniform.exit').write_text('1\n')
 try:module.archive(denied,archive)
 except RuntimeError:pass
 else:raise RuntimeError('unverified input accepted')
 assert all((denied/rel).is_dir() and not (denied/rel).is_symlink() for rel in rels);assert not (archive/denied.name).exists()
 bad,originals=fixture('corrupt-copy');real_copy=module.shutil.copytree
 def corrupt_copy(source,destination,*args,**kwargs):
  result=real_copy(source,destination,*args,**kwargs)
  if pathlib.Path(source).name=='uniform-db':next(p for p in pathlib.Path(destination).rglob('*') if p.is_file()).write_bytes(b'corrupt-copy')
  return result
 module.shutil.copytree=corrupt_copy
 try:
  try:module.archive(bad,archive)
  except RuntimeError as error:assert 'verification failed' in str(error)
  else:raise RuntimeError('corrupted archive accepted')
 finally:module.shutil.copytree=real_copy
 for rel,files in originals.items():
  source=bad/rel;assert source.is_dir() and not source.is_symlink()
  for name,data in files.items():assert (source/name).read_bytes()==data
 result={'status':'pass','verified_six_database_migrations':True,'idempotent_verified_links':True,'unverified_stage_refused':True,'corrupt_destination_refused_and_all_sources_preserved':True,'source_device':work.stat().st_dev,'archive_device':archive.stat().st_dev,'scope':'Synthetic infrastructure fixtures, not engine performance or data acceptance'};(R/'archive-helper-tests.json').write_text(json.dumps(result,indent=2)+'\n');print(json.dumps(result))
finally:
 shutil.rmtree(work);shutil.rmtree(archive)

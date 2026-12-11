import pathlib,subprocess,sys,tempfile,shutil
parent=pathlib.Path(tempfile.mkdtemp(prefix="tsdb-extra-probe-"))
result=subprocess.run([sys.argv[1],str(parent/"db")])
if result.returncode==0:shutil.rmtree(parent)
else:print("Failed probe database retained:",parent,file=sys.stderr)
sys.exit(result.returncode)

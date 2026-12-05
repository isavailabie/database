#!/bin/bash
set -u
r=/home/gp3/codex-bench-65bc123/results/course-final-4cpu-20261205
while python3 -c 'import json,sys; sys.exit(0 if json.load(open(sys.argv[1]))["status"]=="running" else 1)' "$r/results.json"; do sleep 10; done
mkdir -p "$r/capacity-audit"
cp /home/gp3/v5-batch32k/benchmarks/capacity_audit.cpp "$r/capacity-audit/source.cpp"
cmake -S /home/gp3/v5-batch32k -B /home/gp3/v5-batch32k-build -DCMAKE_BUILD_TYPE=Release > "$r/capacity-audit/configure.log" 2>&1
cmake --build /home/gp3/v5-batch32k-build --target tsdb_capacity_audit tsdb_mixed_audit -j4 > "$r/capacity-audit/build.log" 2>&1
rc=$?; echo "$rc" > "$r/capacity-audit/build.exit"
if [ "$rc" != 0 ]; then exit "$rc"; fi
taskset -c 0-3 ctest --test-dir /home/gp3/v5-batch32k-build -V > "$r/evidence/ctest-final.log" 2>&1
rc=$?; echo "$rc" > "$r/evidence/ctest-final.exit"
cp /home/gp3/v5-batch32k/scripts/audit_mixed_results.py "$r/evidence/"
python3 /home/gp3/v5-batch32k/scripts/audit_mixed_results.py --binary-dir /home/gp3/v5-batch32k-build --suite "$r" --output "$r/mixed-audit" > "$r/mixed-audit-driver.log" 2>&1
rc=$?; echo "$rc" > "$r/evidence/mixed-audit.exit"
cp /home/gp3/v5-batch32k/benchmarks/mixed_audit.cpp "$r/mixed-audit/source.cpp"
cp /home/gp3/v5-batch32k/tests/test_mixed_audit.py "$r/mixed-audit/test_source.py"
sha256sum /home/gp3/v5-batch32k-build/tsdb_mixed_audit "$r/mixed-audit/source.cpp" > "$r/mixed-audit/sha256.txt"
sha256sum /home/gp3/v5-batch32k-build/tsdb_capacity_audit "$r/capacity-audit/source.cpp" > "$r/capacity-audit/sha256.txt"
taskset -c 0-3 /usr/bin/time -v /home/gp3/v5-batch32k-build/tsdb_capacity_audit /home/gp3/codex-bench-65bc123/results/capacity-v5-batch32k-4cpu-20261205-183000/candidate-db 100 > "$r/capacity-audit/audit.log" 2> "$r/capacity-audit/resources.log"
rc=$?; echo "$rc" > "$r/capacity-audit/audit.exit"
exit "$rc"

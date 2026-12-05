#!/bin/bash
set -u
r=/home/gp3/codex-bench-65bc123/results/course-final-4cpu-20261205
while [ ! -f "$r/capacity-audit/audit.exit" ]; do
 if [ -f "$r/capacity-audit/build.exit" ] && [ "$(cat "$r/capacity-audit/build.exit")" != 0 ]; then break; fi
 sleep 10
done
mkdir -p "$r/baseline-check"
cmake -S /home/gp3/codex-bench-65bc123 -B /home/gp3/course-baseline-check-build -DCMAKE_BUILD_TYPE=Release > "$r/baseline-check/configure.log" 2>&1
cmake --build /home/gp3/course-baseline-check-build -j4 > "$r/baseline-check/build.log" 2>&1
rc=$?; echo "$rc" > "$r/baseline-check/build.exit"
if [ "$rc" != 0 ]; then exit "$rc"; fi
taskset -c 0-3 ctest --test-dir /home/gp3/course-baseline-check-build -V > "$r/baseline-check/ctest.log" 2>&1
rc=$?; echo "$rc" > "$r/baseline-check/ctest.exit"
exit "$rc"

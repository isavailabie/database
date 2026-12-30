#!/usr/bin/env bash
set -eu
root=$(cd "$(dirname "$0")/.." && pwd)
official=$(cd "${1:?supply official tsdb-benchmark checkout}" && pwd)
out=${2:?supply fresh output directory}
mkdir "$out"
out=$(cd "$out" && pwd)
git -C "$official" rev-parse HEAD > "$out/official-commit.txt"
test -z "$(git -C "$official" status --porcelain --untracked-files=normal)"
# Fail closed if the reference revision drifts; review the suite before updating.
test "$(cat "$out/official-commit.txt")" = fa40f146d996ad614187947cd5ec76593ebd388a || { echo 'unexpected official revision' >&2; exit 1; }
(cd "$root" && sha256sum src/tsdb.cpp include/tsdb.h benchmark/official/adapter.cpp) > "$out/engine.sha256"
cxx=${CXX:-c++}
"$cxx" -std=c++20 -O2 -pthread -Dtsdb=project2_native -I"$root/include" -c "$root/src/tsdb.cpp" -o "$out/native.o"
"$cxx" -std=c++20 -O2 -I"$official/include" -I"$root/include" -c "$root/benchmark/official/adapter.cpp" -o "$out/adapter.o"
ar rcs "$out/libstudent.a" "$out/native.o" "$out/adapter.o"
cmake -S "$official" -B "$out/build" -DTSDB_IMPL_LIB="$out/libstudent.a"
cmake --build "$out/build" --parallel 4
python3 "$official/run_benchmark.py" --worker "$out/build/tsdb_worker" --profile standard --report-json "$out/report.json"

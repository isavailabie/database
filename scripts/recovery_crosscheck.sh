#!/usr/bin/env bash
# Sequential independent RSS/recovery cross-check. Linux, Release binaries.
set -u
binary_dir=$1
output_dir=$2
batch_points=${3:-32000}
if [ "$batch_points" != 16000 ] && [ "$batch_points" != 32000 ] && [ "$batch_points" != 100000 ]; then exit 2; fi
if [ -e "$output_dir" ]; then echo 'Output must not exist' >&2; exit 2; fi
mkdir -p "$output_dir"
export LC_ALL=C
overall=0
for scenario in uniform hot; do
  case_dir="$output_dir/$scenario"
  mkdir "$case_dir"
  if [ "$(df -Pk "$case_dir" | awk 'NR==2 {print $4}')" -lt 4194304 ]; then
    echo insufficient_disk > "$case_dir/SKIPPED"
    overall=1
    continue
  fi
  hot_flags=()
  hot_series=0
  if [ "$scenario" = hot ]; then hot_flags=(--hot-series 8 --hot-fraction 0.5); hot_series=8; fi
  crash_cmd=(taskset -c 0-3 "$binary_dir/tsdb_bench" 100000000 --series 10000 --batch-points "$batch_points" --crash --path "$case_dir/db" "${hot_flags[@]}")
  printf '%q ' "${crash_cmd[@]}" > "$case_dir/crash.command"
  /usr/bin/time -v -o "$case_dir/crash-resources.log" "${crash_cmd[@]}" > "$case_dir/crash.log" 2>&1
  rc=$?; echo "$rc" > "$case_dir/crash.exit"
  if [ "$rc" != 0 ]; then overall=1; continue; fi
  recover_cmd=(taskset -c 0-3 "$binary_dir/tsdb_recover" "$case_dir/db" --series 10000 --hot-series "$hot_series" --expected-points 100000000)
  printf '%q ' "${recover_cmd[@]}" > "$case_dir/recovery.command"
  /usr/bin/time -v -o "$case_dir/recovery-resources.log" "${recover_cmd[@]}" > "$case_dir/recovery.log" 2>&1
  rc=$?; echo "$rc" > "$case_dir/recovery.exit"
  if [ "$rc" != 0 ]; then overall=1; fi
done
echo "$overall" > "$output_dir/suite.exit"
exit "$overall"

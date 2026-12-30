#!/usr/bin/env bash
# Run after a successful Release CTest preflight. Keep all stages serial.
set -u
if [ "$#" != 5 ]; then echo "Usage: complete_acceptance.sh BINARY_DIR SOURCE_DIR NEW_OUTPUT_DIR BATCH_POINTS PREFLIGHT_DIR" >&2; exit 2; fi
binary_dir=$1
source_dir=$2
output_dir=$3
batch_points=$4
preflight_dir=$5
if [ -z "$output_dir" ] || { [ "$batch_points" != 16000 ] && [ "$batch_points" != 32000 ] && [ "$batch_points" != 100000 ]; }; then echo "Require a new output path and batch size 16000,32000 or100000" >&2; exit 2; fi
tools_dir=$(cd "$(dirname "$0")" && pwd)
export LC_ALL=C
if ! grep -q "0 tests failed out of 13" "$preflight_dir/ctest.log"; then echo "CTest preflight missing or failed" >&2; exit 2; fi
if [ -e "$output_dir" ]; then echo 'Output must not exist' >&2; exit 2; fi
python3 "$tools_dir/course_acceptance.py" --binary-dir "$binary_dir" --source "$source_dir" --output "$output_dir" --batch-points "$batch_points"
course_rc=$?
echo "$course_rc" > "$output_dir/course.exit"
mkdir -p "$output_dir/evidence"
cp "$preflight_dir/ctest.log" "$output_dir/evidence/ctest-final.log"
echo 0 > "$output_dir/evidence/ctest-final.exit"
cp "$tools_dir/course_acceptance.py" "$tools_dir/recovery_crosscheck.sh" "$tools_dir/audit_mixed_results.py" "$tools_dir/complete_acceptance.sh" "$output_dir/evidence/"
cp "$binary_dir/CMakeCache.txt" "$output_dir/evidence/"
tar -czf "$output_dir/evidence/source.tar.gz" -C "$source_dir" CMakeLists.txt include src benchmarks tests scripts benchmark
bash "$tools_dir/recovery_crosscheck.sh" "$binary_dir" "$output_dir/resource-crosscheck" "$batch_points"
cross_rc=$?
python3 "$tools_dir/audit_mixed_results.py" --binary-dir "$binary_dir" --suite "$output_dir" --output "$output_dir/mixed-audit"
value_rc=$?
echo "$value_rc" > "$output_dir/evidence/mixed-audit.exit"
cp "$source_dir/benchmarks/mixed_audit.cpp" "$output_dir/mixed-audit/source.cpp"
sha256sum "$binary_dir/tsdb_mixed_audit" "$output_dir/mixed-audit/source.cpp" > "$output_dir/mixed-audit/sha256.txt"
# Archive only completed, independently verified course databases before capacity.
# The opt-in location is supplied by the host orchestrator, not hard-coded here.
if [ -n "${TSDB_VERIFIED_ARCHIVE_ROOT:-}" ] && [ "$course_rc" = 0 ] && [ "$cross_rc" = 0 ] && [ "$value_rc" = 0 ]; then
 python3 "$tools_dir/archive_verified_course.py" "$output_dir" "$TSDB_VERIFIED_ARCHIVE_ROOT" > "$output_dir/evidence/precapacity-archive.log" 2>&1
 archive_rc=$?
 echo "$archive_rc" > "$output_dir/evidence/precapacity-archive.exit"
 cp "$tools_dir/archive_verified_course.py" "$output_dir/evidence/"
 if [ "$archive_rc" != 0 ]; then echo 1 > "$output_dir/pipeline.exit"; exit 1; fi
fi
capacity_dir="$output_dir/capacity-run"
mkdir "$capacity_dir"
free_kib=$(df -Pk "$capacity_dir" | awk 'NR==2 {print $4}')
minimum_free_kib=26214400
if [ -n "${TSDB_VERIFIED_ARCHIVE_ROOT:-}" ]; then minimum_free_kib=41943040; fi
if [ -n "${TSDB_VERIFIED_ARCHIVE_ROOT:-}" ]; then
 stable_checks=0
 while [ "$stable_checks" -lt 5 ]; do
  free_kib=$(df -Pk "$capacity_dir" | awk 'NR==2 {print $4}')
  if [ "$free_kib" -ge "$minimum_free_kib" ]; then stable_checks=$((stable_checks+1)); else stable_checks=0; fi
  printf '%s available_kib=%s required_kib=%s stable_checks=%s\n' "$(date -u +%FT%TZ)" "$free_kib" "$minimum_free_kib" "$stable_checks" >> "$output_dir/evidence/capacity-space-wait.log"
  if [ "$stable_checks" -lt 5 ]; then sleep 30; fi
 done
elif [ "$free_kib" -lt "$minimum_free_kib" ]; then
 echo insufficient_disk > "$capacity_dir/SKIPPED"
 echo 2 > "$output_dir/pipeline.exit"
 exit 2
fi
capacity_cmd=(taskset -c 0-3 "$binary_dir/tsdb_capacity_bench" 800000000 400000000 7200 "$capacity_dir/db" --series 10000 --query-ids 100 --query-range 100000 --query-repeats 100 --batch-points "$batch_points")
printf '%q ' "${capacity_cmd[@]}" > "$capacity_dir/command.txt"
/usr/bin/time -v -o "$capacity_dir/resources.log" "${capacity_cmd[@]}" > "$capacity_dir/candidate.log" 2>&1
capacity_rc=$?
cp "$source_dir/benchmarks/capacity.cpp" "$capacity_dir/driver-source.cpp"
sha256sum "$binary_dir/tsdb_capacity_bench" "$capacity_dir/driver-source.cpp" > "$capacity_dir/observed-sha256.txt"
echo "$capacity_rc" > "$capacity_dir/exit.status"
audit_rc=1
if [ "$capacity_rc" = 0 ] || { [ "$capacity_rc" = 2 ] && grep -q "capacity_driver_version=3" "$capacity_dir/candidate.log"; }; then
 mkdir "$output_dir/capacity-audit"
 cp "$source_dir/benchmarks/capacity_audit.cpp" "$output_dir/capacity-audit/source.cpp"
 sha256sum "$binary_dir/tsdb_capacity_audit" "$output_dir/capacity-audit/source.cpp" > "$output_dir/capacity-audit/sha256.txt"
 /usr/bin/time -v -o "$output_dir/capacity-audit/resources.log" taskset -c 0-3 "$binary_dir/tsdb_capacity_audit" "$capacity_dir/db" 100 > "$output_dir/capacity-audit/audit.log" 2> "$output_dir/capacity-audit/progress.log"
 audit_rc=$?
 echo "$audit_rc" > "$output_dir/capacity-audit/audit.exit"
fi
if [ "$course_rc" = 0 ] && [ "$cross_rc" = 0 ] && [ "$value_rc" = 0 ] && [ "$capacity_rc" = 0 ] && [ "$audit_rc" = 0 ]; then
 echo 0 > "$output_dir/pipeline.exit"
else
 echo 1 > "$output_dir/pipeline.exit"
fi

# Reflect gate failure in the wrapper exit as well as pipeline.exit.
exit "$(cat "$output_dir/pipeline.exit")"

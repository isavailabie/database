cmake_minimum_required(VERSION 3.16)
project(tsdb LANGUAGES CXX)

if(NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES)
  set(CMAKE_BUILD_TYPE Release CACHE STRING "Build type" FORCE)
endif()

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

# Sanitizer build for the test suite:
#   cmake -S . -B build-asan -DTSDB_SANITIZE=ON
#   ctest --test-dir build-asan --output-on-failure
# AddressSanitizer catches the dangling iterators a missing copy-on-write would
# leave behind, UBSan catches the timestamp arithmetic.
option(TSDB_SANITIZE "Build with AddressSanitizer and UBSan" OFF)
if(TSDB_SANITIZE)
  add_compile_options(-fsanitize=address,undefined -fno-omit-frame-pointer -g)
  add_link_options(-fsanitize=address,undefined)
endif()

add_library(tsdb src/tsdb.cpp)
target_include_directories(tsdb PUBLIC include)

option(TSDB_DEFAULT_UNLOCKED_FLUSH "Default to overlapping SST builds (validation profile)" OFF)
if(TSDB_DEFAULT_UNLOCKED_FLUSH)
  target_compile_definitions(tsdb PUBLIC TSDB_DEFAULT_UNLOCKED_FLUSH=1)
endif()
target_compile_options(tsdb PRIVATE -Wall -Wextra -Wpedantic)

add_executable(tsdb_tests tests/tsdb_tests.cpp)
target_link_libraries(tsdb_tests PRIVATE tsdb)

add_executable(tsdb_bench benchmarks/ingest.cpp)
target_link_libraries(tsdb_bench PRIVATE tsdb)

add_executable(tsdb_mixed_bench benchmarks/mixed.cpp)
target_link_libraries(tsdb_mixed_bench PRIVATE tsdb)

add_executable(tsdb_recover benchmarks/recover.cpp)
target_link_libraries(tsdb_recover PRIVATE tsdb)

add_executable(tsdb_design_bench benchmarks/design.cpp)
target_link_libraries(tsdb_design_bench PRIVATE tsdb)

add_executable(tsdb_aggregate_bench benchmarks/aggregate.cpp)
target_link_libraries(tsdb_aggregate_bench PRIVATE tsdb)

add_executable(tsdb_recovery_wal_bench benchmarks/recovery_wal.cpp)
target_link_libraries(tsdb_recovery_wal_bench PRIVATE tsdb)

add_executable(tsdb_capacity_bench benchmarks/capacity.cpp)
target_link_libraries(tsdb_capacity_bench PRIVATE tsdb)

add_executable(tsdb_fault_test tests/fault_injection.cpp)
target_link_libraries(tsdb_fault_test PRIVATE tsdb)

add_executable(tsdb_flush_crash_test tests/flush_crash_test.cpp)
target_link_libraries(tsdb_flush_crash_test PRIVATE tsdb)

add_executable(tsdb_flush_compaction_stress tests/flush_compaction_stress.cpp)
target_link_libraries(tsdb_flush_compaction_stress PRIVATE tsdb)

enable_testing()
add_test(NAME tsdb_tests COMMAND tsdb_tests)
add_test(NAME tsdb_fault_test COMMAND tsdb_fault_test)
add_test(NAME tsdb_flush_crash_test COMMAND tsdb_flush_crash_test)
add_test(NAME tsdb_flush_compaction_stress COMMAND tsdb_flush_compaction_stress)
add_test(NAME benchmark_aggregate_smoke
  COMMAND tsdb_aggregate_bench 20 4 5 1)
add_test(NAME benchmark_recovery_wal_smoke
  COMMAND tsdb_recovery_wal_bench 10000)
set_tests_properties(tsdb_tests tsdb_fault_test tsdb_flush_crash_test
  tsdb_flush_compaction_stress PROPERTIES TIMEOUT 300)
set_tests_properties(benchmark_aggregate_smoke benchmark_recovery_wal_smoke
  PROPERTIES TIMEOUT 60 RUN_SERIAL TRUE)
find_package(Python3 COMPONENTS Interpreter QUIET)
if(Python3_Interpreter_FOUND)
  add_test(NAME benchmark_runner_tests
    COMMAND ${Python3_EXECUTABLE} -m unittest discover
      -s ${CMAKE_CURRENT_SOURCE_DIR}/tests -p test_benchmark_runner.py -v)
  add_test(NAME benchmark_compare_tests
    COMMAND ${Python3_EXECUTABLE} -m unittest discover
      -s ${CMAKE_CURRENT_SOURCE_DIR}/tests -p test_benchmark_compare.py -v)
  add_test(NAME benchmark_design_smoke
    COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/tests/test_benchmark_compare.py
      --design-binary $<TARGET_FILE:tsdb_design_bench>)
  set_tests_properties(benchmark_compare_tests PROPERTIES TIMEOUT 30)
  set_tests_properties(benchmark_design_smoke PROPERTIES TIMEOUT 60 RUN_SERIAL TRUE)
endif()

if(Python3_Interpreter_FOUND)
  add_test(NAME benchmark_mixed_expiration_smoke
    COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/tests/test_mixed_expiration.py
      --seed-binary $<TARGET_FILE:tsdb_bench> --mixed-binary $<TARGET_FILE:tsdb_mixed_bench>)
  set_tests_properties(benchmark_mixed_expiration_smoke PROPERTIES TIMEOUT 180 RUN_SERIAL TRUE)
endif()

add_executable(tsdb_capacity_audit benchmarks/capacity_audit.cpp)
target_link_libraries(tsdb_capacity_audit PRIVATE tsdb)
add_executable(tsdb_mixed_audit benchmarks/mixed_audit.cpp)
target_link_libraries(tsdb_mixed_audit PRIVATE tsdb)
if(Python3_Interpreter_FOUND)
  add_test(NAME benchmark_mixed_audit_smoke
    COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/tests/test_mixed_audit.py
      --seed-binary $<TARGET_FILE:tsdb_bench> --mixed-binary $<TARGET_FILE:tsdb_mixed_bench>
      --audit-binary $<TARGET_FILE:tsdb_mixed_audit>
      --seed-audit-binary $<TARGET_FILE:tsdb_seed_audit>)
  set_tests_properties(benchmark_mixed_audit_smoke PROPERTIES TIMEOUT 180 RUN_SERIAL TRUE)
endif()

# Additional regression coverage for the adopted resource and concurrency paths.
if(Python3_Interpreter_FOUND)
  add_executable(tsdb_aggregate_spill_probe tests/aggregate_spill_probe.cpp)
  target_link_libraries(tsdb_aggregate_spill_probe PRIVATE tsdb)
  add_executable(tsdb_freeze_boundary_expiry tests/freeze_boundary_expiry.cpp)
  target_link_libraries(tsdb_freeze_boundary_expiry PRIVATE tsdb)
  add_test(NAME aggregate_spill_resources
    COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/tests/run_fresh_probe.py $<TARGET_FILE:tsdb_aggregate_spill_probe>)
  add_test(NAME freeze_publish_expiration_boundary
    COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/tests/run_fresh_probe.py $<TARGET_FILE:tsdb_freeze_boundary_expiry>)
  set_tests_properties(aggregate_spill_resources freeze_publish_expiration_boundary
    PROPERTIES TIMEOUT 180 RUN_SERIAL TRUE)
endif()

add_executable(tsdb_read_shapes benchmarks/read_shapes.cpp)
target_link_libraries(tsdb_read_shapes PRIVATE tsdb)

# Single-thread per-point decode cost of SST-resident single-series scans.
add_executable(tsdb_decode_bench benchmarks/decode_scan.cpp)
target_link_libraries(tsdb_decode_bench PRIVATE tsdb)

add_executable(tsdb_bulk_bench benchmarks/bulk_probe.cpp)
target_link_libraries(tsdb_bulk_bench PRIVATE tsdb)
add_executable(tsdb_capacity_checksum_audit benchmarks/capacity_audit_checksum.cpp)
target_link_libraries(tsdb_capacity_checksum_audit PRIVATE tsdb)

add_executable(tsdb_seed_audit benchmarks/seed_audit.cpp)
target_link_libraries(tsdb_seed_audit PRIVATE tsdb)

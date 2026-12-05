Server benchmark evidence index (started 2026-12-05, completed 2026-12-06, Asia/Shanghai)

32k complete suite (16k independent suite is under ../20261206):
  course-final-4cpu-20261205/results.json
  course-final-4cpu-20261205/verified-summary.json
  course-final-4cpu-20261205/evidence/verify_acceptance_results.py
  course-final-4cpu-20261205/capacity-audit/query-latencies.csv

Immutable raw server archive:
  course-final-4cpu-20261205-logs.tar.gz
  SHA256: 613d20bd424ff581689f8dfedce46af5a03359973db1c4d40c2ae0692dad1765
  Downloaded checksum matched the server. Includes source snapshots, binary hashes,
  compiler/build configuration, raw logs, exit codes and process resource records.

Results:
  Candidate: both 100M distributions completed 3600-second mixed workloads with
  4 writers, 16 readers, flush, compaction and 60 actual expiration calls.
  Final counts: uniform 164885700; hot 164404320. Independent per-point value and
  timestamp oracles passed, including complete writer batches and progress of all 4 writers.
  Baseline and candidate CTest: each 9/9, including 77 functional cases and
  180 real crashes + 50 static damage injections per test invocation.
  Both primary 100M abnormal recoveries replayed nonempty WAL, opened within
  60 seconds and fully counted exactly 100M points within 60 seconds.
  OS /usr/bin/time cross-checks covered full process lifetimes. The repeated
  uniform recovery had empty WAL after background flushing; it is not claimed
  as a WAL replay exercise. Primary uniform replay evidence remains nonempty.

  Existing 1.2B database: every point's ID, timestamp and value verified.
  100 warm-after-verification queries returned 10M points each.
  Empirical query p50/p95/p99: 1.576047585 / 1.590766608 / 1.620643082 seconds.
  Fresh open: 193.979143039 seconds. Full-process OS peak: 540352512 bytes,
  515.3203125 MiB, ABOVE 512 MiB. Data audit PASS does not mean resource limit PASS.
  Physical SSD identity is not independently verified: RAID reports ROTA=0,
  but gp3 lacks permission to inspect underlying drives.

Derived local files (created after the immutable raw archive): verified-summary.json,
query-latencies.csv, the verifier copy, and cleanup metadata. Raw source/logs are unchanged.

Cleanup:
  Earlier removed 12 superseded unlimited-CPU exploration databases (about 16 GiB).
  After complete verification, removed 8 duplicate recovery/partial/superseded data
  directories; detailed paths and byte counts are in evidence/cleanup-manifest.json.
  Free space increased from 10450608128 to 21473873920 bytes.
  Preserved both final mixed databases, the formal four-CPU comparison databases,
  both capacity databases, source versions and all relevant raw logs.
  course-final-cleanup-metadata.tar.gz includes the manifest and archived earlier logs.

Earlier evidence:
  results/strict4-v3-v5-20261205-181300/ : 12 three-repeat ingestion comparison runs.
  results/capacity-v5-batch32k-4cpu-20261205-183000/ : original 1.2B long-run log.
  raw-logs.tar.gz : earlier backup of these two evidence sets.
  The earlier course-mixed-4cpu-20261205-220911 trial was intentionally cancelled
  to add concurrent expiration and exact final verification. Its remaining logs
  are preserved in evidence/cleanup-preceding-exploration-logs.tar.gz; it is not a passing run.

Full Chinese report: ../../aggressive-candidate/EXPERIMENT.md

16k independent acceptance completed 2026-12-06 Asia/Shanghai.
Raw archive: course-16k-4cpu-20261206-logs.tar.gz
SHA256 db426f9a93aa7f396d3331bab4d48a4dfc3be56998a3d9861c4d1632f823e0c3
Server and downloaded SHA256 match. Archive contains regular files only, excluding databases.

100M course: eight stages PASS, both hour-long mixed distributions with 60 expiration calls,
all write/scan/expiration errors zero. Independent values/ts/batches verified for 328704820 retained points.
Both primary abnormal recoveries replay nonempty WAL and recover/count exactly 100M within60 seconds.
Fresh candidate CTest9/9 includes77 functional cases and230 fault injections.
Legacy root regression is shared prior evidence, explicitly labeled baseline-check/PROVENANCE.txt.

1.2B extension: 800M write loop722.54s then400M over7200s, exit0.
Every1.2B value/ts/ID verified. 100 warm-after-full-verification queries return10M each.
Empirical p50/p95/p99 seconds:1.563805789/1.569643982/1.573887388.
Fresh Open196.951251052s; verification75.986832357s.
Write OS peak562753536bytes=536.68359375MiB:512MiB FAIL.
Read-only audit OS peak538316800bytes=513.37890625MiB:512MiB FAIL.
Pipeline exit0 is process/data completion, not memory-budget PASS.
Physical SSD model remains unverified. Engine CPU samples0-3; RAM251GiB is not a512MiB hard limit.

Derived files after immutable archive: verified-summary.json, evidence/verify_acceptance_results.py,
capacity-audit/query-latencies.csv. Raw evidence unchanged.
Pre-test superseded database cleanup manifest and log backups retained in pre-16k-cleanup-20261206.
No DBs included here; final mixed and capacity DBs remain on server.
32k evidence remains under ../20261205, with its original immutable archive unchanged.

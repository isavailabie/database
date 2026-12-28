# 1.2B capacity results — compact page index

Date: 2026-12-28  
Source commit: `884d588725852d9e8c30e842dd34683d8a598bc8`  
CPU affinity: `0-3`  
Batch points: `32000`  
Series: `10000`  
Storage: `/tmp` (tmpfs)

This directory contains the actual output files from the 1.2B capacity run and audit, together with a machine-readable `results.json`.

## Results

| Metric | Capacity bench | Capacity audit |
| --- | ---: | ---: |
| Verified points | 1,200,000,000 | 1,200,000,000 |
| Peak RSS | 313.3 MiB (320,808 KiB) | 161.9 MiB (165,800 KiB) |
| Query p50 | 1.137885 s | 1.112798 s |
| Query p95 | 1.140893 s | 1.114855 s |
| Query p99 | 1.141611 s | 1.116101 s |
| Wall time | 2:06:50 | 3:01.42 |

The bench imported 800,000,000 initial points in 296.93 s and then added 400,000,000 points over exactly 7200 s. The database occupied 18,575,842,340 bytes. The audit verified all 1,200,000,000 values; open took 22.445 s and full verification took 47.638 s.

Correctness in the same tree: CTest 13/13 and official standard 21/21.

## Important limits

- The database was stored on `/tmp`, which is tmpfs. This run is useful as a memory/capacity result, but it is **not a local-SSD capacity acceptance**; write throughput and the initial import time are not comparable to the disk runs.
- The capacity checksum audit was not run in this suite. The normal capacity audit did verify all 1.2B points.
- The tested source is the compact page-index version at commit `884d588`.

## Files

- `results.json` — machine-readable result summary from the actual outputs.
- `capacity-run/bench.log` — capacity driver result line.
- `capacity-run/bench.resources` — `/usr/bin/time -v` output; peak RSS and wall time.
- `capacity-run/capacity.log` — capacity run stage log.
- `capacity-run/capacity.exit` — exit status.
- `capacity-run/rss.log` — sampled VmHWM/VmRSS values.
- `capacity-run/check.log` — CTest and official correctness summary.
- `capacity-run/ctest.log` — CTest output.
- `capacity-audit/audit.log` — full 1.2B verification and query output.
- `capacity-audit/audit.resources` — audit peak RSS and wall time.
- `official/official.json`, `official/official.log` — official correctness results.

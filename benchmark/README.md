# 性能评测

本目录提供时序数据库课程项目的可复现性能评测。`runner.py` 复制一份源码快照、构建工作负载程序，
并按 profile 在独立进程中逐个场景运行，结果写入 CSV 和 JSON。
混合场景通过 `--keep` 复用对应的均匀/热点导入库；不同规模、线程变体和轮次隔离。
只选择 mixed 时会自动预载 N 点，导入失败则不运行该 mixed。

| 目录 | 用途 |
| --- | --- |
| `benchmark/` | 评测运行器，负责构建、执行、汇总 |
| `benchmarks/` | 工作负载程序（`tsdb_bench`、`tsdb_mixed_bench`、`tsdb_recover`、`tsdb_design_bench`） |
| `src/`、`include/` | 引擎实现与接口 |

## 运行

使用 Linux 或 WSL2，安装 CMake 3.16+、支持 C++20 的编译器和 Python 3.9+。

```bash
python3 benchmark/runner.py --source "$PWD" --output "$PWD/build/eval-quick" --profile quick
```

每次必须使用新的输出目录，已有结果不会被覆盖。构建采用 Release。

| 档位 | 数据点 N | 混合读写时长 | 重复次数 |
| --- | ---: | ---: | ---: |
| smoke | 100,000 | 10 s | 1 |
| quick | 1,000,000 | 60 s | 1 |
| standard | 10,000,000 | 600 s | 3 |
| full | 100,000,000 | 3600 s | 1 |

`full` 覆盖作业的容量与持续时间要求，但默认 mixed 不主动执行过期清理，不能单独证明完整并发负载通过。耗时较长（导入 + 混合 + 恢复，通常数小时），
建议挂到后台执行。档位参数可用 `--points`、`--seconds`、`--repeat`、`--threads` 覆盖。
混合阶段运行到设定时长后还需要最多 600 秒完成 drain；默认单进程超时留有这段清理时间。
如手动设置 `--timeout`，full 档应至少设置为 4200 秒。

## 场景

| 场景 | 检查或测量的内容 |
| --- | --- |
| `perf_ingest` | 10000 条 Series 顺序追加导入；runner 每批 4000 点（可调）；吞吐、峰值 RSS、磁盘占用、最终刷盘与重开恢复耗时 |
| `perf_ingest_hot` | 8 条热点 Series 承担 50% 写入时的导入表现 |
| `perf_mixed` | 已有 N 点上 4 写 16 读；读写吞吐及 p50/p95/p99、维护计数、过程采样 |
| `perf_mixed_hot` | 每个写线程只写 2 条 Series，压单分片热点路径 |
| `perf_recover` | 写入后不 `Close` 直接退出，再测量重新打开耗时、重放 WAL 字节与恢复点数 |

`--matrix` 会对性能场景额外跑 N/10 规模，并对混合场景额外跑单写线程，用于观察规模与并发的影响。

`tsdb_bench` 命令行单独运行时默认仍为 1000 点/批；可用 `--batch-points 4000` 对比更大批次。
runner 的 `perf_ingest` 与 `perf_recover` 显式使用 4000 点/批。`compare.py` 保持 1000 点/批，
以兼容旧版本驱动并确保新旧代码的 A/B 输入完全一致。

## 12 亿点容量与长稳压测

`tsdb_capacity_bench` 是独立的长稳场景，按默认 10000 个 Series 均匀写入。它先导入
8 亿点并报告导入秒数、平均写入条数/秒、每个整秒桶中的最高写入条数，以及单批次峰值
速率；随后在 2 小时内均匀追加 4 亿点。若机器未能在设定时长内完成目标增量，程序以失败
退出，避免把不足 12 亿点的结果当作验收通过。最后 Flush，并对前 100 个 Series 执行
覆盖各自最近 10 万个时间戳的范围查询，默认重复 3 次，报告延迟 p50/p95/p99 和命中点数。

```bash
cmake -S . -B build/capacity -DCMAKE_BUILD_TYPE=Release
cmake --build build/capacity --target tsdb_capacity_bench -j1
build/capacity/tsdb_capacity_bench 800000000 400000000 7200 \
  "$PWD/build/capacity/db-1p2b" --series 10000 --query-ids 100 \
  --query-range 100000 --query-repeats 3 --batch-points 4000
```

输出中的 `initial_points_per_second` 是首阶段整体平均吞吐，`peak_one_second_points_per_second` 是
首阶段按整秒分桶的最高吞吐，`peak_batch_points_per_second` 是单次 WriteBatch 的瞬时速率；
报告时请区分这三个口径。`growth_seconds` 包含两小时节奏控制，`growth_points_per_second`
为该阶段含等待的平均速率。查询为 100 个 ID 的一次联合范围扫描，每个 ID 覆盖其最近
100000 个时间戳；因此命中点数约为 1000 万，而不是所有 ID 合计 10 万点。延迟包括打开
游标与完整消费结果的时间。该场景需要约两小时运行，不属于 quick/full 的默认回归套件。

该驱动直接新建并填充数据库，不会覆盖已有路径。数据规模、时长和查询规模可通过位置参数
及 `--series`、`--query-ids`、`--query-range`、`--query-repeats`、`--batch-points` 调整；用于正式验收时保留
上面的 800M / 400M / 7200 秒 / 100 / 100000 配置。

## 正确性门槛

性能结果只有在正确性测试通过后才有意义。运行性能评测前，先在干净的构建目录执行完整测试：

```bash
cmake -S . -B build/benchmark-check -DCMAKE_BUILD_TYPE=Release
cmake --build build/benchmark-check -j1
ctest --test-dir build/benchmark-check --output-on-failure
```

`tsdb_tests` 中的 `write_validation_contract` 覆盖同一序列跨批次和批次内部的时间戳回退、
重复时间戳、过期边界前后（`timestamp < cutoff` 拒绝，等于边界允许）、失败批次整体不生效，
以及失败后版本号、递增跟踪、查询结果和重启恢复状态不受污染；也检查并发写入同一序列时，
按提交版本观察到的时间戳严格递增。测试失败时不要把相应性能结果报告为有效结果。

局部调试：

```bash
python3 benchmark/runner.py --source "$PWD" --output "$PWD/build/eval-one" \
  --profile quick --cases perf_ingest,perf_recover
```

## 查看结果

| 输出文件 | 用途 |
| --- | --- |
| `summary.json` | 整体状态、配置、每个 run 的记录（状态、耗时、日志路径） |
| `metrics.csv` | 每个 (场景, 阶段, 重复) 一行：ops、ops/s、p50/p95/p99、RSS、磁盘、WAL |
| `aggregate.json` | 按 (场景, 阶段, 规模, 线程数) 汇总的中位数与极值 |
| `<case>-p<N>-t<T>-r<R>/run.log` | 单次运行的命令与原始输出 |
| `configure.log`、`build.log` | 构建日志，定位配置或编译失败 |
| 混合场景目录内 `samples.csv` | 当前/峰值 RSS、存活/待回收 SSTable、磁盘与 WAL 的过程采样 |

`--sample-interval` 设置采样间隔（秒，默认 10）；结束时即时唤醒采样线程。
混合输出 `initial_points` 与 `historical_read_points`，证明预载规模及实际读取历史数据。
恢复输出校验所有配置序列，`--expected-points` 要求精确匹配恢复点数；空库和错误返回非零。
读写延迟分位来自每线程最多 50000 个全时段蓄水池样本，采用 nearest-rank。
混合结果合并各线程样本，是近似估计；线程样本上限不表示累计操作数。
`rss_bytes` 在历史 metrics 中仍表示整进程峰值，采样中的 `current_rss_bytes`
才是当前 RSS；驱动与引擎同进程，不能据此宣称严格分离了驱动内存。

报告应给出多轮重复的中位数和波动。吞吐包含驱动侧的数据生成与校验，峰值 RSS 为引擎进程整体
（包括驱动批次、读取校验及混合延迟样本），磁盘占用为数据库目录下全部文件之和。

## 诊断基准

下列诊断场景补足正式性能套件没有单独区分的聚合与大 WAL 重放，不改变正式 benchmark 的
工作负载、通过门槛或结果口径。它们只用于定位和复现，结果应单独标注。

```bash
cmake --build build/benchmark-check --target tsdb_aggregate_bench tsdb_recovery_wal_bench -j1
build/benchmark-check/tsdb_aggregate_bench 1000 1000 100 5
build/benchmark-check/tsdb_recovery_wal_bench 1000000
```

`tsdb_aggregate_bench` 参数依次是每序列点数、序列数、窗口毫秒数、重复次数。它会构造确定性数据，
逐项验证 COUNT/SUM/MIN/MAX/AVG 的值、bucket 边界、序列及输出排序，再报告各操作的中位耗时、
结果吞吐、进程峰值 RSS 和数据库大小。当前聚合 API 会物化非空 bucket 结果，因此大序列数/小窗口
的结果集可能占用明显内存；这里的 RSS 包括导入、驱动与聚合阶段，不能当作聚合步骤的净增量。

`tsdb_recovery_wal_bench` 在子进程中同步提交指定数量的单序列数据后异常退出，不主动 Flush/Close；
父进程报告恢复前 WAL 字节数、重放字节数、Open 时间、恢复并逐点校验的总时间及点数。它是恢复压力
诊断，与正式 `perf_recover` 的 100M 导入库（大部分数据已刷成 SST）分开报告。

## 设计级 A/B 对照

`compare.py` 面向基线与候选 Release 二进制，用相同驱动、输入与同步持久化语义执行
AB / BA / AB 三轮交替。不会复用已有输出或数据目录，也不会用失败、缺指标、非有限值、
恢复丢点或混合读写错误的结果生成成功摘要。每次的命令、状态、原始输出和多轮中位数
保存在 `results.json` 与对应日志中。默认七种场景（uniform / hot / append /
compact / scan / narrow / mixed），可用 `--cases` 选择子集。

```bash
python3 benchmark/compare.py \
  --baseline /tmp/tsdb-baseline-build --candidate /tmp/tsdb-candidate-build \
  --output "$PWD/build/perf-ab" --data-root /tmp/tsdb-perf-ab \
  --points 10000000 --hot-points 3000000 --seconds 30 --repeat 3
```

**数据目录必须位于被测 Linux 文件系统**；先用 `stat -f -c %T /tmp` 验证，不能假设
`/tmp` 总是磁盘，也不要把宿主共享挂载与 Linux 容器数据层混在同一组比较中。
测试时不并行构建、跑回归或启动其他负载。交替顺序降低但不能完全消除磁盘缓存、
fsync、后台维护和温度漂移的影响；需要同时报告每轮结果，不宣称统计显著性。

| 场景 | 驱动与口径 |
| --- | --- |
| uniform / hot | 单写线程、1000 点/批、10000 Series；`seconds` 包括写入及最终 drain；热点为 8 Series 占 50% |
| append | 单热点驻留追加，最多 100 万点，禁后台合并；`append_seconds` 只测 WriteBatch 循环 |
| compact | 单热点每 10 万点 Flush、禁后台合并；单独计时显式 Compact，随后逐点校验完整扫描和重开 |
| scan | 单热点 Flush 后完整扫描三遍；不是点查，也不是冷缓存随机 I/O |
| narrow | 单热点一次性 Flush 成单个 SST / 单个 series chunk，执行 800 次独立的 128 点尾部窄窗口查询；用于把页索引的定位成本从噪声中分离出来 |
| mixed | 每版本先预载 N 点，再在同库 4 写 16 读，逐条扫描指定 Series；报告读写吞吐与 p95/p99 |

`narrow` 的查询次数由 `compare.py` 的 `kNarrowQueries = 800` 固定；每次查询逐点
校验 Series、timestamp、value 且必须恰好命中 128 点，`scan_points` 期望值为
`repeats × 128`，不是 `points × repeats`。窗口起点沿系列后半段按 997 点步长推进，
因此它测的是「长 series chunk 里跳过大量不可能命中的页」，而不是磁盘 I/O 吞吐。
`compare.py` 会把该场景的主指标记为 `scan_seconds`。

`tsdb_design_bench append|compact|scan|narrow points path repeats` 拒绝已有数据库，
正常与恢复扫描均校验每点的 Series、timestamp、value 和总点数；`narrow` 关闭后重开
还会逐点校验全部点数。`rss_bytes` / `rss_scope`
表示含写入、扫描、关闭和恢复阶段的整进程峰值，不是合并步骤单独的净内存。
`recover_seconds` 只测 Open；导入驱动的 `recovery_seconds` 包含 Open 和全库恢复扫描，
两者不能直接比较。`speedup_percent` 为基线耗时/候选耗时减一，或候选吞吐/基线吞吐
减一；**速度提升百分比不等于耗时减少百分比**。

设计级驱动必须用同一份 `benchmarks/design.cpp` 分别链接两个版本的库。基线源码没有
该新驱动时，可在其构建后手动编译，具体命令见
[`doc/性能优化-2026-11-25.md`](../doc/性能优化-2026-11-25.md)。该报告及其原始指标为
上一轮数据，不能与历史 WSL2 或 macOS 报告拼接成同一实验。

`c99b8ab` 之后的持续迭代（含 `narrow` 场景的引入、三轮 AB/BA、五轮复测、
1 亿点库 60 分钟混合验收与收敛判据）见
[`doc/性能优化-迭代-2026-11-25.md`](../doc/性能优化-迭代-2026-11-25.md)，
原始指标为 `performance-results-round1-*.json`。每轮实验各自独立，不与上一轮混算。

## 包含并发过期清理的课程验收

`scripts/course_acceptance.py` 在 Linux 上串行运行均匀、热点两种分布，各自新建一亿点库，
执行 3600 秒混合负载，再在独立一亿点库上执行不调用 Close 的退出与恢复验证。
所有负载固定在逻辑 CPU 0–3；调用前须完成 Release 构建和 CTest，并确认本地 SSD 和足够空闲空间。

```bash
python3 scripts/course_acceptance.py \
  --binary-dir "$PWD/build/release" --source "$PWD" \
  --output "$PWD/results/course-new-run" --batch-points 16000
```

输出目录必须不存在。驱动接受 `--batch-points 16000` 或 `32000`，缺省 32000；每种配置使用独立新目录。
需要 Python 3.9+、Linux/WSL2 的 taskset、/proc 与 GNU `/usr/bin/time`。主阶段均记录 OS 完整进程峰值 RSS。
每项保存完整命令、日志、退出码、每五秒 `/proc` 资源记录、源码及程序哈希和逐项通过条件。
低于 1 GiB 剩余空间或阶段超时会终止该阶段并记失败；结果缺失也不能记为通过。

mixed 的 `--expire-interval 60` 每分钟尝试将截止时间戳增加 1。启动时统计历史数据中各截止范围
的点数；仅在已成功写入点数不小于累计过期点数时执行清理，因此保留至少初始容量的有效点数。
负载结束后逐序列扫描，验证数据未过期、时间戳严格递增、序列编号正确，且最终有效点数精确等于
初始点数加成功写入点数减过期点数。最终核对不计入混合吞吐时间，但纳入进程峰值 RSS。
该模式要求历史时间戳非负、初始过期边界不大于零，且新写入起点超过本轮所有过期边界。

`results.json` 区分打开服务耗时 `open_seconds` 和包含全量点数核对的 `total_seconds`，
分别检查 60 秒门槛；512 MiB 按 536870912 字节比较。每种完整长负载只有一轮，结果证明该轮
是否达到验收门槛，不能据此声称统计上的稳定优势。故障注入以 CTest 的详细日志另行佐证。

## 已有 12 亿点库的独立复核

`tsdb_capacity_audit DB 100` 只适用于 `tsdb_capacity_bench` 的 10000 序列、最终 12 亿点确定性数据。
它逐序列验证每个时间戳、序列号和数值，总计 12 亿点；再对 100 个 ID 的 `[20000,120000)`
联合范围查询采样 100 次，每次必须完整返回 1000 万点，输出每次原始微秒延迟和经验 p50/p95/p99。
需在其他性能负载结束后、同样的 CPU 0–3 限制下运行。全量核对已预热缓存，报告须注明此缓存状态。
该复核没有重做两小时写入，不能替代或改写原始容量运行的耗时。

原容量驱动默认只有三次查询；这些分位值描述三次样本，不足以说明稳定尾延迟。
容量驱动的 `initial_seconds` 是初始写入循环耗时，不包含后来执行的最终 Flush，不能和导入驱动
含最终刷盘/合并的 `seconds` 直接比较。

`scripts/recovery_crosscheck.sh BINARY_DIR NEW_OUTPUT_DIR [16000|32000]`（缺省 32000） 在其他性能负载结束后，另建均匀、热点
各一亿点库并执行异常退出与恢复。它使用 `/usr/bin/time -v` 独立记录整个进程生命周期的峰值 RSS，
覆盖 `_exit` 和 Close 阶段；保留命令、原始输出及退出状态。这是资源测量的独立补测，和主验收的
恢复结果分别保留，不能用较快的一次替换较慢或失败的一次。

`tsdb_mixed_audit` 是混合测试后的独立值校验器。`scripts/audit_mixed_results.py --binary-dir DIR
--suite RESULT_DIR --output NEW_DIR` 从主验收 JSON 读取参数，重建原始导入的确定性随机序列，
逐点核对仍有效的历史数值，以及新写入点的时间戳、数值、批次完整性和四个写线程的实际进展。
校验器每个原始点暂存两字节预期数值；该额外工作区只用于结束后的复核，不能算进混合吞吐，
也不能用其内存值替代原始混合进程 RSS。`benchmark_mixed_audit_smoke` 覆盖均匀/热点正例，
并要求错误的最终点数和过期边界被拒绝。

混合负载的延迟蓄水池按线程分别抽样，合并后近似线程等权；各线程操作量不同时，它不是严格按全部
操作加权的总体分位。`scan_max_us` 为保留样本中的最大值，不是全运行所有查询的绝对最大值。
报告应称为抽样分位估计和样本最大值。容量复核的 100 次查询逐次完整记录，不使用蓄水池。

## 完整补测流水线

```bash
bash scripts/complete_acceptance.sh BINARY_DIR SOURCE NEW_OUTPUT_DIR 16000 PREFLIGHT_DIR
```

第五个参数提供已通过的候选 CTest 预检记录；所有输出目录须新建。流水线依次运行一亿点完整验收、
恢复资源补测、混合独立值校验、八亿加四亿点/7200 秒容量写入，以及十二亿点独立全量值校验与 100 次查询。
将第四参数改为 32000 可独立执行另一配置，mixed 仍固定 100 点/批。
`pipeline.exit=0` 表示程序和数据校验完成，不保证容量内存门槛通过；
最终运行 `python3 scripts/verify_acceptance_results.py RESULT_DIR`，分别查看
`course_100m_status`、`capacity_write_512MiB_status` 与 `capacity_1p2b_512MiB_status`。
32k 历史容量证据没有 `capacity-run` 子目录，写入资源结果保留于原始容量日志，并按已观测峰值下界报告。

完整结果一致性审计还读取 `baseline-check/ctest.log` 和 `ctest.exit`；如复用旧根目录回归，须同时保留明确的 `PROVENANCE.txt`，不得将其标为当前批次性能测试。

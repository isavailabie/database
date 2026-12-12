# 时序数据存储引擎

单机 C++20 时序引擎，支持原子批次写入、范围扫描、五种窗口聚合、过期清理、并发读取和崩溃恢复。架构、实验及限制见[时序数据系统汇报](时序数据系统汇报.md)。

## 读路径优化（2026-12-12 合入 project2）

在 `7a91402` 基础上只改读路径：多序列扫描预筛文件、按序列块实际长度分配解码缓冲、整条记录一次解码、单序列不重叠来源免堆顺序读、小结果聚合在单一快照内按序列计算。≤8 个序列的查询保持原版代码路径。写入确认、文件格式和默认批大小均未改变。

验收机（共享服务器，固定 4 个空闲物理核）：

| 项目 | 结果 |
| --- | --- |
| 官方 tsdb-benchmark fa40f14 standard | 21/21 |
| 项目 CTest | 13/13 |
| 万序列窄查首点 / 宽扫峰值 RSS | 75.3→25.8 ms / 225→37 MiB |
| 100 ms 窗口聚合（40 万点、100 序列） | 50.7→27.9 ms |
| 单线程逐点解码（`tsdb_decode_bench`） | 51.2→40.4 ns（-O3），60.4→30.0 ns（-O2） |
| 饱和 4 写 16 读，热点，8 轮交替 | 写吞吐 +13.8%（8/8 轮），写 p99 −10.8%（8/8），每秒读点数 +7.4%（7/8） |
| 饱和 4 写 16 读，均匀，8 轮交替 | 写吞吐 +4.8%（7/8），写 p99 −11.4%（8/8） |
| 导入 16k/32k/100k（100 万零 3 点，各次独立新库） | 写循环 238/186/156 ms，含收尾 1.457/1.448/1.414 s，写 p99 8.2/11.7/18.8 ms |

共享主机变异系数经常超过 5%，配对比较以符号检验为准。定位过程见[修正版报告](experiments/read-write-screen/acceptance-server-20261212/v4-heapless-scan/README.md)，首轮对照见[验收机报告](experiments/read-write-screen/acceptance-server-20261212/README.md)。下文冻结源码证明、历史容量和小时级结果属于此前的基线，不自动适用于本版本。

<!-- CURRENT_VALIDATION_START -->
## 当前版本与验收状态（2026-12-09）

根目录已收敛为一套实现，服务默认持锁 Flush，导入驱动显式启用锁外 SST 构建；16k、32k、100k 是同一实现的批次参数。默认导入批次 16k。100k 不保证各项指标更好，必须分别报告吞吐、延迟和内存。

冻结候选的 41 文件清单摘要为 `1b8c775d3aef6954de0bd6747b4365b1ee6c5876ae621325c86f14fd918936ec`。根目录 38 个运行／测试／驱动文件与已测文件逐字节一致；另三项是候选旧说明和两个不用的 v1 脚本。详见 [交付源码核对](experiments/final-validation-20261208/DELIVERY-SOURCE-PROOF.json)。旧根目录及候选均有完整压缩备份，不再维护并列实现。

| 验证范围 | 本次状态 | 口径 |
| --- | --- | --- |
| 冻结版本资格测试 | 128 阶段完成，独立审计通过 | 两种 Flush 默认配置、三轮完整 CTest、额外崩溃与压力、三批次尾批、独立逐值模型与三轮专项 |
| Linux ASAN / UBSAN | 13/13 通过 | 泄漏检查开启；初次缺运行库的构建失败记录保留，补齐用户目录运行库后完整重跑 |
| 当前版本 16k 完整验收 | 已完成，见 [16k 单项门槛](experiments/final-validation-20261208/evidence/16k-summary.json) | 新建一亿点，均匀／热点各一小时；随后十二亿点、两小时增长、全值及查询 |
| 当前版本 32k 完整验收 | 等待磁盘空间 | 独立新库，同一源码；不能转记 16k 成绩 |
| 当前版本 100k 完整验收 | 延后，首轮 push 后最后运行 | 不阻塞中午交付；完成后再补数据和文档并 push |
| 历史优化长测 | 九组实测、十八组匹配非空 WAL 均完成审计 | 属于旧候选；九组十二亿点写 RSS 超限，一组增长时长超限，均保留 |

上述状态不能解释成当前版本三个批次已全部验收，也不能解释成所有资源门槛通过。用户已明确暂缓修复十二亿点写入的 512 MiB 门槛；最终仍按实测报告。
<!-- CURRENT_VALIDATION_END -->

## 官方功能验收

Linux 上使用官方 standard 套件，命令及性能对照口径见 [benchmark 说明](benchmark/README.md#官方正确性入口与性能对照)。2026-12-11 官方 standard 全部 21/21 用例通过，耗时 45.04 秒。见[原始报告](benchmark/official/results/standard-fa40f14.json)。

## 构建和测试

需要 CMake 3.16+、C++20 编译器、Python 3.9+。完整服务器验收需要 Linux、taskset、GNU time 和 `/proc`。

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --parallel 4
ctest --test-dir build --output-on-failure
```

默认 `TSDB_DEFAULT_UNLOCKED_FLUSH=OFF`；`tsdb_bench`、容量和公平导入驱动显式选择锁外 Flush，`tsdb_mixed_bench` 显式选择持锁 Flush。库和使用其头文件的目标继承一致的配置宏。测试锁外默认配置时另建目录并设置 `-DTSDB_DEFAULT_UNLOCKED_FLUSH=ON`。

```bash
# 三种参数共用同一实现；每次使用不存在的新数据库目录。
./build/tsdb_bench 100000000 --series 10000 --batch-points 16000 --path /path/to/fresh-db
# 将批次改为 32000 或 100000；混合服务测试仍固定约100点/请求。
python3 benchmark/runner.py --source "$PWD" --output "$PWD/build/benchmark-quick" --profile quick
```

完整验收及各计时边界见 [benchmark 说明](benchmark/README.md)。容量增长限速不是最大写入能力；完整秒峰值不是单批瞬时峰值。纯计数查询和逐点 checksum 查询分开报告。512 MiB 为实测 RSS 门槛，不是 cgroup 限制，不包含 OS 页缓存。

## 本轮保留与淘汰

保留：缓冲解码、单序列／多序列分别选择归并堆、当前窗口聚合及大输出暂存、正确封段的锁外 Flush 导入配置、统计页数缓存、一次编码写 SST、不重叠范围顺序 Compaction，以及后台线程遵守 Open 调用者 CPU 集合。

Linux 三轮短测中，300 次 GetStats 耗时约降低 92%；组合显式 Compaction 耗时约降低 41%。这是专项耗时，不能当作整体吞吐同比提升。额外 SST 并行调度、跳过空任务等方向未达到稳定收益要求，保留原始记录后不采用。详细取舍见[短测记录](experiments/optimization-lab-20261208-short/README.md)与[采用决策](experiments/final-validation-20261208/ADOPTION-DECISION.json)。

### 当前版本的三轮资格实验

以下为 CPU 0–3 的三轮轮换对照中位数，属于资格专项，不是完整长测成绩。共享主机四个逻辑 CPU，不是独占四个物理核心；性能数据库在 `/home` 的块设备文件系统上，物理 SSD 型号未独立确认。混合负载从一千万点起步，每轮 30 秒、4 写 16 读，并发过期；导入使用 16k，服务使用持锁 Flush。所有数据独立逐值核对。

| 指标 | balanced 对照 | 冻结版本 | 变化 |
| --- | ---: | ---: | ---: |
| 一亿点共享库 Open | 1.670 s | 1.578 s | -5.5% |
| 一亿点单序列完整复核 | 6.016 s | 5.335 s | -11.3% |
| 约百万点联合查询 | 0.1412 s | 0.1113 s | -21.2% |
| 千万点均匀导入，含驱动 drain | 6.242 s | 4.535 s | -27.3% |
| 千万点热点导入，含驱动 drain | 5.580 s | 3.959 s | -29.0% |
| 均匀混合写入 | 38,918 点/s | 40,007 点/s | +2.8% |
| 均匀混合扫描 | 36,031 次/s | 39,123 次/s | +8.6% |
| 热点混合写入 | 44,113 点/s | 49,121 点/s | +11.4% |
| 热点混合扫描 | 43,274 次/s | 43,283 次/s | 基本持平 |
| 均匀写／读 p99 | 33.41 / 10.28 ms | 31.86 / 9.91 ms | 均改善 |
| 热点写／读 p99 | 51.97 / 8.00 ms | 46.48 / 7.55 ms | 均改善 |

Open、单序列复核和联合查询共用已存在的一亿点库，属于热缓存专项；独立全值模型先验证该库，不能当作冷启动结果。千万点导入为不同的新库。三轮只用于筛选，不证明所有规模下都稳定获得相同收益。

千万点、100 个序列、1 ms 窗口的 COUNT 中位耗时由 balanced 的 2.161 s 变为 2.515 s，约慢 16.3%；整次五操作进程峰值 RSS 由 683.37 MiB 降至 41.24 MiB，约降 94.0%。这是磁盘暂存换内存的明确取舍，不能宣传成所有聚合都更快；RSS 是五操作进程的 OS 完整峰值，不是 COUNT 单独峰值。

数据与原始日志：[资格指标](experiments/final-validation-20261208/evidence/final-qualification/audited-qualification/metrics.csv)、[五种聚合](experiments/final-validation-20261208/evidence/final-qualification/audited-qualification/aggregate.csv)、[独立审计](experiments/final-validation-20261208/evidence/final-qualification/audited-qualification/audit.json)。

## 历史完整结果与证据

2026-12-06 原候选的 16k、32k 完整结论保留为历史对照，不能转记给当前源码。之后九组历史优化长测及十八组非空 WAL 补测均已复核：[历史指标](experiments/final-validation-20261208/evidence/historical-full/full-capacity-metrics.csv)、[组合审计](experiments/final-validation-20261208/evidence/historical-full/verified-full-sweep.json)。其中原严格审计的空 WAL 覆盖失败未改写，另以匹配非空 WAL 提供覆盖；增长时长超限和写 RSS 超限仍是失败。

压缩源码与原始证据、失败记录、每轮配对结果及独立审计均保留。不存在“每项都最快”的保证；对方组硬件、CPU 限制和缓存状态未核实，不能据截图宣称同条件胜负。

# Benchmark 与验收

根目录为当前维护实现。`benchmark/runner.py` 提供 smoke、quick、standard、full 场景；它们不等同于全部课程／容量验收。每轮必须新建输出目录，不覆盖原始记录。

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --parallel 4
ctest --test-dir build --output-on-failure
python3 benchmark/runner.py --source "$PWD" --output "$PWD/build/eval-quick" --profile quick
```

| 档位 | 初始点数 | 单场景混合时长 | 重复 |
| --- | ---: | ---: | ---: |
| smoke | 100,000 | 10 s | 1 |
| quick | 1,000,000 | 60 s | 1 |
| standard | 10,000,000 | 600 s | 3 |
| full | 100,000,000 | 3600 s | 1 |

runner 的默认 full 不主动过期，不能单独证明并发清理通过。完整一亿点课程阶段用 `scripts/course_acceptance.py`，参数以 `--help` 为准，支持显式 `--batch-points 16000/32000/100000`，脚本缺省32k。独立 `tsdb_bench` 和容量驱动缺省16k；runner还会显式选择自己的批大小，不能仅凭引擎默认值推断实际负载。混合服务固定约100点／请求，不随导入参数改变。

## 两种 Flush 配置

`TSDB_DEFAULT_UNLOCKED_FLUSH=OFF` 为库的默认服务配置。导入、容量及公平 bulk 驱动显式开启锁外构建；mixed 驱动显式关闭。两种配置共用一份引擎，库头文件与消费目标继承一致的宏。测试另一种默认值须使用独立构建目录：

```bash
cmake -S . -B build-unlocked -DCMAKE_BUILD_TYPE=Release -DTSDB_DEFAULT_UNLOCKED_FLUSH=ON
cmake --build build-unlocked --parallel 4
ctest --test-dir build-unlocked --output-on-failure
```

Freeze 持锁封段，SST可按配置锁外构建，Publish持锁发布并按冻结边界回收旧WAL；不是异步确认写入。已确认请求仍满足同步持久化语义。

## 容量与公平导入口径

```bash
./build/tsdb_capacity_bench 800000000 400000000 7200 /path/to/fresh-capacity-db \
  --series 10000 --query-ids 100 --query-range 100000 \
  --query-repeats 100 --batch-points 16000
```

每个批大小分别新建库，800M初始导入后，在7200秒内追加400M。程序版本3把增长时长目标及总点数分别报告；限速增长的平均速率不是最大吞吐。容量初始 `initial_seconds` 不包含最终 drain。最高完整秒桶、单批瞬时峰值、整体平均三个字段分开解读，短于1秒的烟测可能没有完整秒桶。

`benchmarks/bulk_probe.cpp` 为相同输入和相同 Flush／稳定观测／Close 边界的公平对照驱动。它写入相邻的 `db.write-samples.csv`，该CSV是证据，不能随数据库归档误删。`write` 与 `verify` 分进程，三批次均有非整除尾批验证。最终公平对照每种批次按AB/BA轮换三轮、每版每轮800M点；当前完成范围以上层README状态为准。

`preclose_wal_sync_ns`、`preclose_flush_ns`、`preclose_compaction_ns` 为Close前已完成阶段累计时间，可能包括重叠和等待，不能相加当互斥墙钟时间。WAL同步计数也不是所有文件fsync的总数。

## 正确性和资源门槛

完整验收分别覆盖均匀／热点一亿点、各一小时4写16读并发清理、独立逐值模型、异常退出和恢复，以及十二亿点全值和100次千万点查询。课程恢复60秒门槛对应一亿点，不能与十二亿点Open混淆。原主轮WAL可能为空，额外匹配诊断明确构造新鲜100M SST加一批非空WAL；后者是新增覆盖，不替换主轮恢复计时。

容量纯计数查询和额外的逐点checksum查询分别保留；后者包括游标建立、完整遍历、顺序检查和逐点checksum累计。checksum是按uint64字段字异或乘法累计，不声称是标准逐字节FNV。独立全值校验发生在100次查询前，分位数因此是预热后100样本经验分位，不能称作冷缓存或生产稳定上界。

CPU固定四个逻辑CPU、共享主机；物理SSD型号未独立确认。512MiB按完整OS进程峰值RSS判定，不是cgroup限制，不含页缓存。带独立模型的辅助校验进程额外占用工作区，其RSS不替代引擎容量门槛。正确性通过、时长通过、读RSS通过、写RSS通过分开报告。

## 数据与状态

[README](../README.md)区分当前冻结版与历史结果，保留16k、32k、100k各自状态。当前维护源码与已测清单对应关系见[源码证明](../experiments/final-validation-20261208/DELIVERY-SOURCE-PROOF.json)。完整原始日志、失败记录、源码快照和独立审计保留于实验档案，未完成的批次不填入已有版本的成绩。

## 官方正确性入口与性能对照

在 Linux 上检出 [官方 benchmark](https://github.com/iamrainyday/tsdb-benchmark)，从本项目运行 `scripts/official_correctness.sh /path/to/tsdb-benchmark /path/to/fresh-result`。以 standard 全套报告作为功能验收依据。项目内 CTest 保留作回归，历史通过次数不能换算为官方通过数。

性能对照在官方通过后执行。同一引擎、同一 CPU 集合及磁盘，按批大小 16000、32000、100000 分组。每组记录新库导入（含 drain）、完整秒峰值、单请求 p99、均匀／热点 4写16读、读写 p99、千万点扫描与 checksum、聚合、恢复、进程峰值 RSS。读专项另区分单序列窄范围、多序列归并、冷热缓存及提前关闭。比较批次对读取的影响时另记录 SST 数量、层级与查询点数；固定数据库快照用于隔离纯读取算法变化。未完成的场景保留为空。

### 读优化发布前短测

**两个独立门槛。** 功能只认官方 `standard` 全量通过，内部 CTest 验证额外契约；不以官方用例用时排序。Linux 入口固定上游 `fa40f146d996ad614187947cd5ec76593ebd388a`，拒绝脏检出和不同提交，记录被测引擎、头文件、适配器摘要。Docker 内如无 Git，应在宿主检出并验证同一提交及干净状态，再只读挂载、按脚本的编译和测试步骤运行。公开 S5 批大小混合为 1–8、15–90、250–800、2500–5000；S12 为 50k，S8 为 250 万点。S9 允许超预算批次被完整拒绝。这些不是隐藏性能输入的约束。

**同一套驱动测两版。** 两个 Linux Release 构建分别提供 `tsdb_bulk_bench`、`tsdb_read_shapes`、`tsdb_aggregate_bench`、`tsdb_bench` 和 `tsdb_mixed_bench`。旧基线没有 `tsdb_read_shapes` 时，将当前 `benchmarks/read_shapes.cpp` 以 `c++ -std=c++20 -O3 -DNDEBUG -pthread -I基线源码/include benchmarks/read_shapes.cpp 基线构建/libtsdb.a -o 基线构建/tsdb_read_shapes` 链接到旧引擎。正式比较前核对两版源码及其官方报告，脚本校验报告状态并保存二进制摘要；报告本身不签名证明二进制身份。

```bash
# 在 Linux 上使用独立的本地磁盘临时目录，输出路径必须不存在
python3 benchmark/read_matrix.py --baseline "$BASE_BUILD" --candidate "$NEW_BUILD" \
  --baseline-gate "$BASE_OFFICIAL_JSON" --candidate-gate "$NEW_OFFICIAL_JSON" \
  --scratch "$DB_SCRATCH" --output "$NEW_RESULT_DIR" \
  --rounds 3 --points 1000003 --samples 3 --mixed-seconds 8
```

| 模块 | 固定项与改变项 | 判据及输出 |
| --- | --- | --- |
| 导入敏感性 | 仅候选写；1 万序列，轮换 16k/32k/100k，每批档每轮独立新库 | 重开逐点逐值验尾批；写循环、含稳定观测和 Close 的总耗时、每请求实际样本 CSV、RSS |
| 查询形状 | 每批档上两版读同一个已关闭的库；1/100/10000 序列 × 最近 3 个时间戳/全范围 × 首点即关/读到底 | 固定无后台合并，1 次预热再重复采样；测发起到首点和包含关闭的总时间，核对顺序、值和点数，记录活跃 SST 与进程高水位 RSS |
| 聚合 | 同一确定性生成器，每次新库 40 万点、100 序列；1/100 ms × 五种运算 | 独立检查每个桶的范围、值、计数和顺序；每操作 3 次取中位，五种操作分报 |
| 混合服务 | 同样生成器各建新库，种子批固定 16k；均匀/热点，4 写 16 读，服务写请求约 100 点 | 历史读取非空、错误数为零；记录读写吞吐和请求 p99。完整并发过期、恢复与容量长测另走课程入口 |

每轮顺序 AB/BA 交替，批大小循环轮换；全部运行串行。`results.json` 保留每次命令和输出，`summary.json` 先取每轮中位，再取轮间中位。短测结果不是冷盘，也不是隐藏跑分。`--points` 改变导入/扫描/混合种子规模，不改变独立聚合夹具。需扩大覆盖时可加 `--batches 100 1000 5000 16000 32000 100000`；这些新增档位不属于本轮成绩。一般性能入口 `runner.py --batch-points N` 同步设置导入、预载和恢复前的请求大小，不改变混合服务请求。

**2026-12-11 实测**：Ubuntu 22.04 aarch64 Docker、CPU 0–3、GCC 11.4 Release，数据置于 Linux 本地卷。基线 `7a91402`，最终候选 `src/tsdb.cpp` SHA-256 `87989a3d5a9982127476ea4daad0de3653a05206ed49af5b140d5a6c3cb8958f`。两版均通过官方 standard；最终候选用普通用户及独立空临时目录运行 CTest 13/13。第一轮用 root 测试时权限故障注入不生效，随后普通用户受镜像自带的同名临时目录影响；未修改断言，隔离临时目录后通过。

- 三批各 3 轮：16k/32k/100k 的写循环中位耗时 98.85/86.04/65.27 ms；含收尾 1.340/1.326/1.319 s，写进程峰值 30.7/34.5/45.9 MiB。`bulk_probe` 收尾阶段要求连续多次稳定观测，短任务有约 1.2 s 的人为等待，不能将 1.6% 解读为引擎收益上限。100k 仅 11 个写请求，经验 p99 就是本轮最慢请求。各批档的窄查首点不随批大小单调变化。
- 32k 建库，同库对照：10000 序列 × 3 时间戳，首点 12.29→3.81 ms，读完 16.38→5.80 ms；10000 序列 × 100 时间戳，读完 147.19→97.01 ms，读进程峰值 RSS 234.86→40.02 MiB。100 ms 窗口五种聚合总耗时降低 56.3%–57.5%；1 ms 窗口、单序列窄查没有一致收益。
- 均匀 4 写 16 读短测没有吞吐提升；热点 8 s 短测读 p99 上升 10.6%。另外以 `--hot-recheck --rounds 3 --mixed-seconds 45` 独立复测：读 p99 中位数 1.402→1.421 ms（+1.3%，配对方向不一致），写吞吐 248922→239733 点/s（−3.7%，三轮均降），写 p99 13.86→14.42 ms（+4.0%，三轮均升）。[45 秒复测数据](../experiments/read-write-screen/linux-hot-45s/results.json)。保留读优先候选，不把多序列收益解释为混合服务普遍提速；上服务器验证热点长稳态后再决定是否作为默认版本。

**等量读负载诊断（不代替饱和测试）**：保存一份已关闭的热点种子库，每个测试进程启动前恢复到同一个专用实验绝对路径（WAL 路径也须匹配，直接拷到另一路径会被引擎拒绝）；用相同版本的 `benchmarks/mixed.cpp` 分别链接两版引擎。`tsdb_mixed_bench 30 --writers 4 --readers 16 --keep --hot --expected-points 1000003 --path "$DB_COPY" --history-reads-per-sec 1000` 表示每个读线程每秒定时提交 1000 次单序列查询，只读种子数据的时间区间，不随追加量改变。每轮应完整完成 480000 次读；跨版本须检查 `scanned_points` 相等；漏发即失败，不计为写入胜出。此模式读延迟从计划发起时刻算起，包含排队，不能直接对比旧模式只计服务时间的读 p99。另跑原不定速模式衡量饱和服务，固定读档位不能替代所有并发比例。

[官方报告](official/results/read-buffer-fa40f14.json) · [三轮分项中位数](../experiments/read-write-screen/linux-read-final/summary.json) · [原始数据、命令与二进制摘要](../experiments/read-write-screen/linux-read-final/results.json) · [内部回归](../experiments/read-write-screen/linux-read-final/ctest.log)。

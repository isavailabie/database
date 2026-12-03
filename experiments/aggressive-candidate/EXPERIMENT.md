# 激进候选版：服务器运行手册

这份手册供 Linux 服务器执行基线与候选版对照。候选目录为
`experiments/aggressive-candidate/`；项目根目录是基线。两份源码和构建目录分开，数据库与结果也分开保存。
候选版把导入/恢复/容量负载的写入批次从 4000 提到 16000；导入/恢复/容量负载用 200000 点 MemTable，
mixed 维持 100000 点以控制查询路径的内存扫描范围。这些是待测设置，不能预先当作性能提升。

## 当前服务器测量

以下结果来自 `49.52.27.96`，没有在本地运行构建或性能测试。2026-12-04 候选版在服务器
Release 构建后 7/7 项 CTest 通过。100M、10000 序列、16k 点/批的导入结果：

| 分布 | 总吞吐 | 写入阶段吞吐 | 写入 p99 | RSS | 恢复时间 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 均匀 | 1,048,020 点/s | 1,077,470 点/s | 79.5 ms | 159.5 MB | 20.83 s |
| 热点（8 个热点序列） | 1,436,360 点/s | 1,499,570 点/s | 64.8 ms | 195.7 MB | 19.52 s |

与项目根目录基线的 100M 结果（基线批次 4k，候选批次 16k）：

| 分布 | 基线吞吐 / p99 / RSS | 候选吞吐 / p99 / RSS |
| --- | ---: | ---: |
| 均匀 | 634,765 点/s · 38.7 ms · 183.5 MB | 1,048,020 点/s · 79.5 ms · 159.5 MB |
| 热点 | 932,623 点/s · 35.4 ms · 173.2 MB | 1,436,360 点/s · 64.8 ms · 195.7 MB |

均匀结果日志：`results/v3-ingest-100m-20261204-025149/uniform.log`；热点复测日志：
`results/v4-hot-100m-20261204-025946/hot.log`。热点运行使用 200k MemTable；其写入 p99
较先前 400k 配置测得的 112.9 ms 更低。上述 100M 结果达到约 90 万点/s 的目标。12 亿点、
8 亿初始导入并在 7200 秒内追加 4 亿点的容量与查询测试也已完成，退出码为 0：

| 指标 | 服务器结果 |
| --- | ---: |
| 首次导入 800M | 773.878 s · 1,033,760 点/s |
| 初始导入单批峰值 | 3,284,450 点/s |
| 初始导入最高单秒 | 1,664,000 点/s |
| 7200 秒追加 400M | 55,555.6 点/s |
| 总点数 | 1,200,000,000 |
| 100 ID × 100k 时间点 | 10,000,000 点 |
| 查询 p50 / p95 / p99 | 1.567 / 1.581 / 1.581 s |
| 峰值 RSS | 915,324,928 bytes |
| 数据库占用 | 18,837,922,150 bytes |

原始日志、运行编号与退出状态保存在
`results/capacity-v4-20261204-030214/`；服务器数据库保存在
`/home/gp3/codex-bench-65bc123/results/capacity-v4-20261204-030214/candidate-db`。
最高单秒按导入开始后的整秒分桶统计，单批峰值是单个 `WriteBatch` 的速率；两者口径不同。

另一次 30 秒 mixed A/B（10M 初始点、4 写线程/16 读线程、同为 16k 批次、单轮）中，候选写吞吐
288,273 点/s、扫描吞吐 17,112 次/s、扫描 p99 4.22 ms、写入 p99 3.99 ms、峰值 RSS 119.8 MB；
基线分别为 273,184 点/s、15,056 次/s、4.60 ms、4.07 ms、128.1 MB，双方均为零错误。
这是单轮短测，用于观察趋势；最终比较时应继续用运行手册的 AB/BA 多轮中位数。

## 1. 环境与源码准备

在干净的 Linux 主机上解压/拉取完整项目，并确认根目录下同时有项目文件和
`experiments/aggressive-candidate/`。需要 CMake 3.16+、支持 C++20 的 GCC/Clang、Python 3.9+。
数据目录必须放在实际被测磁盘上；不要用 tmpfs 或网络共享目录。运行前确认磁盘有足够空间容纳两份数据库，
并停止其他重负载。两小时测试期间不要同时运行另一版本、构建或全量测试。

```bash
cd /path/to/project2
git rev-parse HEAD
git status --short
df -h .
```

候选目录不是独立 Git 仓库。为区分两组源码，请记录提交号和主要文件校验值：

```bash
sha256sum src/tsdb.cpp benchmarks/ingest.cpp benchmarks/recover.cpp benchmarks/capacity.cpp \
  experiments/aggressive-candidate/src/tsdb.cpp \
  experiments/aggressive-candidate/benchmarks/ingest.cpp \
  experiments/aggressive-candidate/benchmarks/recover.cpp \
  experiments/aggressive-candidate/benchmarks/capacity.cpp
```

本候选是隔离源码快照，不是 Git 子仓库；用 SHA-256、项目压缩包和结果目录标识候选内容。

## 2. 分别构建并跑正确性门槛

```bash
cmake -S . -B build/baseline-release -DCMAKE_BUILD_TYPE=Release
cmake --build build/baseline-release -j1
ctest --test-dir build/baseline-release --output-on-failure

cmake -S experiments/aggressive-candidate \
  -B build/aggressive-candidate-release -DCMAKE_BUILD_TYPE=Release
cmake --build build/aggressive-candidate-release -j1
ctest --test-dir build/aggressive-candidate-release --output-on-failure
```

两套 `ctest` 都必须全部通过，再做性能测试。`write_validation_contract` 覆盖单序列时间戳回退、过期边界、
批次内部/跨批次的递增规则和失败批次整体不生效。记录完整构建输出、测试摘要和失败日志；任何失败都先停止，
不要把性能数据记作有效结果。

## 3. 先做短时 A/B

以下命令会对 uniform、hot、mixed 三种负载按 AB/BA 顺序各跑三轮，使用新数据库，并在结果 JSON 中保存配置、
日志和每轮指标。约需几十分钟，先用它确认候选没有明显回退或内存风险：

```bash
RUN_ID="$(date +%Y%m%d-%H%M%S)"
mkdir -p results
python3 experiments/aggressive-candidate/benchmark/compare.py \
  --baseline build/baseline-release \
  --candidate build/aggressive-candidate-release \
  --output "$PWD/results/ab-$RUN_ID" \
  --data-root "$PWD/results/ab-data-$RUN_ID" \
  --points 10000000 --hot-points 3000000 --seconds 30 --repeat 3 \
  --baseline-batch-points 4000 --candidate-batch-points 16000 \
  --cases uniform,hot,mixed
```

查看 `results/ab-$RUN_ID/results.json` 和各轮 `.log`。重点对比写入吞吐、写入 p99、混合扫描吞吐/p99、峰值 RSS、
磁盘占用、flush/compaction 次数；看三轮中位数和各轮波动，不只看最快一轮。候选 RSS 超过服务器余量或出现错误时，
不要直接进入 12 亿点长跑。

为了拆分批大小的影响，可再用新的 `RUN_ID` 重跑，并把两个 `--*-batch-points` 都设为 `4000`。
第一轮比较的是“批次 + MemTable”组合；同批次的对照可观察剩余差异。可选补测 `--cases` 中的
`append,compact,scan,narrow` 设计级场景，但这些不是 12 亿容量测试的替代品。

## 4. 12 亿点容量与两小时持续写入

先用小规模确认命令和磁盘路径无误（会新建数据库）：

```bash
build/aggressive-candidate-release/tsdb_capacity_bench \
  1000000 1000000 30 "$PWD/results/capacity-smoke-db" \
  --series 10000 --query-ids 100 --query-range 1000 \
  --query-repeats 1 --batch-points 16000
```

小跑通过后，基线和候选各自完整运行一次。每次约两小时以上；两个版本必须串行执行，不能共用数据库路径。
下例中的 `RUN_ID` 要在开始时生成并保留；容量命令拒绝覆盖已存在的数据库目录。

```bash
RUN_ID="$(date +%Y%m%d-%H%M%S)"
mkdir -p "results/capacity-$RUN_ID"
set -euo pipefail

build/baseline-release/tsdb_capacity_bench \
  800000000 400000000 7200 \
  "$PWD/results/capacity-$RUN_ID/baseline-db" \
  --series 10000 --query-ids 100 --query-range 100000 \
  --query-repeats 3 --batch-points 4000 \
  2>&1 | tee "results/capacity-$RUN_ID/baseline.log"

build/aggressive-candidate-release/tsdb_capacity_bench \
  800000000 400000000 7200 \
  "$PWD/results/capacity-$RUN_ID/candidate-db" \
  --series 10000 --query-ids 100 --query-range 100000 \
  --query-repeats 3 --batch-points 16000 \
  2>&1 | tee "results/capacity-$RUN_ID/candidate.log"
```

首阶段导入 8 亿点，记录最快导入时间和写入速率；接着在 7200 秒内按节奏写入 4 亿点；之后 Flush，
对 100 个 ID 做三次联合范围查询，每个 ID 查询 100000 个时间戳（预期每次命中 1000 万点）。程序输出
`initial_seconds`、`initial_points_per_second`、`peak_one_second_points_per_second`、
`peak_batch_points_per_second`、`growth_seconds`、`growth_points_per_second`、`total_points`、查询 p50/p95/p99、
RSS 与磁盘大小。报告时区分平均、单秒峰值和单批次瞬时速率，不能把它们混称为“每秒最高写入”。

有效结果至少应满足：进程退出码为 0、`growth_points=400000000`、`total_points=1200000000`、
`query_points=10000000`，并保留完整日志。若任一阶段报错或超时，该轮标记失败，不从部分数据推断通过。

## 5. 回传结果

请把以下内容打包交回：

- `RUN_ID`、提交号/源码 SHA-256、Linux 发行版、CPU/内存、磁盘类型与空闲空间；
- 两个版本的构建和 `ctest` 结果；
- 完整 `results/ab-$RUN_ID/` 和 `results/capacity-$RUN_ID/`；
- 运行时是否有其他负载、OOM、重启或磁盘告警。

不要只发终端截图或手抄吞吐数字；原始 JSON、CSV 和日志用于核对每个阶段是否完成及指标口径。

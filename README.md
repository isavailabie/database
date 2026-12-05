# 时序数据存储引擎

单机时序数据存储引擎，支持顺序写入、批次原子性、范围扫描、窗口聚合、过期清理和崩溃恢复。

架构、关键设计、优化与 benchmark 结果见[汇报文档](时序数据系统汇报.md)。

## 版本保留与默认配置（2026-12-06）

后续维护建议只保留当前候选引擎的一套源码，默认导入/容量批次采用 **16k**，吞吐优先时通过
`--batch-points 32000` 选择 **32k**。16k 与 32k 使用同一候选引擎，是配置选择，不需要复制两套实现。
历史实现交由 Git 保存，原始实验日志保留作对照证据。

| 配置 | 适用取舍 | 四核、三轮导入对照 |
| --- | --- | --- |
| 16k，建议默认 | 受控三轮导入的写入请求 p99 较低 | 均匀/热点吞吐中位数约 154.7/177.6 万点/s |
| 32k，可选 | 优先导入吞吐，接受三轮导入中更高的请求 p99 与热点 RSS | 吞吐中位数约提高 1.7%/6.4%；均匀结果存在波动重叠 |

当前工作区仍保留根目录基线与 `experiments/aggressive-candidate/` 候选快照，**源码目录尚未合并或删除**。
本次仅记录维护决策。下面根目录构建命令仍构建基线；运行候选版可使用：

```bash
cmake -S experiments/aggressive-candidate -B build/candidate -DCMAKE_BUILD_TYPE=Release
cmake --build build/candidate --parallel 4
# 明确选择推荐的 16k 导入配置；吞吐优先时将 16000 改为 32000。
./build/candidate/tsdb_bench 100000000 --series 10000 --batch-points 16000 --path /path/to/new-db
```

候选导入/容量驱动默认 16k，但 runner 或验收脚本会显式覆盖批次；mixed 固定为 100 点/批。
2026-12-06 已分别完成 **16k 和 32k** 的完整候选验收，原始日志与结论各自保留。

### 16k 与 32k 验收结论分别保留

| 验收项目 | 16k，推荐默认 | 32k，吞吐选项 |
| --- | --- | --- |
| 一亿点，均匀/热点各一小时、4 写 16 读、并发清理 | 通过；每种清理 60 次、错误 0 | 通过；每种清理 60 次、错误 0 |
| 长期库独立值、时间戳与批次校验 | 328,704,820 点通过 | 329,290,020 点通过 |
| 一亿点非空 WAL 异常恢复 Open，均匀/热点 | 14.18 / 13.27 s | 14.28 / 13.46 s |
| 十二亿点、两小时增长、独立全量值校验 | 数据通过 | 数据通过 |
| 100 次预热后联合查询经验 p50/p95/p99 | 1.564 / 1.570 / 1.574 s | 1.576 / 1.591 / 1.621 s |
| 十二亿点新进程 Open | 196.95 s | 193.98 s |
| 十二亿点只读复核完整峰值 RSS | 513.38 MiB，超过 512 MiB | 515.32 MiB，超过 512 MiB |
| 十二亿点写入峰值 RSS | OS 完整峰值 536.68 MiB，超限 | Close 前已观测 542.29 MiB，超限；为完整峰值下界 |

两种配置的一亿点阶段 RSS 均通过 512 MiB 门槛；十二亿点均未通过该内存门槛。
容量 Open 超过 60 秒单独报告，课程 60 秒恢复门槛的测试规模是一亿点。
查询每次返回一千万点，分位数仅描述全量校验预热后的 100 次样本。
原基线与候选的服务器回归均 9/9，每版覆盖 77 个功能用例和 230 次故障注入；16k 候选预检另行重跑通过。

完整负载各一轮，不足以证明两种配置谁稳定更快。此前三轮热点导入中 16k 的 RSS 中位数较低，
但本轮单次热点导入/混合 RSS 更高，不能声称 16k 总是省内存。物理 SSD 型号仍未独立确认。
两种批次共享候选引擎，保留两种结论不需要复制源码；当前源码目录尚未合并。

详见[汇报第 8.2 节](时序数据系统汇报.md#82-16k-与-32k-分别验收结论2026-12-06)、
[实验记录](experiments/aggressive-candidate/EXPERIMENT.md)、
[16k 审计汇总](experiments/server-results/20261206/course-16k-4cpu-20261206/verified-summary.json)与
[32k 审计汇总](experiments/server-results/20261205/course-final-4cpu-20261205/verified-summary.json)。

## 环境要求

- CMake 3.16 或更高版本
- 支持 C++20 的 C++ 编译器
- Python 3.9 或更高版本（运行 Python benchmark 测试与 runner 时需要）
- Linux 或 WSL2（完整验收依赖 taskset、/proc 和 GNU /usr/bin/time）

## 构建

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --parallel 4
```

未指定构建类型时项目默认使用 Release。性能测试应使用 Release 构建。

## 运行测试

运行完整测试套件：

```bash
ctest --test-dir build --output-on-failure
```

运行 C++ 功能测试或按名称筛选单项：

```bash
./build/tsdb_tests
./build/tsdb_tests compaction
```

`tsdb_tests` 参数支持测试名称子串或测试序号。崩溃恢复、故障注入和 benchmark smoke tests 由 CTest 一并运行。

## 运行 Benchmark

使用 runner 执行快速验证档：

```bash
python3 benchmark/runner.py \
  --source "$PWD" \
  --output "$PWD/build/benchmark-quick" \
  --profile quick
```

运行完整档（100M 点、持续混合负载约 60 分钟，整个流程会更久）：

```bash
python3 benchmark/runner.py \
  --source "$PWD" \
  --output "$PWD/build/benchmark-full" \
  --profile full
```

默认 `full` 不主动执行过期清理；包含并发清理的完整验收请按 [`benchmark/README.md`](benchmark/README.md) 使用 `scripts/course_acceptance.py`，该脚本支持 `--batch-points 16000/32000`，缺省 32000。

每次运行请使用新的输出目录；runner 不覆盖已有结果。可用 `--cases` 选择场景、`--points` 和 `--seconds` 调整规模及时长。完整参数和诊断 benchmark 见 [`benchmark/README.md`](benchmark/README.md)。

主要输出：

- `summary.json`：运行状态、配置与各场景结果
- `metrics.csv`：吞吐、延迟分位数、内存、磁盘及 WAL 指标
- 场景目录中的 `run.log`：单次运行原始输出
- 混合场景的 `samples.csv`：运行期间资源采样

只有正确性校验通过的场景结果才可用于性能比较；报告 benchmark 结果时请注明运行环境和 profile。

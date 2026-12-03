# 时序数据存储引擎

单机时序数据存储引擎，支持顺序写入、批次原子性、范围扫描、窗口聚合、过期清理和崩溃恢复。

架构、关键设计、优化与 benchmark 结果见[汇报文档](时序数据系统汇报.md)。

## 环境要求

- CMake 3.16 或更高版本
- 支持 C++20 的 C++ 编译器
- Python 3（运行 Python benchmark 测试与 runner 时需要）
- Linux 或 WSL2（运行完整 benchmark 推荐）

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

每次运行请使用新的输出目录；runner 不覆盖已有结果。可用 `--cases` 选择场景、`--points` 和 `--seconds` 调整规模及时长。完整参数和诊断 benchmark 见 [`benchmark/README.md`](benchmark/README.md)。

主要输出：

- `summary.json`：运行状态、配置与各场景结果
- `metrics.csv`：吞吐、延迟分位数、内存、磁盘及 WAL 指标
- 场景目录中的 `run.log`：单次运行原始输出
- 混合场景的 `samples.csv`：运行期间资源采样

只有正确性校验通过的场景结果才可用于性能比较；报告 benchmark 结果时请注明运行环境和 profile。

# Benchmark 与验收

根目录为当前维护实现。`benchmark/runner.py` 提供 smoke、quick、standard、full 场景；它们不等同于全部课程/容量验收。每轮必须新建输出目录，不覆盖原始记录。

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

runner 的默认 full 不主动过期，不能单独证明并发清理通过。完整一亿点课程阶段用 `scripts/course_acceptance.py`，参数以 `--help` 为准，支持显式 `--batch-points 16000/32000/100000`，脚本缺省 32k。独立 `tsdb_bench` 和容量驱动缺省 16k。混合服务固定约 100 点/请求，不随导入参数改变。

## 两种 Flush 配置

`TSDB_DEFAULT_UNLOCKED_FLUSH=OFF` 为库的默认服务配置。导入、容量及公平 bulk 驱动显式开启锁外构建；mixed 驱动显式关闭。两种配置共用一份引擎。测试另一种默认值须使用独立构建目录：

```bash
cmake -S . -B build-unlocked -DCMAKE_BUILD_TYPE=Release -DTSDB_DEFAULT_UNLOCKED_FLUSH=ON
cmake --build build-unlocked --parallel 4
ctest --test-dir build-unlocked --output-on-failure
```

## 容量与公平导入口径

```bash
./build/tsdb_capacity_bench 800000000 400000000 7200 /path/to/fresh-capacity-db \
  --series 10000 --query-ids 100 --query-range 100000 \
  --query-repeats 100 --batch-points 16000
```

每个批大小分别新建库，800M 初始导入后，在 7200 s 内追加 400M。限速增长的平均速率不是最大吞吐；容量初始 `initial_seconds` 不包含最终 drain。

## 正确性和资源门槛

完整验收覆盖均匀/热点一亿点、各一小时 4 写 16 读并发清理、独立逐值模型、异常退出和恢复，以及十二亿点全值和 100 次千万点查询。课程恢复 60 s 门槛对应一亿点，不能与十二亿点 Open 混淆。CPU 固定四个逻辑 CPU、共享主机；512 MiB 按完整 OS 进程峰值 RSS 判定，不是 cgroup 限制，不含页缓存。

## 官方正确性入口

在 Linux 上检出[官方 benchmark](https://github.com/iamrainyday/tsdb-benchmark)，从本项目运行：

```bash
scripts/official_correctness.sh /path/to/tsdb-benchmark /path/to/fresh-result
```

以 standard 全套报告作为功能验收依据，项目内 CTest 保留作回归。最新一次官方 standard 21/21、CTest 13/13 的结果见[根 README](../README.md)和[2026-12-28 结果](../experiments/server-results/20261228/compact-1p2b-4cpu-20261228/README.md)。

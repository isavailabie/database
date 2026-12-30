# 时序数据存储引擎

单机 C++20 时序引擎，支持原子批次写入、范围扫描、五种窗口聚合、过期清理、并发读取和崩溃恢复。数据模型与课程要求见[时序数据库课程项目要求](时序数据库课程项目要求.md)，架构设计见[分片设计](doc/sharding.md)和[WAL 与分片](doc/sharded-wal.md)。

## 最新验收结果（2026-12-28）

以下结果来自最新提交 `b704230`，对应源码 `884d588`（紧凑页索引版本），CPU 固定 0–3，1 万序列，批大小 32000。完整原始输出与机器可读结果见 [2026-12-28 结果目录](experiments/server-results/20261228/compact-1p2b-4cpu-20261228/README.md)。

| 项目 | 结果 |
| --- | --- |
| 验证点数 | 1,200,000,000（12 亿） |
| 容量峰值 RSS（bench / audit） | 313.3 MiB / 161.9 MiB |
| 查询 p50（bench / audit） | 1.137885 s / 1.112798 s |
| 查询 p95（bench / audit） | 1.140893 s / 1.114855 s |
| 查询 p99（bench / audit） | 1.141611 s / 1.116101 s |
| 容量墙钟时间（bench / audit） | 2:06:50 / 3:01.42 |
| 数据库占用 | 18,575,842,340 字节 |

容量基准先导入 8 亿点（296.93 s），随后在 7200 s 内追加 4 亿点；审计逐值复核全部 12 亿点。同一源码树的正确性：项目 CTest 13/13，官方 standard 21/21（37.038 s）。

注意：该容量库放在 `/tmp`（tmpfs），可作为内存/容量结果，但不是本地 SSD 容量验收；写入吞吐和初始导入耗时与磁盘运行不可直接比较。本套件未运行容量 checksum 专项审计，常规容量审计已逐值验证全部 12 亿点。

## 构建和测试

需要 CMake 3.16+、C++20 编译器、Python 3.9+。完整服务器验收需要 Linux、taskset、GNU time 和 `/proc`。

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --parallel 4
ctest --test-dir build --output-on-failure
```

默认 `TSDB_DEFAULT_UNLOCKED_FLUSH=OFF`；`tsdb_bench`、容量和公平导入驱动显式选择锁外 Flush，`tsdb_mixed_bench` 显式选择持锁 Flush。测试锁外默认配置时另建目录并设置 `-DTSDB_DEFAULT_UNLOCKED_FLUSH=ON`。

```bash
# 三种参数共用同一实现；每次使用不存在的新数据库目录。
./build/tsdb_bench 100000000 --series 10000 --batch-points 16000 --path /path/to/fresh-db
# 将批次改为 32000 或 100000；混合服务测试仍固定约 100 点/请求。
python3 benchmark/runner.py --source "$PWD" --output "$PWD/build/benchmark-quick" --profile quick
```

容量与验收口径见 [benchmark 说明](benchmark/README.md)。

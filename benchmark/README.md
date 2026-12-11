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

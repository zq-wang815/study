# Apache Doris 高频面试题整理

> 涵盖存储引擎、查询优化、数据模型、分区分桶、索引、导入导出、高可用、Compaction、物化视图、Flink CDC 集成等核心考点。

---

## 一、基础概念

### 1. Doris 的数据模型有哪些？分别适用于什么场景？

**答：**

Doris 提供三种数据模型：

| 模型 | 特点 | 适用场景 |
|------|------|---------|
| **Duplicate** | 无主键，追加写入，不做聚合去重 | 日志存储、明细数据、时序数据 |
| **Aggregate** | 写入时按 Key 预聚合（SUM/REPLACE/MAX/MIN 等） | 报表聚合、指标统计 |
| **Unique** | 按主键唯一，新数据覆盖旧数据 | CDC 同步、有更新需求的维表 |

**追问：Unique Key 的两种实现方式有什么区别？**

- **Merge-On-Read（默认）**：写入时追加，查询时合并多版本。写入快，查询慢（合并开销）。适合写多读少。
- **Merge-On-Write**：写入时查重后覆盖。写入稍慢，查询快（只有一个版本）。适合读多写少或读写均衡。Doris 2.0+ 推荐开启。

```sql
PROPERTIES ("enable_unique_key_merge_on_write" = "true");
```

---

### 2. Doris 的前缀索引是什么？如何设计？

**答：**

Doris 在底层存储中按 Key 列排序，自动生成稀疏索引。查询时根据 WHERE 条件匹配**最左前缀**来快速定位数据 Block。

**设计原则：**
1. **区分度最高的列放在最前面**（如 user_id > event_type > dt）
2. **WHERE 条件中经常出现的等值查询列往前放**
3. **范围查询列放在最后**（前缀索引只能命中范围列之前的列）
4. **KEY 列不宜过长**（影响排序效率和存储空间）

经典误区：`KEY(dt, app, user_id)`，查询 `WHERE user_id = 123` 不命中前缀索引（因为跳过了 app）。修正为 `KEY(user_id, dt, app)`。

**追问：前缀索引 vs BloomFilter 的区别？**
- 前缀索引：免费，按 Key 列排序生成，受"最左前缀"限制
- BloomFilter：额外空间换时间，对高基数等值过滤效果好，不受前缀顺序限制

---

### 3. Doris 的分区（Partition）和分桶（Bucket/Tablet）有什么区别？

**答：**

| 维度 | 分区（Partition） | 分桶（Bucket/Tablet） |
|------|------------------|----------------------|
| **作用** | 逻辑上裁切数据，便于按时间等维度管理 | 物理上分布数据，决定并行度 |
| **数量** | 几十到几千个 | 单分区内 Bucket 数，通常 16-128 |
| **数据划分方式** | RANGE / LIST | HASH |
| **管理操作** | DROP / ADD / REPLACE | 不支持单 Tablet 操作 |
| **对查询影响** | 分区裁剪，跳过不需要的分区 | 决定扫描并行度 |

**设计建议：**
- 按时间字段做 RANGE 分区（天/月），便于数据生命周期管理
- 按高基数列做 HASH 分桶（如 user_id），数据均匀 + Colocate Join 可能
- Bucket 数建议：单 Tablet 1-10GB，预估数据量 / 目标 Tablet 大小 = Bucket 数

**追问：分桶个数具体怎么确定？**

分桶数的核心公式：

```
分桶数 = 单分区预估数据量 / 目标单 Tablet 大小（1GB ~ 10GB）
```

**第一步：估算单分区数据量** — 单分区行数 × 单行大小。单行大小可通过导入数据后 `SHOW TABLET FROM table_name` 查看 `DataSize / RowCount` 估算。

**第二步：落入合理范围：**

| 表类型 | 推荐单 Tablet 大小 | 推荐 Bucket 数 |
|--------|-------------------|---------------|
| 维表（几百MB~几GB） | 100MB ~ 500MB | 4~16 |
| 普通事实表（几十GB/天） | 1GB ~ 5GB | 16~64 |
| 大事实表（几百GB/天） | 5GB ~ 10GB | 64~128 |

**第三步：结合集群 BE 数量修正** — Bucket 数是 BE 数量的整数倍可以保证数据均匀分布。单 BE 建议不超过 2000~5000 个 Tablet。Bucket 太少（<8）并行度不够，太多（>128）元数据开销大、Compaction 压力大。

**举例：**

```
【日志明细表，天分区，每天 50GB】
  → 50GB / 5GB = 10 → 取 16（6 个 BE，每 BE 约 3 个 Tablet）

【用户维表，300MB，不分区】
  → 300MB / 100MB = 3 → 取 8（保证基本并行度）

【超大订单表，天分区，每天 500GB】
  → 500GB / 5GB = 100 → 取 128（给增长留余量）

【Colocate Join 场景】
  → 所有关联表必须用相同的 Bucket 数，以最大的表为基准确定
```

**一句话总结**：先按数据量和 1-10GB/TB 算基数，再对齐到 BE 数量的倍数，最小不低于 8，最大不超过 128。Colocate 关联的表用同一个值。Doris 2.0+ 拿不准时可以 `DISTRIBUTED BY HASH(key) BUCKETS AUTO` 让系统自动分配。

---

### 4. Doris 的 Tablet 是什么？为什么说 Tablet 是 Doris 的最小物理存储单元？

**答：**

Tablet 是 Doris 中数据物理存储的最小单元。一个表按分区 + 分桶规则被划分为多个 Tablet：

```
Table → Partitions → Buckets → Tablets
                           ↘ Replicas（每个 Tablet 的副本）
```

每个 Tablet 包含多个 Rowset（数据文件）+ 一个 Delete Bitmap（标记删除）。Tablet 是 Compaction、副本同步、负载均衡的基本粒度。

**关键参数：**
- 建议单 Tablet 1-10GB
- 单 BE 建议不超过 2000-5000 个 Tablet

**追问：Tablet 和查询效率之间有什么关系？**

关系很直接：**Tablet 数量决定并行度，Tablet 大小决定每次扫描的效率。**

**1. 并行度**

一个 Tablet 对应一个扫描线程。Bucket 数 = 单分区内 Tablet 数。

```
【过少】64GB 的表只分 4 个 Bucket
  → 4 个 Tablet，每个 16GB
  → 查询只有 4 路并行，哪怕 10 个 BE、160 核也只有 4 个线程干活

【合适】64GB 的表分 64 个 Bucket
  → 64 个 Tablet，每个 1GB
  → 每个 BE 约 10 个 Tablet，并行度充足

【过多】64GB 的表分 2048 个 Bucket
  → 2048 个 Tablet，每个 32MB
  → 查询打开 2048 个 Segment 文件，线程调度开销超过扫描开销
  → 元数据膨胀，FE 压力大
```

**2. Tablet 大小对 IO 的影响**

| 单 Tablet 大小 | 效果 |
|---------------|------|
| < 100MB | 碎片化严重，文件打开/关闭开销大，随机 IO 占比高 |
| 100MB ~ 1GB | 偏小但可接受，适合维表或高频过滤小表 |
| **1GB ~ 10GB** | **最佳区间，顺序 IO 高效，并行度合理** |
| > 10GB | 单 Tablet 扫描耗时过长，Compaction 压力大 |

**3. 木桶效应（最关键）**

Doris 必须等所有 Tablet 扫描完才能聚合，所以查询耗时取决于最慢的 Tablet：

```
查询总耗时 = max(所有 Tablet 扫描耗时) + 聚合耗时
              ↑ 木桶最短的板
```

63 个 Tablet 各 100ms，1 个 5s，查询延迟就是 5s。所以 Tablet 大小不均（数据倾斜）比总量问题更致命。

**总结：**

| 维度 | 最佳实践 |
|------|---------|
| 大小 | 单 Tablet 1GB ~ 10GB |
| 数量 | Bucket = BE 数的整数倍，8 ~ 128 |
| 均衡 | 最大 Tablet / 平均 Tablet < 2 |
| 单 BE 上限 | 不超过 2000 ~ 5000 个 Tablet |

---

### 5. Doris 的 BE 和 FE 分别负责什么？

**答：**

| 角色 | 职责 | 角色类型 |
|------|------|---------|
| **FE (Frontend)** | 元数据管理、查询解析/优化/调度、客户端连接 | Master + Follower + Observer |
| **BE (Backend)** | 数据存储、查询执行、Compaction、导入写入 | 对等节点，无状态（数据有状态） |

**FE 角色：**
- **Master**：唯一，负责元数据写入、任务调度
- **Follower**：参与选举，可读元数据
- **Observer**：纯只读，不参与选举，用于扩展读能力

**追问：FE 挂了怎么办？**
- Master 挂了 → Follower 自动选举新 Master（基于 BDBJE 的类 Paxos 协议）
- 至少需要 3 个 Follower（含 Master）才能容错 1 个节点故障

---

## 二、查询与性能优化

### 6. Doris 有哪些 Join 策略？分别什么情况下触发？

**答：**

| Join 策略 | 触发条件 | 性能 |
|----------|---------|------|
| **Colocate Join** | 两表在同一 Colocate Group，且分桶键 = Join 键 | 最优，本地 Join 无网络传输 |
| **Bucket Shuffle Join** | Join 键 = 分桶键，但不在同 Group，按 Bucket 做局部 Shuffle | 较好 |
| **Broadcast Join** | 右表行数 < `broadcast_row_count_limit`（默认 1500 万）且大小 < `broadcast_size_limit`（默认 10MB） | 适合小表广播 |
| **Shuffle Join** | 以上都不满足，两表全量按 Join 键重新 HASH 分布 | 最差，大量网络 IO |

**调优 SQL：**
```sql
SET broadcast_row_count_limit = 5000000;   -- 调小阈值
SET enable_broadcast_join = false;          -- 强制不走 Broadcast
-- 使用 Hint 指定
SELECT /*+ SHUFFLE_JOIN(a b) */ ...;
SELECT /*+ BROADCAST_JOIN(a b) */ ...;
```

---

### 7. Runtime Filter 是什么？它是怎么加速 Join 查询的？

**答：**

Runtime Filter 是 Doris 在 Join 查询运行时动态生成的过滤条件。原理：

```
Probe 端（左表）扫描 → 构建过滤条件（BloomFilter/MinMax/InList）
  → 推送到 Build 端（右表）→ Build 端扫描时提前过滤 → 减少参与 HASH JOIN 的数据量
```

**类型：**
- `IN` / `BLOOM_FILTER` / `MIN_MAX` / `IN_OR_BLOOM_FILTER`

**调优：**
```sql
SET runtime_filter_type = 'IN_OR_BLOOM_FILTER';  -- 默认推荐
SET runtime_filter_wait_time_ms = 1000;           -- 等待 Runtime Filter 构建时间
SET runtime_filter_max_size = 16777216;           -- 16MB，超过则放弃
```

**追问：什么情况下 Runtime Filter 不生效？**
- 右表数据量太大，超时未构建完成
- Join 键没有过滤效果（如直接关联 1:1）
- 集群规模大，网络传输开销 > 过滤收益

---

### 8. Doris 的物化视图（Materialized View）和 Rollup 有什么区别？

**答：**

| 维度 | 同步物化视图（Rollup） | 异步物化视图（2.0+） |
|------|----------------------|---------------------|
| **刷新方式** | 同步，基表写入即更新 | 异步，定时刷新 |
| **数据延迟** | 0 | 取决于刷新间隔（秒→小时级） |
| **支持范围** | 单表聚合 | 多表 Join + 聚合 |
| **灵活性** | 低 | 高 |
| **对写入影响** | 同步更新，写入有开销 | 不阻塞写入 |

```sql
-- 同步物化视图
CREATE MATERIALIZED VIEW mv_sync AS
SELECT user_id, SUM(amount) FROM orders GROUP BY user_id;

-- 异步物化视图
CREATE MATERIALIZED VIEW mv_async
REFRESH ASYNC EVERY(INTERVAL 5 MINUTE)
AS SELECT a.*, b.name FROM orders a JOIN user b ON a.user_id = b.user_id;
```

**追问：异步物化视图的匹配规则？**
- 查询 SQL 需要"包含"物化视图的 SQL 才能命中（或可通过透明改写匹配）
- Doris 2.0+ 支持基于 SPJG（Select-Project-Join-GroupBy）模式的透明改写

---

### 9. 如何分析一条慢 SQL？

**答：**

完整分析流程：

**第一步：开启 Profile 并执行 SQL**

```sql
SET enable_profile = true;
SELECT ...;  -- 执行你的慢 SQL，记下返回结果中的 query_id
```

> **注意**：Doris 2.x 中 `SHOW QUERY PROFILE '/'` 已废弃，不能用它获取上一条查询的 Profile，必须用具体的 query_id。

**第二步：获取 query_id（如果没记住）**

```sql
-- 方式A：查正在运行的查询
SHOW PROCESSLIST;

-- 方式B：查最近完成的查询
SELECT query_id, query_start_time, query_time_ms, stmt
FROM information_schema.processlist
ORDER BY query_start_time DESC LIMIT 5;

-- 方式C：查 audit 日志（最可靠，包含历史和失败查询）
SELECT query_id, state, query_time, stmt
FROM __internal_schema.audit_log
ORDER BY query_start_time DESC LIMIT 10;
```

**第三步：获取 Profile**

```sql
-- 命令行方式
SHOW QUERY PROFILE "/e0c2d68a3f8b4d5e-a1b2c3d4e5f67890";

-- 或者直接在浏览器打开 FE 的 Web UI（更直观）
-- http://fe_host:8030/QueryProfile/{query_id}
```

**第四步：从 Profile 中定位瓶颈**

按从上到下的执行顺序逐层分析每个算子耗时和行数，重点关注：

| Profile 环节 | 正常 | 异常信号 |
|-------------|------|---------|
| **OLAP_SCAN** | 扫描行数 ≈ 结果行数（索引生效） | 扫描千万行只出几百行（索引失效/没命中前缀） |
| **SegmentReadTime** | 占总耗时 10-30% | > 50%，磁盘 IO 瓶颈 |
| **AGGREGATE (Hash)** | 聚合后行数明显收敛 | 聚合前行数大、聚合后依然大（分组键基数过高） |
| **HASH_JOIN (Probe)** | Probe 阶段行数不膨胀 | Join 后行数爆发式增长（笛卡尔积） |
| **EXCHANGE_SINK/SOURCE** | 传输数据量小 | Shuffle 几个 GB（Join 键倾斜或 Join 策略不佳） |
| **ANALYTIC** | 适用数据量小 | 大表全量开窗，耗时秒级变分钟 |

**核心思路：先看哪个算子行数暴增，再看哪个算子耗时最长，最后看是否有网络 Shuffle 异常。**

**第五步：辅助排查**

```sql
-- 查看执行计划
EXPLAIN VERBOSE SELECT ...;              -- 看 CBO 选择的 Join 策略和顺序
EXPLAIN GRAPH SELECT ...;                -- 图形化看算子连接关系

-- 检查统计信息是否准确（CBO 决策的基础）
SHOW TABLE STATS table_name;
-- 如果不准，重新收集
ANALYZE TABLE table_name;

-- 检查是否命中分区裁剪和索引
-- 在 EXPLAIN 中看是否有 partition=xxx 和 indexes 信息
```

**常见慢 SQL 根因速查：**

```
Profile 特征 → 根因 → 解法
────────────────────────────────────────
扫描行数 >> 结果行数     → 索引失效         → 调前缀索引/BloomFilter
中间结果行数暴涨          → Join 顺序不对    → 更新统计信息/Leading Hint
单 Tablet 扫描特别慢      → 数据倾斜         → 换分桶键/增大 Bucket
聚合后行数依然很大        → 分组键基数过高   → 看是否业务预期/加过滤
Shuffle 数据量几个 GB     → 走了 Shuffle Join → Colocate/Broadcast/Bucket Shuffle
Compaction 期间查询慢     → 版本数过多       → 降低导入频率/加速 Compaction
```

---

### 10. 如何解决 Doris 的数据倾斜问题？

**答：**

数据倾斜就是部分节点/Tablet 数据量远超其他，导致"木桶效应"——慢节点拖累整体。

**排查：**
```sql
SHOW TABLET FROM table_name;  -- 对比各 Tablet 的 DataSize
SHOW DATA SKEW FROM table_name;  -- 2.1+
```

**解决：**
1. **更换分桶键**：选择分布均匀的高基数列（如用户 ID 而非性别）
2. **组合分桶**：`DISTRIBUTED BY HASH(user_id, event_type)`
3. **增大 Bucket 数**：让每个 Bucket 更小，更容易均匀分布
4. **对热点值特殊处理**：写入前在业务层打散热点 Key

---

## 三、数据导入

### 11. Doris 有哪些数据导入方式？各自的适用场景？

**答：**

| 导入方式 | 适用场景 | 吞吐量 | 延迟 |
|---------|---------|--------|------|
| **Stream Load** | 实时小批量写入，HTTP 协议 | 中 | 秒级 |
| **Broker Load** | 批量导入，从 HDFS/S3 等读取 | 高 | 分钟级 |
| **Routine Load** | 从 Kafka 持续消费 | 中高 | 秒级 |
| **Insert Into** | 从其他表/Doris 内部 Select | 取决于数据量 | 分钟级 |
| **Flink Connector** | Flink 流处理结果写入 | 中高 | 秒级 |
| **Spark Connector** | Spark 批处理结果写入 | 高 | 分钟级 |
| **Binlog Load** | 直接从 MySQL Binlog 同步（2.0+） | 中 | 秒级 |

**选型逻辑：**
```
实时写入 → Stream Load / Routine Load / Flink Connector
批量导入 → Broker Load / Insert Into
CDC 同步 → Flink CDC + Flink Connector / Binlog Load
```

---

### 12. Routine Load 的工作原理是什么？如何保证 Exactly-Once？

**答：**

Routine Load 是 Doris 内置的 Kafka 消费任务：
1. FE 分配 Kafka Partition 到不同 BE
2. BE 定期从 Kafka 拉取数据，攒批后写入 Tablet
3. 提交 Kafka Offset（默认写入后提交，At-Least-Once）

**保证 Exactly-Once 需要在 Flink 侧配合：**
```properties
# Flink Doris Connector
'sink.enable-2pc' = 'true'  # 开启两阶段提交
# 工作原理：Flink Checkpoint 成功 → Doris 事务 Commit
#          Flink Checkpoint 失败 → Doris 事务 Abort
# 保证端到端 Exactly-Once
```

**追问：Routine Load 的重要参数？**
```sql
SHOW ROUTINE LOAD FOR job_name\G
-- desired_concurrent_number: 并发消费数
-- max_batch_rows: 单批次最大行数
-- max_batch_interval: 单批次等待间隔
-- max_error_number: 容忍错误数（默认 0）
```

---

### 13. Stream Load 写入慢怎么排查？

**答：**

排查路径：
```
Stream Load 慢
  ├─ 网络慢？ → curl 测试网络延迟
  ├─ FE 事务提交慢？ → 查看 FE txn 队列长度
  ├─ BE 写入慢？ → 查看 BE IO util + Compaction 状态
  ├─ 版本数高？ → 版本数 > 1000 影响写入速度
  └─ 单批次太小？ → 增大攒批，减少事务数
```

**优化：**
- 增大 `max_batch_rows`、`max_batch_size`
- 开启 Group Commit（Doris 2.1+）
- 减小导入频率，增大单批次数据量
- 开启 Merge-On-Write（Unique Key 模型）

---

## 四、存储与 Compaction

### 14. Doris 的 Compaction 机制是怎样的？

**答：**

Doris 使用 LSM-Tree 类存储结构，写入以 Rowset 追加。Compaction 合并小的 Rowset 为大的 Rowset，减少文件数、清理删除标记。

**两种 Compaction：**
| 类型 | 触发条件 | 作用 |
|------|---------|------|
| **Cumulative Compaction** | Rowset 数量 ≥ `cumulative_compaction_num_threshold` | 合并多个小 Rowset 为一个大 Rowset |
| **Base Compaction** | Cumulative Rowset 数量 ≥ `base_compaction_num_cumulative_deltas` | 将 Cumulative 结果和 Base 版本合并 |

**关键参数：**
```properties
# be.conf
cumulative_compaction_num_singleton_disk_size_threshold = 5
max_cumulative_compaction_num_singleton_disk = 10
max_base_compaction_num_singleton_disk = 2
base_compaction_num_cumulative_deltas = 5
```

**追问：版本数爆炸怎么办？**
- 降低导入频率
- 增大 Compaction 并发
- `ADMIN COMPACT TABLE table_name` 强制触发

---

### 15. Doris 的 Delete 是怎么实现的？为什么大批量 Delete 很慢？

**答：**

Doris 不直接物理删除数据，而是通过 **Delete Bitmap** 标记删除。查询时通过 Bitmap 过滤标记为删除的行。真正的物理删除在 Compaction 时完成。

**为什么慢：**
- 大量 Delete 产生大量 Delete Bitmap，增加查询合并开销
- 标记操作需要遍历所有匹配的 Tablet

**替代方案（按优先级）：**
1. 按分区 DROP → 元数据操作，秒级完成
2. 新建表导入需要的数据 → 重建而非删除
3. 分批 DELETE + LIMIT → 减少单次事务压力
4. 加标记字段（is_deleted）→ 避免 Doris Delete 开销

---

### 16. Doris 支持哪些索引类型？各有什么作用？

**答：**

| 索引类型 | 说明 | 适用场景 |
|---------|------|---------|
| **前缀索引** | 自动生成，按 Key 列排序的稀疏索引 | 所有表的默认索引 |
| **BloomFilter** | 高基数列的等值过滤 | WHERE user_id = xxx |
| **NGram BloomFilter** | 文本列的子串匹配，按 N-Gram 切分 | WHERE name LIKE '%keyword%' |
| **Bitmap 索引** | 低基数列的等值过滤 | WHERE gender = 'M' |
| **倒排索引（2.0+）** | 支持等值、范围、全文检索 | 通用场景，比 BloomFilter 更全能 |

```sql
-- BloomFilter
ALTER TABLE t SET ("bloom_filter_columns" = "user_id, device_id");

-- NGram BloomFilter
ALTER TABLE t SET ("bloom_filter_columns" = "title",
                   "bloom_filter_columns_for_ngram" = "title:4:6");

-- 倒排索引
CREATE INDEX idx_col ON t(col) USING INVERTED;
```

---

## 五、高可用与运维

### 17. Doris 如何保证高可用？

**答：**

**FE 高可用：**
- 基于 BDBJE（类 Paxos）的多 FE 选举机制
- 3 节点可容忍 1 节点故障，5 节点可容忍 2 节点故障
- Observer FE 提供只读扩展，不参与选举

**BE 高可用：**
- Tablet 多副本（默认 3 副本）
- BE 宕机后，FE 自动调度副本迁移
- 查询自动路由到健康副本

**数据可靠性：**
- Tablet 副本分布在不同的 BE 上
- `replication_num` 控制副本数
- 写入时多副本同步写入（可配置 WAL 机制）

---

### 18. Doris 集群扩容 BE 节点，数据会自动均衡吗？

**答：**

**不会全自动。** 新增 BE 后：
- 新创建的 Tablet 会倾向于分配到新 BE（磁盘使用率低的节点优先）
- 已有的 Tablet 不会自动迁移到新 BE

**手动均衡：**
```sql
-- 查看 BE 数据分布
SHOW PROC '/backends';

-- 如果需要均衡历史数据，可以 Decommission 某个老 BE 再重新加入
-- 这会触发 Tablet 迁移（谨慎操作）
ALTER SYSTEM DECOMMISSION BACKEND "be_old:9050";
-- 迁移完成后
ALTER SYSTEM DROP BACKEND "be_old:9050";
ALTER SYSTEM ADD BACKEND "be_old:9050";
```

Doris 2.1+ 提供了更好的自动均衡机制。

---

### 19. 如何监控 Doris 集群的健康状态？

**答：**

**关键监控指标：**

| 类别 | 指标 | 告警阈值 |
|------|------|---------|
| **FE** | JVM Heap Usage | > 80% |
| **FE** | 当前连接数 | > 80% max |
| **BE** | 内存使用率 | > 90% |
| **BE** | 磁盘使用率 | > 85% |
| **BE** | Tablet 版本数 | > 2000 |
| **查询** | P99 延迟 | > 5s |
| **查询** | 失败率 | > 1% |
| **Compaction** | 积压分数 | > 100 |

**常用 SQL 监控：**
```sql
-- 查看 FE 节点
SHOW PROC '/frontends';

-- 查看 BE 节点
SHOW PROC '/backends';

-- 查看正在运行的查询
SHOW PROC '/current_queries';

-- 查看 Compaction 状态
SHOW PROC '/compaction';

-- 查看 Routine Load 状态
SHOW ROUTINE LOAD FOR job_name\G;

-- 检查数据倾斜
SHOW DATA SKEW FROM table_name;
```

---

### 20. Doris 的冷热数据分层是什么？如何配置？

**答：**

冷热分层允许将不同访问频度的数据存放在不同存储介质上：

- 热数据 → 本地 SSD（高 IOPS，高成本）
- 冷数据 → HDFS/S3（低成本，低 IOPS）

```sql
-- 1. 创建远程存储资源
CREATE STORAGE RESOURCE remote_s3
PROPERTIES (
    "type" = "s3",
    "s3.endpoint" = "http://s3-endpoint",
    "s3.region" = "us-east-1",
    "s3.bucket" = "doris-cold-data",
    "s3.access_key" = "xxx",
    "s3.secret_key" = "xxx"
);

-- 2. 创建策略
CREATE STORAGE POLICY cooldown_7d
PROPERTIES (
    "storage_resource" = "remote_s3",
    "cooldown_ttl" = "604800"  -- 7 天后冷却
);

-- 3. 绑定到表
ALTER TABLE events SET ("storage_policy" = "cooldown_7d");
```

**追问：冷数据的查询性能有影响吗？**
- 有影响，冷数据扫描需要从远程存储读取，延迟比本地 SSD 高
- 适合不常访问的历史数据
- 查询时本地 SSD 上如有数据缓存，可加速

---

## 六、进阶与实战

### 21. Flink CDC 同步 MySQL 到 Doris 的完整链路和关键配置？

**答：**

```
MySQL Binlog → Flink CDC(source) → Flink(ETL/转换) → Flink Doris Connector(sink) → Doris
```

**关键配置：**

**Flink CDC Source:**
```sql
CREATE TABLE mysql_source (
    id BIGINT,
    name STRING,
    amount DECIMAL(10,2),
    PRIMARY KEY (id) NOT ENFORCED
) WITH (
    'connector' = 'mysql-cdc',
    'hostname' = 'mysql_host',
    'port' = '3306',
    'username' = 'root',
    'password' = 'xxx',
    'database-name' = 'db',
    'table-name' = 'orders',
    'server-time-zone' = 'Asia/Shanghai'
);
```

**Flink Doris Sink:**
```sql
CREATE TABLE doris_sink (
    id BIGINT,
    name STRING,
    amount DECIMAL(10,2)
) WITH (
    'connector' = 'doris',
    'fenodes' = 'fe_host:8030',
    'table.identifier' = 'db.orders',
    'username' = 'root',
    'password' = 'xxx',
    'sink.enable-2pc' = 'true',
    'sink.buffer-flush.max-rows' = '100000',
    'sink.buffer-flush.interval' = '10s'
);
```

**Doris 建表：**
```sql
CREATE TABLE orders (
    id BIGINT,
    name STRING,
    amount DECIMAL(10,2)
) UNIQUE KEY(id)
DISTRIBUTED BY HASH(id) BUCKETS 32
PROPERTIES (
    "enable_unique_key_merge_on_write" = "true"  -- CDC 场景必须开启
);
```

---

### 22. 如何设计一个基于 Doris 的实时数仓分层架构？

**答：**

```
ODS（操作数据层）
  ├── 原始日志 → Routine Load/Stream Load → Duplicate 模型，按天分区
  └── MySQL CDC  → Flink CDC → Unique 模型（MoW）

    ↓ (Flink SQL ETL / Doris Insert Into)

DWD（明细数据层）
  ├── 清洗、去重、补全字段
  └── Duplicate 模型，按天分区，保留 30 天

    ↓ (异步物化视图 / Flink SQL 聚合)

DWS（汇总数据层）
  ├── 异步物化视图：分钟/小时级别聚合
  └── Aggregate 模型，减少存储

    ↓ (物化视图 / Ad-Hoc 查询)

ADS（应用数据层）
  ├── 报表、Dashboard 直接查询
  └── 对外提供接口查询
```

---

### 23. COLOCATE JOIN 的详细原理和使用限制？

**答：**

Colocate Join 是 Doris 中性能最优的 Join 策略——让需要 Join 的表提前把相同 Key 的数据放在同一个 BE 的同一个 Bucket，Join 时纯本地计算，零网络传输。

**原理对比：**

```
Shuffle Join：                           Colocate Join：
  表A在BE1   表B在BE2                      Colocate Group "order_group"
     ↓           ↓                         
  按Key全量Shuffle到网络上                  表A BE1        表B BE1
      (大量的网络IO)                        user_id=1      user_id=1,name=A
     ↓           ↓                         user_id=2      user_id=2,name=B
  重新分布后再Join                          user_id=3      user_id=3,name=C
                                             ↑                ↑
                                             └── 同一 Bucket，直接本地 Join ──┘
```

**建表使用：**

```sql
-- 事实表
CREATE TABLE fact_orders (
    order_id BIGINT,
    user_id BIGINT,
    amount DECIMAL(20,2)
) DUPLICATE KEY(order_id, user_id)
DISTRIBUTED BY HASH(user_id) BUCKETS 64
PROPERTIES ("colocate_with" = "order_group");

-- 维度表
CREATE TABLE dim_user (
    user_id BIGINT,
    user_name VARCHAR(64),
    city VARCHAR(32)
) DUPLICATE KEY(user_id)
DISTRIBUTED BY HASH(user_id) BUCKETS 64
PROPERTIES ("colocate_with" = "order_group");
```

同一个 Group 可以有多张表，只要分桶键和 Bucket 数一致即可。Join 键必须等于分桶键（全部列，顺序也要对应）。

**限制（三个一致）：**
1. 所有表的 Bucket 数必须相同
2. 分桶键类型和数量一致
3. 副本数一致

**触发条件：**
```sql
-- 能走 Colocate Join（Join 键 = 分桶键）
SELECT * FROM fact_orders a JOIN dim_user b ON a.user_id = b.user_id;

-- 不能走（city 不是分桶键，回退到 Shuffle Join）
SELECT * FROM fact_orders a JOIN dim_user b
ON a.user_id = b.user_id AND a.city = b.city;
```

**查看是否生效：**
```sql
EXPLAIN GRAPH SELECT ...;           -- 看 Join 节点是否为 COLOCATE_JOIN
SHOW PROC '/colocation_group';      -- 查看 Group 信息，status=stable 表示正常
SHOW PROC '/colocation_group/order_group';  -- 查看某个 Group 下的表
```

**不适用场景：**
- Join 键多变，不是固定字段
- 分桶键不同但需要 Join 的表
- 频繁扩缩容的集群（节点变更触发整 Group 数据重分布）
- 表中途需要改 Bucket 数（Group 内所有表要一起改，代价大）

**运维注意：**
```sql
-- 表迁入/迁出 Group
ALTER TABLE new_table SET ("colocate_with" = "order_group");
ALTER TABLE old_table SET ("colocate_with" = "");

-- 扩容时 Group 暂时变为 unstable，Join 回退到 Shuffle
-- 重分布完成后自动恢复
```

**Join 策略性能阶梯：** Colocate Join（最快，0 网络）> Bucket Shuffle（局部 Shuffle）> Broadcast Join（复制右表）> Shuffle Join（最慢，全量重分布）

---

### 24. Doris 2.x 相比 1.x 有哪些重大改进？

**答：**

| 特性 | Doris 1.x | Doris 2.x |
|------|-----------|-----------|
| **优化器** | 旧优化器 | Nereids（CBO），Join 重排序 |
| **存储引擎** | 仅支持 LSM | Merge-On-Write |
| **物化视图** | 仅同步 | 同步 + 异步（多表 Join） |
| **冷热分层** | 不支持 | 支持 |
| **倒排索引** | 不支持 | 支持 |
| **Workload Group** | 无 | 原生资源隔离 |
| **半结构化数据** | 有限 | ARRAY/MAP/JSON/STRUCT |
| **JDBC Catalog** | 有限 | 完善的多源 Catalog 联邦查询 |
| **Auto Bucket** | 不支持 | 支持自动分桶 |
| **Compute-Storage Separation** | 无 | 支持存算分离架构 |

---

### 25. 开放性问题：从 0 到 1 搭建一个基于 Doris 的实时数仓，你会如何选型和设计？

**答：**（参考答案，开放题，展示架构思维）

**1. 技术选型：**
- 数据源：MySQL（CDC）+ App/Web 日志（Kafka）
- 采集层：Flink CDC + Filebeat/Kafka
- 实时计算：Apache Flink
- 存储引擎：Apache Doris
- 调度：DolphinScheduler / Airflow
- 监控：Prometheus + Grafana + Doris Audit

**2. 数仓分层：**
- ODS：原始数据原样入库，Doris 做短期存储（7 天）
- DWD：Flink ETL 清洗后入 Doris，按天分区
- DWS：Doris 异步物化视图聚合
- ADS：BI 工具直连查询

**3. 关键设计决策：**
- Unique Key 表开启 Merge-On-Write
- 维度表数据量小的走 Broadcast Join，大的走 Colocate Join
- 按时间分区，按用户/业务 ID HASH 分桶
- 冷热分层：7 天热数据 SSD，30 天+冷数据 S3
- Workload Group 做 ETL 和查询的资源隔离

**4. 稳定性保障：**
- 3 FE 高可用部署
- BE 多副本 + 跨机架部署
- 核心表设置合适的副本数
- 定时备份 + 监控告警
- 灰度升级：Observer → Follower → Master

---

## 附录：快速自查清单

### 表设计自查
- [ ] 数据模型选型是否正确（Duplicate / Aggregate / Unique）？
- [ ] KEY 列顺序是否符合查询模式（最左前缀）？
- [ ] 是否开了 Merge-On-Write（Unique 且有查询需求）？
- [ ] Bucket 数量是否合理（单 Tablet 1-10GB）？
- [ ] 分区策略是否合理（按时间 RANGE 分区）？
- [ ] 是否建立了需要的 BloomFilter / 倒排索引？

### 查询自查
- [ ] EXPLAIN 中的 Join 策略是否最优？
- [ ] 是否命中了分区裁剪？
- [ ] 是否命中了前缀索引？
- [ ] 统计信息是否最新（ANALYZE）？
- [ ] 是否用到了物化视图加速？

### 运维自查
- [ ] 版本数是否正常（< 1000）？
- [ ] 数据是否倾斜？
- [ ] 磁盘使用率是否 < 85%？
- [ ] BE 内存是否充足？
- [ ] Compaction 是否积压？
- [ ] Routine Load 是否有延迟和错误？

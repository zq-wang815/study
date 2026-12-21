# Doris 企业级调优完全指南

> 本文档覆盖 Apache Doris 生产环境中常见的调优场景，每个场景包含：场景描述、排查思路、解决办法。涵盖存储引擎调优、查询优化、导入优化、数据模型设计、Compaction 调优、资源隔离、FE/BE 参数调优、物化视图、Runtime Filter、Join 优化、数据倾斜、分区分桶策略等多个维度。

---

## 目录

1. [场景1：大宽表查询延迟高 — 聚合模型选型错误](#场景1大宽表查询延迟高--聚合模型选型错误)
2. [场景2：Compaction 积压导致版本数爆炸](#场景2compaction-积压导致版本数爆炸)
3. [场景3：Stream Load 导入延迟高、超时](#场景3stream-load-导入延迟高超时)
4. [场景4：数据倾斜导致 BE 节点负载不均](#场景4数据倾斜导致-be-节点负载不均)
5. [场景5：Join 查询 OOM — Broadcast Join 右表过大](#场景5join-查询-oom--broadcast-join-右表过大)
6. [场景6：高并发点查性能差 — 前缀索引设计不当](#场景6高并发点查性能差--前缀索引设计不当)
7. [场景7：大表扫描慢 — 未命中前缀索引与 BloomFilter 缺失](#场景7大表扫描慢--未命中前缀索引与-bloomfilter-缺失)
8. [场景8：AUTO PARTITION 分区膨胀导致 FE 元数据压力](#场景8auto-partition-分区膨胀导致-fe-元数据压力)
9. [场景9：Flink CDC 实时入湖延迟越来越高](#场景9flink-cdc-实时入湖延迟越来越高)
10. [场景10：日常查询和 ETL 任务互相抢占资源](#场景10日常查询和-etl-任务互相抢占资源)
11. [场景11：BE 内存不足、OOM 频繁](#场景11be-内存不足oom-频繁)
12. [场景12：导入事务频繁失败 — Label Already Exists](#场景12导入事务频繁失败--label-already-exists)
13. [场景13：大量 Routine Load 任务消费 Kafka 积压](#场景13大量-routine-load-任务消费-kafka-积压)
14. [场景14：多表 Join 顺序不合理导致中间结果膨胀](#场景14多表-join-顺序不合理导致中间结果膨胀)
15. [场景15：使用 Unique Key 模型的 Merge-On-Read IO 放大](#场景15使用-unique-key-模型的-merge-on-read-io-放大)
16. [场景16：FE 元数据内存占用过高导致 Full GC](#场景16fe-元数据内存占用过高导致-full-gc)
17. [场景17：冷热数据未分层导致存储成本飙升](#场景17冷热数据未分层导致存储成本飙升)
18. [场景18：JDBC Catalog 外表查询性能差](#场景18jdbc-catalog-外表查询性能差)
19. [场景19：数据更新/删除性能差 — 大批量 DELETE](#场景19数据更新删除性能差--大批量-delete)
20. [场景20：查询结果集过大导致传输 OOM](#场景20查询结果集过大导致传输-oom)
21. [场景21：BE 磁盘 IO 打满 — 不合理的数据存放策略](#场景21be-磁盘-io-打满--不合理的数据存放策略)
22. [场景22：Nereids 优化器产生的执行计划不优](#场景22nereids-优化器产生的执行计划不优)
23. [场景23：Doris 2.x 升级后部分 SQL 回退](#场景23doris-2x-升级后部分-sql-回退)
24. [场景24：建表时副本数过多导致写入放大](#场景24建表时副本数过多导致写入放大)
25. [场景25：物化视图异步刷新带来的数据一致性窗口](#场景25物化视图异步刷新带来的数据一致性窗口)

---

## 场景1：大宽表查询延迟高 — 聚合模型选型错误

### 场景描述

某用户行为分析平台，将埋点日志直接以 Duplicate 模型存入 Doris，表有 80+ 字段。分析师执行 `SELECT dt, event_type, COUNT(DISTINCT user_id), SUM(metric_1), AVG(metric_2) FROM events WHERE dt >= '2026-05-01' GROUP BY dt, event_type`，查询 1 周数据需要 45s。从 Profile 看，大量时间消耗在 `AGGREGATE` 节点的 Hash Table 构建上。

### 排查思路

1. **确认查询模式**：是否以聚合查询为主？是否有明细查询需求？
2. **检查数据模型**：`SHOW CREATE TABLE` 查看当前模型。
3. **分析 Profile**：`enable_profile=true` 后查看各算子耗时分布。
4. **确认导入方式**：是否支持增量聚合？数据是否按主键有天然聚合需求？
5. **字段使用频率**：哪些字段参与聚合，哪些仅做过滤条件。

### 解决办法

**方案一：切换为 Aggregate Key 模型（推荐）**

```sql
-- 原 Duplicate 模型
CREATE TABLE events_dup (
    event_time DATETIME,
    event_type VARCHAR(32),
    user_id BIGINT,
    metric_1 BIGINT SUM,
    metric_2 BIGINT SUM,
    ...
) DUPLICATE KEY(event_time, event_type, user_id)
...

-- 改为 Aggregate Key 模型（聚合查询场景）
CREATE TABLE events_agg (
    dt DATE,
    event_type VARCHAR(32),
    user_id BIGINT,
    pv BIGINT SUM DEFAULT "0",
    duration BIGINT SUM DEFAULT "0",
    ...
) AGGREGATE KEY(dt, event_type, user_id)
PARTITION BY RANGE(dt) ()
DISTRIBUTED BY HASH(user_id) BUCKETS 32;
```

**效果**：相同聚合查询从 45s 降至 3s 以内。

**关键点**：
- Aggregate Key 模型在写入时即完成预聚合，查询时无需全量 Hash 聚合
- 适用于"同 Key 多次写入 + 查询时聚合"的场景
- 如果仍需要明细查询，可新建 Duplicate 模型的兄弟表存储明细

**方案二：使用 Unique Key 模型（Merge-On-Write）**

```sql
-- 适用于需要部分列更新的场景，同时需要较好的查询性能
CREATE TABLE events_unique (
    event_id BIGINT,
    event_type VARCHAR(32),
    metric_1 BIGINT,
    status VARCHAR(16)
) UNIQUE KEY(event_id)
DISTRIBUTED BY HASH(event_id) BUCKETS 32
PROPERTIES (
    "enable_unique_key_merge_on_write" = "true"  -- 写时合并，查询性能好
);
```

> **选型口诀**：只增不删用 Duplicate，同 Key 聚合用 Aggregate，有更新需求用 Unique。Unique 优先开启 Merge-On-Write。

---

## 场景2：Compaction 积压导致版本数爆炸

### 场景描述

有一个高频导入表，每 10 秒通过 Stream Load 写入一批数据。运行 3 天后，`SHOW TABLET FROM table_name` 发现部分 Tablet 版本数超过 5000。查询时 `SEGMENT` 打开的文件句柄数过多，`_num_segments` 很大，查询延迟从 200ms 退化到 5s+。同时 `SHOW PROC '/compaction'` 显示大量 Compaction 任务处于 `PENDING` 状态。

### 排查思路

1. **检查版本数**：`SHOW TABLET FROM db.table` 查看 `VersionCount`。
2. **检查 Compaction 状态**：`SHOW PROC '/compaction'` 查看堆积情况。
3. **确认导入频率**：过高频率的小批量导入是根因。
4. **检查 BE 配置**：`compaction` 相关参数是否合理。
5. **查看 BE 磁盘 IO**：Compaction 是否受限于磁盘吞吐。

### 解决办法

**方案一：降低导入频率，增大单批次数据量**

```bash
# 将 10s 一批改为 30s ~ 60s 一批，单批数据量从几千行增大到几万行
# 对于 Flink 写入，增大 sink.buffer-flush.max-rows
```

**方案二：调整 Compaction 参数（be.conf）**

```properties
# 每个 BE 上允许的 Cumulative Compaction 并发数，默认 10
max_cumulative_compaction_num_singleton_disk = 10

# Base Compaction 并发数
max_base_compaction_num_singleton_disk = 2

# Cumulative Compaction 触发阈值：当 Rowset 数量超过此值时触发
cumulative_compaction_num_singleton_disk_size_threshold = 5

# 单次 Compaction 可合并的最大 Rowset 数量
max_cumulative_compaction_task_num_per_disk = 2

# 每轮 Compaction 的最大间隔时间（秒）
compaction_schedule_interval_seconds = 30

# Base Compaction 触发条件：Segment 文件数阈值
base_compaction_num_cumulative_deltas = 5

# 如果版本数已经很高，可以调大这些参数加速追赶
# 但注意：调大会占用更多 IO，可能影响查询
```

**方案三：手动触发 Compaction 追赶**

```sql
-- 对特定表强制触发 Base Compaction
ADMIN COMPACT TABLE table_name;

-- 查看进度
SHOW PROC '/compaction';
```

**方案四：对于极端情况 — 临时增大 Compaction 线程数**

```sql
-- 动态调整（2.1+）
ADMIN SET FRONTEND CONFIG ("max_running_txn_num_per_db" = "2000");

-- BE 端在 be.conf 中调整后滚动重启，或使用 API 动态调整
curl -X POST "http://be_host:8040/api/update_config?max_compaction_threads=8&persist=true"
```

> **核心思想**：写入频率和 Compaction 能力要匹配。宁可微批稍大、频率稍低，也不要超高频率小批导入。

---

## 场景3：Stream Load 导入延迟高、超时

### 场景描述

某实时数仓通过 Flink 使用 Stream Load 向 Doris 写入数据。业务高峰期单条 Stream Load 的 P99 延迟达到 8s，偶尔出现 `timeout` 错误。但监控显示 BE 的 CPU 和 IO 并未打满。

### 排查思路

1. **检查 BE 日志**：`be.INFO` 中搜索 `timeout` 或 `StreamLoad` 相关错误。
2. **确认是写入慢还是提交慢**：Stream Load 从发送到返回包括：数据写入 + Tablet 分发 + 事务提交。用 `curl` 模拟一次并计时。
3. **检查 Tablet 分布**：`SHOW TABLET FROM table_name` 确认 Tablet 是否均匀分布。
4. **检查 FE 事务处理能力**：`SHOW PROC '/statistic'` 查看 `txn` 相关指标。
5. **确认是单 Tablet 写入慢**：如果某 BE 磁盘 IO util 很高，可能是热 Tablets 集中于某几块盘。

### 解决办法

**方案一：优化 Stream Load 参数**

```bash
curl --location-trusted -u user:passwd \
  -H "label:stream_load_$(date +%s)" \
  -H "column_separator:|" \
  -H "format:csv" \
  -H "max_filter_ratio:0.1" \
  -H "timeout:600" \            # 超时时间调大（秒）
  -H "exec_mem_limit:8589934592" \  # 单次导入内存限制，适当调大
  -H "strict_mode:false" \
  -H "merge_type:APPEND" \
  -T data.csv \
  http://be_host:8040/api/db/table/_stream_load
```

**方案二：Flink Doris Connector 调优**

```properties
# Flink SQL 中的 Sink 参数
'sink.buffer-flush.max-rows' = '100000',       # 攒批行数
'sink.buffer-flush.max-bytes' = '100MB',       # 攒批大小
'sink.buffer-flush.interval' = '10s',          # 攒批间隔
'sink.max-retries' = '3',                      # 重试次数
'sink.properties.timeout' = '300',             # 单次请求超时
'sink.properties.max_filter_ratio' = '0.1',    # 允许的错误比例
```

**方案三：简化导入链路**

```text
# 如果链路是 Kafka → Flink → Doris，考虑直接使用 Routine Load
# 省去 Flink 中转，减少延迟

# 或使用 Doris 2.1+ 的 Group Commit 模式，减少小事务
```

**方案四：Group Commit（Doris 2.1+）**

```sql
-- 在导入时开启 Group Commit，多个小导入合并为一个事务提交
-- 适用于超高频率小批量写入场景
ALTER TABLE table_name SET (
    "group_commit_interval_ms" = "10000",
    "group_commit_data_bytes" = "134217728"  -- 128MB
);
```

> **延迟路径分析**：Stream Load 延迟 = 网络传输 + BE 写入 Tablet + FE 事务提交。定位瓶颈环节再下手。

---

## 场景4：数据倾斜导致 BE 节点负载不均

### 场景描述

集群 6 个 BE 节点，某张核心表 64 Buckets，HASH(user_id) 分桶。监控发现 2 个 BE 节点的 CPU 和 IO 长期 80%+，其余 4 个节点很空闲。大查询时慢节点拖慢整体。同时发现这 2 个 BE 上的数据量远大于其他节点。

### 排查思路

1. **检查数据分布**：`SHOW DATA SKEW FROM db.table` 或 `SHOW TABLET FROM db.table` 查看每个 Tablet 大小。
2. **检查分桶键选择**：`SHOW CREATE TABLE` 确认分桶键是否合理。
3. **确认倾斜是数据本身倾斜还是哈希不均**：检查分桶键的值分布，是否大量数据对应同一个 HASH 值。
4. **检查 BE 磁盘使用率**：是否因个别 BE 节点磁盘空间不足导致数据无法均衡。

### 解决办法

**方案一：更换分桶键（最根本的解决方式）**

```sql
-- 如果 user_id 存在热点值（如 user_id=0 / NULL 的量巨大）
-- 方案 A：选择分布更均匀的字段作为分桶键
CREATE TABLE orders_v2 (
    order_id BIGINT,
    user_id BIGINT,
    ...
) DUPLICATE KEY(order_id)
DISTRIBUTED BY HASH(order_id) BUCKETS 64;  -- order_id 比 user_id 均匀

-- 方案 B：使用多个字段组合分桶
DISTRIBUTED BY HASH(user_id, event_type) BUCKETS 64;
```

**方案二：增大 Buckets 数量（让每个 Bucket 更小，更容易均衡）**

```sql
-- 从 32 Buckets 扩展到 128 Buckets
-- 注意：修改 Buckets 需要重建表，通过 INSERT INTO SELECT 迁移
ALTER TABLE orders SET ("dynamic_partition.buckets" = "128");
-- 或新建表后灌数据
CREATE TABLE orders_new LIKE orders;
ALTER TABLE orders_new SET ("distribution_num" = "128");
INSERT INTO orders_new SELECT * FROM orders;
```

**方案三：动态分区 + 动态分桶（Doris 2.0+）**

```sql
CREATE TABLE events_dynamic (
    dt DATE,
    user_id BIGINT,
    event_type VARCHAR(32),
    ...
) DUPLICATE KEY(dt, user_id, event_type)
PARTITION BY RANGE(dt) ()
DISTRIBUTED BY HASH(user_id) BUCKETS AUTO  -- 自动分桶
PROPERTIES (
    "dynamic_partition.enable" = "true",
    "dynamic_partition.time_unit" = "DAY",
    "dynamic_partition.start" = "-30",
    "dynamic_partition.end" = "3",
    "dynamic_partition.prefix" = "p",
    "dynamic_partition.buckets" = "16"  -- 动态分区每分区桶数
);
```

**方案四：利用 Colocation Join 的同时也要关注数据均衡**

```sql
-- 如果已经使用了 Colocation Group，注意分桶键的基数
-- 基数过低容易导致数据倾斜
ALTER TABLE table_name SET ("colocate_with" = "group_name");
```

> **倾斜判断标准**：最大 Tablet 数据量 > 平均 Tablet 数据量 × 3，即可判定为数据倾斜。

---

## 场景5：Join 查询 OOM — Broadcast Join 右表过大

### 场景描述

ETL 任务中执行 `SELECT ... FROM big_fact a JOIN small_dim b ON a.key = b.key`，dim 表约 2000 万行。Doris 优化器选择了 Broadcast Join，将 dim 表广播到所有 BE 节点，但因 dim 表实际上不小，占用 BE 内存超过 `exec_mem_limit`，导致 OOM 报错：`Memory limit exceeded: consume more than exec_mem_limit`。

### 排查思路

1. **检查执行计划**：`EXPLAIN GRAPH SELECT ...` 或 `EXPLAIN VERBOSE SELECT ...` 查看 Join 策略。
2. **确认 Broadcast 阈值**：`SHOW VARIABLES LIKE '%broadcast%'` 查看相关参数。
3. **查看 Profile 的 Join 节点**：实际内存占用。
4. **评估右表真实数据量**：`SELECT COUNT(*) FROM dim_table`。

### 解决办法

**方案一：调整 Broadcast 阈值**

```sql
-- 查看当前阈值
SHOW VARIABLES LIKE '%broadcast_row_count_limit%';

-- Session 级别关闭 Broadcast Join，强制走 Shuffle Join
SET enable_nereids_planner = true;
SET broadcast_row_count_limit = 1500000;     -- 默认 1500 万，调小
SET broadcast_size_limit = 10485760;          -- 默认 10MB，调小

-- 或直接关闭
SET enable_broadcast_join = false;
```

**方案二：使用 Shuffle Join + Colocate Group（推荐）**

```sql
-- 将事实表和维度表放在同一个 Colocation Group 中
-- 确保两表分桶策略一致
CREATE TABLE fact_table (
    key BIGINT,
    ...
) DUPLICATE KEY(key)
DISTRIBUTED BY HASH(key) BUCKETS 64
PROPERTIES ("colocate_with" = "join_group_1");

CREATE TABLE dim_table (
    key BIGINT,
    ...
) DUPLICATE KEY(key)
DISTRIBUTED BY HASH(key) BUCKETS 64
PROPERTIES ("colocate_with" = "join_group_1");
```

**方案三：使用 Bucket Shuffle Join**

```sql
-- 当 Join 键和分桶键一致时，Doris 可以走 Bucket Shuffle Join
-- 无需全量 Shuffle，只需按 Bucket 做局部 Shuffle

-- 需要 Nereids 优化器开启（2.0+ 默认开启）
SET enable_nereids_planner = true;

-- 确认 Plan 中是 BUCKET_SHUFFLE_JOIN
EXPLAIN GRAPH SELECT ...;
```

**方案四：调整单查询内存限制**

```sql
-- Session 级别提升内存上限
SET exec_mem_limit = 17179869184;  -- 16GB

-- 也可以针对特定查询适量放宽
SET query_mem_limit = 8589934592;  -- 8GB

-- 全局设置（fe.conf）
# max_exec_mem_limit 可限制单查询绝对上限
```

> **Join 策略选择优先级**：Colocate Join > Bucket Shuffle Join > Broadcast Join > Shuffle Join。能走 Colocate 就不走 Broadcast。

---

## 场景6：高并发点查性能差 — 前缀索引设计不当

### 场景描述

某用户画像系统对 Doris 执行超高并发点查（QPS 5000+），SQL 类似 `SELECT * FROM user_profile WHERE user_id = ? AND dt = ?`。建表时 KEY 列为 `(dt, user_id, tag_id)`。点查的 P99 延迟达到 800ms，不满足 50ms 的业务要求。

### 排查思路

1. **分析查询条件与 KEY 列的匹配关系**：前缀索引只能命中 KEY 的最左连续前缀。
2. **查看 Profile**：`enable_profile=true`，查看是否有 `OLAP_SCAN` 阶段扫描了大量 Rowset。
3. **确认 KEY 列顺序**：是否过滤性最强的列放在最前面。
4. **检查 BloomFilter 是否建立**：高基数列是否建了 BloomFilter。
5. **使用 `EXPLAIN` 分析**：是否走了前缀索引。

### 解决办法

**方案一：调整 KEY 列顺序（核心优化）**

```sql
-- 原表（不好的设计）
-- KEY(dt, user_id, tag_id)：点查只带 user_id 时，无法命中前缀索引
-- 因为 user_id 不满足"最左前缀"

-- 优化后：user_id 放第一位
CREATE TABLE user_profile_v2 (
    user_id BIGINT,
    dt DATE,
    tag_id BIGINT,
    tag_value STRING,
    ...
) DUPLICATE KEY(user_id, dt, tag_id)   -- user_id 放首位
DISTRIBUTED BY HASH(user_id) BUCKETS 32;

-- 现在 WHERE user_id = ? AND dt = ? 能命中前 2 列
-- 如果只有 WHERE user_id = ? 也能命中第一列
```

**方案二：为高基数列建 BloomFilter 索引**

```sql
-- 对非 KEY 列或 KEY 列后缀建 BloomFilter
ALTER TABLE user_profile
SET ("bloom_filter_columns" = "user_id, tag_id, device_id");

-- BloomFilter 适用于"等值查询 + 列基数较高"的场景
-- 不适合范围查询、LIKE 查询
```

**方案三：使用 NGram BloomFilter 支持模糊查询**

```sql
-- 对需要 LIKE 查询的文本列
ALTER TABLE user_profile
SET ("bloom_filter_columns" = "tag_value",
     "bloom_filter_columns_for_ngram" = "tag_value:4:6");
```

**方案四：开启行存（超高并发点查）**

```sql
-- Doris 2.0+ 支持行存，适合点查
CREATE TABLE user_profile_row (
    user_id BIGINT,
    tag_value STRING
) UNIQUE KEY(user_id)
DISTRIBUTED BY HASH(user_id) BUCKETS 32
PROPERTIES (
    "store_row_column" = "true"  -- 开启行存
);

-- 或在已有表上开启
ALTER TABLE user_profile SET ("store_row_column" = "true");
```

> **前缀索引设计铁律**：WHERE 中高频出现的等值过滤列往前放，范围过滤列往后放。最高基数列在最前。

---

## 场景7：大表扫描慢 — 未命中前缀索引与 BloomFilter 缺失

### 场景描述

日志表 100 亿行，Schema 为 `KEY(dt, app, module, action, user_id)`。业务查询 `SELECT COUNT(*) FROM logs WHERE user_id = 12345 AND dt >= '2026-05-01'` 需要 30s。从 Profile 看，`OLAP_SCAN_ROW` 扫描了海量行数后才做过滤。

### 排查思路

1. **检查查询条件与 KEY 列的匹配**：`user_id` 是 KEY 第 5 列，前面的 `app, module, action` 未在 WHERE 中指定，索引截断在 `dt` 列。
2. **检查 BloomFilter**：`user_id` 虽然是高基数，但未建 BloomFilter 索引。
3. **查看 Profile 的 Scan 阶段**：Rows 数是否远大于实际结果。
4. **分区裁剪效果**：`dt` 条件是否命中了分区裁剪。

### 解决办法

**方案一：建 BloomFilter 索引（不改表结构，最快见效）**

```sql
ALTER TABLE logs SET ("bloom_filter_columns" = "user_id, session_id");
-- BloomFilter 对高基数等值过滤效果极好，可以跳过大量 Block
```

**方案二：建倒排索引（Doris 2.0+，支持更多查询类型）**

```sql
-- 倒排索引：支持等值、范围、全文检索
ALTER TABLE logs SET ("inverted_index_columns" = "user_id, action");

-- 创建索引
CREATE INDEX idx_user_id ON logs(user_id) USING INVERTED;
```

**方案三：调整 KEY 列顺序（如果查询模式固定）**

```sql
-- 如果 80% 的查询都带 user_id，且比 dt 过滤性更强
CREATE TABLE logs_v2 (
    dt DATE,
    user_id BIGINT,
    app VARCHAR(64),
    module VARCHAR(64),
    action VARCHAR(64),
    ...
) DUPLICATE KEY(user_id, dt, app)  -- user_id 前移
PARTITION BY RANGE(dt) ()
DISTRIBUTED BY HASH(user_id) BUCKETS 64;
```

> **前缀索引 vs BloomFilter**：前缀索引是 Key 列的排序索引，免费但受限。BloomFilter 是额外花钱（存储）买的高基数列过滤能力，相当于廉价版的二级索引。

---

## 场景8：AUTO PARTITION 分区膨胀导致 FE 元数据压力

### 场景描述

某业务使用 `AUTO PARTITION BY RANGE (dt)` 按天自动分区，每天一个分区。业务运行 2 年后，表有 700+ 个分区。`SHOW CREATE TABLE` 变得很慢，FE 重启时间从 30s 增长到 5min，偶尔出现 `too many partitions` 错误。

### 排查思路

1. **查看分区数量**：`SHOW PARTITIONS FROM table_name` 或 `SELECT COUNT(*) FROM information_schema.partitions WHERE table_name='xxx'`。
2. **检查 FE 内存**：`SHOW PROC '/statistic'` 查看 FE JVM 内存使用。
3. **确认是否有无效的历史分区**：数据是否还需要保存 2 年前的分区？
4. **查看 FE 启动日志**：`fe.log` 中是否有 replay 日志慢的提示。

### 解决办法

**方案一：定期清理历史分区**

```sql
-- 删除 2 年前的分区（推荐放到定时任务中）
ALTER TABLE events DROP PARTITION p20240101;
ALTER TABLE events DROP PARTITION IF EXISTS p20240102;
...

-- 使用动态分区自动清理
ALTER TABLE events SET (
    "dynamic_partition.enable" = "true",
    "dynamic_partition.start" = "-90",  -- 只保留 90 天
    "dynamic_partition.end" = "3",
    "dynamic_partition.time_unit" = "DAY"
);
```

**方案二：冷数据迁移到外部存储，热数据保留**

```sql
-- Doris 2.0+ 支持冷热分层
-- 将旧分区标记为冷数据，自动迁移到 HDFS/S3
ALTER TABLE events MODIFY PARTITION p20240101 ("storage_policy" = "cold_policy");

-- 需要先创建 Storage Policy
CREATE STORAGE POLICY cold_policy
PROPERTIES (
    "storage_resource" = "remote_s3",
    "cooldown_ttl" = "-1"  -- 立即冷却
);
```

**方案三：对于不再需要实时查询的历史数据，使用导出 + 外表查询**

```bash
# 导出到 HDFS/S3
EXPORT TABLE events PARTITION (p20240101, p20240102)
TO "hdfs://namenode:8020/export/events/"
WITH BROKER hdfs_broker;
```

**方案四：提高 FE 单分区上限（治标不治本）**

```properties
# fe.conf
max_partition_num_per_table = 5000  # 默认 4096，但治标不治本
```

> **分区治理铁律**：数据有明确的 TTL，定期自动清理，不要让分区数无限增长。

---

## 场景9：Flink CDC 实时入湖延迟越来越高

### 场景描述

使用 Flink CDC 从 MySQL 同步数据到 Doris，初始延迟 2s。运行 2 周后延迟涨到 5 分钟。Flink 端没有反压，Doris 的 BE 节点 CPU 也并不高。

### 排查思路

1. **检查版本数**：`SHOW TABLET FROM table_name` 查看 VersionCount，版本数过高会导致写入变慢。
2. **检查 Compaction 是否跟不上**：`SHOW PROC '/compaction'`。
3. **确认 Unique Key 模型是 MoW 还是 MoR**：MoR（默认）会导致读放大的同时也会拖慢写入。
4. **检查 Flink Checkpoint 设置**：是否影响攒批大小。
5. **查看 BE 写入相关 Metrics**：`tablet_writer_count`、`flush_count`。

### 解决办法

**方案一：开启 Merge-On-Write（Doris 2.0+）**

```sql
-- Unique Key 默认是 Merge-On-Read（MoR），写入快但查询需要合并
-- 对于 CDC 场景，开启 Merge-On-Write 能同时改善读和写
ALTER TABLE cdc_table SET (
    "enable_unique_key_merge_on_write" = "true"
);
```

**方案二：优化 Flink Doris Connector 配置**

```sql
-- Flink SQL 建 Sink 表时
CREATE TABLE doris_sink (
    ...
) WITH (
    'connector' = 'doris',
    'fenodes' = 'fe_host:8030',
    'table.identifier' = 'db.table',
    'sink.enable-2pc' = 'true',           -- 开启两阶段提交，保证 Exactly-Once
    'sink.buffer-flush.max-rows' = '50000',
    'sink.buffer-flush.max-bytes' = '50MB',
    'sink.buffer-flush.interval' = '15s',
    'sink.properties.format' = 'json',
    'sink.properties.read_json_by_line' = 'true',
    'sink.properties.merge_type' = 'MERGE',  -- CDC 场景必须用 MERGE
    'sink.max-retries' = '3'
);
```

**方案三：增大 Compaction 资源（如场景2）**

**方案四：使用 Doris 的 Flink CDC 直接集成（2.1+）**

```sql
-- 在 Doris 内部直接创建 CDC Job，省去中间的 Flink 集群
CREATE CATALOG mysql_catalog PROPERTIES (
    "type" = "jdbc",
    "user" = "root",
    "password" = "xxx",
    "jdbc_url" = "jdbc:mysql://host:3306",
    "driver_url" = "mysql-connector-java-8.0.30.jar",
    "driver_class" = "com.mysql.cj.jdbc.Driver"
);

-- 通过 Insert Into 增量同步
-- 减少 Flink 中间环节，降低运维复杂度
```

> **CDC 延迟排查线**：MySQL Binlog 产生速率 → Flink 消费速率 → Flink Sink 写入 Doris 速率 → Doris Compaction 速率。逐环节确认瓶颈。

---

## 场景10：日常查询和 ETL 任务互相抢占资源

### 场景描述

集群在白天同时服务分析师 Ad-Hoc 查询和离线 ETL 任务。ETL 任务（大查询）占满 BE 内存和 CPU，导致分析师的小查询超时。监控显示查询成功率白天只有 80%，凌晨 2-6 点恢复到 99%。

### 排查思路

1. **识别高消耗查询**：`SHOW PROC '/current_queries'` 或 `SHOW FULL PROCESSLIST`。
2. **分析查询资源占用**：`audit.log` 中查看大查询的 scan bytes、memory 占用。
3. **确认是否有 Workload Group 隔离**。
4. **检查 `query_queue` 相关配置**。

### 解决办法

**方案一：配置 Workload Group 资源隔离（Doris 2.0+，推荐）**

```sql
-- 创建 Workload Group 用于 ETL
CREATE WORKLOAD GROUP etl_group
PROPERTIES (
    "cpu_share" = "10",        -- CPU 软隔离，相对于默认 1024
    "memory_limit" = "60%",    -- 内存上限
    "enable_memory_overcommit" = "true",
    "max_concurrency" = "3",   -- 最大并发查询数
    "max_queue_size" = "10",   -- 排队上限
    "queue_timeout" = "300"    -- 排队超时时间（秒）
);

-- 创建 Workload Group 用于日常查询
CREATE WORKLOAD GROUP adhoc_group
PROPERTIES (
    "cpu_share" = "10",
    "memory_limit" = "30%",
    "max_concurrency" = "20",
    "max_queue_size" = "50",
    "queue_timeout" = "60"
);

-- 绑定用户到不同 Group
SET property FOR 'etl_user' 'workload_group' = 'etl_group';
SET property FOR 'analyst_user' 'workload_group' = 'adhoc_group';
```

**方案二：设置查询排队（老版本兼容方案）**

```sql
-- FE 端配置
ADMIN SET FRONTEND CONFIG ("max_running_txn_num_per_db" = "200");

-- Session 级别限制
SET query_timeout = 300;  -- 单个查询超时 5min
SET exec_mem_limit = 4294967296;  -- 限制 4GB
```

**方案三：对超大查询设置熔断**

```sql
-- Session 级别
SET exec_mem_limit = 8589934592;     -- 8GB
SET max_scan_key_num = 500000000;     -- 扫描最多 5 亿行
SET query_timeout = 600;              -- 10 分钟超时

-- 也可以在表级别限制
ALTER TABLE huge_table SET ("query_timeout" = "600");
```

**方案四：使用读写分离**

```sql
-- 如果有额外 BE 资源，可以将 ETL 路由到专用 BE
-- 通过 Tag 实现物理隔离

-- 为 ETL BE 打标签
ALTER SYSTEM MODIFY BACKEND "be_host:9050" SET ("tag.location" = "etl");

-- 建表时指定资源标签
CREATE TABLE etl_table (...)
...
PROPERTIES (
    "replication_allocation" = "tag.location.etl:2"
);
```

> **多租户隔离层级**：Workload Group（逻辑隔离，同集群）> Resource Tag（物理隔离，不同 BE）> 独立集群（绝对值隔离）。

---

## 场景11：BE 内存不足、OOM 频繁

### 场景描述

BE 节点配置 64GB 内存，运行过程中频繁 OOM Kill。`be.INFO` 日志大量 `Memory exceed limit`。但 `free -h` 显示机器还有空闲内存。

### 排查思路

1. **确认 BE 进程内存限制**：`mem_limit` 参数是否配置合理。
2. **确认内存都用在哪里**：`http://be_host:8040/mem_tracker` 查看内存分类。
3. **区分是查询内存还是 Compaction 内存**。
4. **检查是否开启了 Page Cache 占用太多**。
5. **查看 BE 的 `be.conf` 中内存相关参数的默认值**。

### 解决办法

**方案一：合理配置 BE 内存参数**

```properties
# be.conf
# BE 总内存限制，建议设为物理内存的 80%-90%
mem_limit = 55%  # 64GB * 55% ≈ 35GB 给 BE，剩下给 OS Page Cache

# 查询内存占总内存的比例
query_mem_limit = 50%  # 查询最多用 BE 内存的 50%

# 单查询内存限制（全局默认）
load_process_max_memory_limit_percent = 30  # 导入最多占 30%

# Compaction 内存限制
compaction_mem_limit = 10%  # Compaction 最多用 10%
```

**方案二：分析 MemTracker 定位内存消耗大头**

```bash
# 访问 BE 的 HTTP 接口查看内存分布
curl http://be_host:8040/mem_tracker

# 常见内存消耗：
# - Query: 查询内存，看是否有超大查询
# - Compaction: Compaction 内存
# - Load: 导入内存
# - TabletMeta: Tablet 元数据内存
# - SegmentCache: 打开的 Segment 缓存
# - PageCache: 数据 Page 缓存
```

**方案三：限制 Segment Cache 和 Page Cache**

```properties
# be.conf
# Segment 缓存行数（打开的 Segment 文件缓存）
tc_max_total_size_cache_ratio = 0.3  # 默认占 mem_limit 的 30%

# 查询用的内存池
buffer_pool_limit = 20%  # 限制 Buffer Pool
```

**方案四：对于频繁 OOM 的查询类型**

```sql
-- 对大查询提前设限
SET exec_mem_limit = 4294967296;  -- 4GB 上限
SET enable_spill = true;           -- 开启落盘（Doris 2.0+），OOM 时 spill 到磁盘
```

> **BE 内存结构**：`mem_limit` 是总闸，下面分给查询（query）+ Compaction（compaction）+ 导入（load）+ 元数据缓存（metadata cache）。哪个超了限哪一个。

---

## 场景12：导入事务频繁失败 — Label Already Exists

### 场景描述

Flink 端出现大量 `Label Already Exists` 错误，任务重试后部分数据重复、部分数据丢失。查看 FE 日志发现同一 Label 被重复提交。

### 排查思路

1. **确认 Label 生成机制**：Flink Doris Connector 中的 label 前缀 + 时间戳是否足够分散。
2. **检查 Flink Job 重启策略**：任务重启时是否重放已 COMMIT 的批次。
3. **确认是否开启了 2PC**：两阶段提交可以保证 Exactly-Once。
4. **查看 FE 事务状态**：`SHOW PROC '/transactions/db_id'` 查看事务状态。

### 解决办法

**方案一：确保 Label 唯一性**

```properties
# Flink Connector 中
'sink.properties.label' = 'flink_job_${yyyyMMdd_HHmmss}_${random}'
# 或让 Connector 自动生成（2PC 模式不需要手动指定）
```

**方案二：开启两阶段提交（Exactly-Once）**

```properties
# Flink SQL
'sink.enable-2pc' = 'true'
# 开启后，Flink Checkpoint 和 Doris 事务绑定
# Checkpoint 成功 → 事务 Commit
# Checkpoint 失败 → 事务 Abort
# 保证 Exactly-Once
```

**方案三：使用 Group Commit 减少标签冲突**

```sql
-- Doris 2.1+
ALTER TABLE target_table SET (
    "group_commit_interval_ms" = "5000"
);
```

**方案四：处理已存在的 Label**

```bash
# 如果只是少量失败，可以用不同的 Label 重试
# 配合 Flink 的 Checkpoint 机制，从上次成功点恢复
```

> **Exactly-Once 保证链路**：Kafka → Flink(2PC) → Doris(2PC Label) = 端到端 Exactly-Once。

---

## 场景13：大量 Routine Load 任务消费 Kafka 积压

### 场景描述

集群上有 200 个 Routine Load 任务，消费 Kafka 数据写入 Doris。高峰期 Kafka 积压达到千万级，查看 Routine Load 的 `CurrentTaskNum` 只有 1，消费速度跟不上生产速度。

### 排查思路

1. **查看 Routine Load 状态**：`SHOW ROUTINE LOAD FOR job_name\G`。
2. **检查 `maxBatchRows` / `maxBatchSize` 是否过小**。
3. **确认 `desiredConcurrentNumber` 并发度**。
4. **查看 BE 资源是否充足**：是否有足够的 CPU/内存用于消费。
5. **确认 Kafka Partition 数**：并发度不能超过 Partition 数。

### 解决办法

**方案一：调整 Routine Load 参数**

```sql
ALTER ROUTINE LOAD FOR kafka_job
PROPERTIES (
    "desired_concurrent_number" = "3",     -- 并发消费线程数（不超过 Kafka Partition 数）
    "max_batch_rows" = "200000",           -- 单批次最大行数
    "max_batch_interval" = "20",           -- 单批次最大等待时间（秒）
    "max_batch_size" = "209715200",        -- 单批次最大 200MB
    "max_error_number" = "1000",           -- 容忍的错误数
    "strict_mode" = "false",
    "format" = "json",
    "jsonpaths" = "[\"$.field1\", \"$.field2\", ...]",
    "strip_outer_array" = "true",
    "num_as_string" = "true"
);
```

**方案二：调大 Consume 超时和重试参数**

```sql
ALTER ROUTINE LOAD FOR kafka_job
PROPERTIES (
    "kafka_default_offsets" = "OFFSET_BEGINNING",  -- 或 OFFSET_END / OFFSET_TIMESTAMP
    "max_routine_load_task_num_per_be" = "8"        -- 每个 BE 的最大 Routine Load 任务数（fe.conf）
);
```

**方案三：增加 Kafka Partition 数**

```bash
# Kafka 端增大 Partition（拉高 Routine Load 并发度的上限）
kafka-topics.sh --alter --topic my_topic --partitions 16 --bootstrap-server broker:9092
# 然后调整 desired_concurrent_number = 16
```

**方案四：暂停/恢复 Routine Load 批量调优**

```sql
-- 暂停
PAUSE ROUTINE LOAD FOR kafka_job;

-- 修改属性
ALTER ROUTINE LOAD FOR kafka_job PROPERTIES ("desired_concurrent_number" = "5");

-- 恢复，从上次 Offset 继续
RESUME ROUTINE LOAD FOR kafka_job;
```

> **Routine Load 吞吐公式**：实际吞吐 ≈ `concurrent_number * max_batch_rows / max_batch_interval`。瓶颈可能在 Kafka 侧（Partition 数）或 Doris 侧（BE Compaction 能力）。

---

## 场景14：多表 Join 顺序不合理导致中间结果膨胀

### 场景描述

ETL 查询 5 张表 Join：`A(order: 10亿行) JOIN B(user: 500万行) JOIN C(product: 100万行) JOIN D(category: 1万行) JOIN E(region: 100行)`。查询执行 30 分钟未出来。查看 Profile 发现第一个 Join 产生了 50 亿行中间结果。

### 排查思路

1. **使用 `EXPLAIN VERBOSE` 查看 Join 顺序**：确认优化器选择的 Join 顺序是否合理。
2. **确认每张表的统计信息是否准确**：`SHOW TABLE STATS` 查看。
3. **检查 Join 条件是否带有过滤**：如果 Join 条件能大幅缩小数据量，应该优先执行。
4. **查看 AQE 是否生效**：Nereids 优化器是否有更好的 Join Order。

### 解决办法

**方案一：更新表统计信息**

```sql
-- 让优化器有准确的基数估计，才能选择最优 Join 顺序
ANALYZE TABLE orders;
ANALYZE TABLE user;
ANALYZE TABLE product;
ANALYZE TABLE category;
ANALYZE TABLE region;

-- 查看统计信息
SHOW TABLE STATS orders;
```

**方案二：使用 Leading Hint 强制指定 Join 顺序**

```sql
-- 先让小表 Join，再逐步扩大
SELECT /*+ LEADING(E D C B A) */ ...
FROM orders A
JOIN user B ON A.user_id = B.user_id
JOIN product C ON A.product_id = C.product_id
JOIN category D ON C.category_id = D.category_id
JOIN region E ON B.region_id = E.region_id;

-- 或者从最小的过滤性最强的开始
SELECT /*+ LEADING(E D B C A) */ ...
```

**方案三：先物化中间结果再 Join**

```sql
-- 将复杂的 Join 拆成多步，每步物化
-- Step 1: 小表先 Join
INSERT INTO tmp_result
SELECT A.*, B.*, C.*
FROM orders A
JOIN user B ON A.user_id = B.user_id
JOIN category C ON B.category_id = C.category_id;

-- Step 2: 基于中间结果再 Join
SELECT * FROM tmp_result T
JOIN product P ON T.product_id = P.product_id
JOIN region R ON T.region_id = R.region_id;
```

**方案四：利用 Colocate Join 消除数据 Shuffle**

```sql
-- 如果多表经常 Join，让它们在同一个 Colocate Group
-- 确保分桶键一致
CREATE TABLE orders (...) DISTRIBUTED BY HASH(user_id) BUCKETS 64
PROPERTIES ("colocate_with" = "star_group");

CREATE TABLE user (...) DISTRIBUTED BY HASH(user_id) BUCKETS 64
PROPERTIES ("colocate_with" = "star_group");
```

> **Join 顺序关键原则**：过滤性最强的表先进，结果集每步尽量小。统计信息是一切的基石。

---

## 场景15：使用 Unique Key 模型的 Merge-On-Read IO 放大

### 场景描述

Unique Key 表写入频繁（每秒 100 次 Stream Load），查询 `SELECT COUNT(DISTINCT user_id) FROM t WHERE dt = 'today'` 需要 10s。查看 Profile，SEGMENT 数量大，每个 Tablet 有 200+ 个 Rowset，查询时需要 Merge 大量 Rowset。

### 排查思路

1. **确认 Merge 策略**：`SHOW CREATE TABLE` 看是否开启了 Merge-On-Write。
2. **查看 Compaction 状态**：版本数/Rowset 数是否过高。
3. **对比 MoW 和 MoR 的读写权衡**。

### 解决办法

**方案一：开启 Merge-On-Write（强烈推荐）**

```sql
ALTER TABLE user_unique SET (
    "enable_unique_key_merge_on_write" = "true"
);

-- 注意：开 MoW 后写入性能会略微下降（写时要查重），但查询性能大幅提升
-- 适用于"写少读多"或"读写均衡"的 Unique Key 场景
```

**方案二：加快 Compaction 频率（MoR 场景）**

```sql
-- 配合场景2的 Compaction 参数调优
-- 让 Rowset 尽快合并，减少查询时 Merge 压力
```

**方案三：使用 Aggregate Key 替代 Unique Key**

```sql
-- 如果没有部分列更新的需求，用 Aggregate Key + REPLACE 聚合
CREATE TABLE user_agg (
    user_id BIGINT,
    last_login DATETIME REPLACE,
    total_amount DECIMAL(20,2) SUM,
    ...
) AGGREGATE KEY(user_id)
DISTRIBUTED BY HASH(user_id) BUCKETS 32;
```

> **MoR vs MoW**：
> - MoR：写入快（直接追加），查询慢（合并多版本），适合"写多读极少"
> - MoW：写入稍慢（查重后写入），查询快（只有一个版本），适合"读写均衡 / 读多写少"

---

## 场景16：FE 元数据内存占用过高导致 Full GC

### 场景描述

集群规模：3 FE + 10 BE，管理 500+ 张表，有些表有上千个分区。FE Master 节点频繁 Full GC，一次 Full GC 耗时 30s+。期间无法响应建表、查询等请求。FE 进程堆内存配置 64GB，但实际使用接近上限。

### 排查思路

1. **查看 FE JVM 内存**：`SHOW PROC '/statistic'` 或 `jstat -gcutil <pid>`。
2. **分析是什么占用了内存**：`SHOW PROC '/statistic'` 的 `image` 部分可以看到元数据占用。
3. **统计分区数/表数**：`SELECT COUNT(*) FROM information_schema.partitions`。
4. **确认是否有超大 Tablet 数的表**。
5. **检查 metadata 是否泄漏**：`SHOW PROC '/frontends'` 看 FE 运行时长。

### 解决办法

**方案一：减少分区和 Tablet 数量**

```sql
-- 清理历史分区
ALTER TABLE huge_table DROP PARTITION p20230101;

-- 合并小分区为更大粒度的分区
-- 从按天改为按月
```

**方案二：调大 FE 堆内存 + 优化 GC 参数**

```properties
# fe.conf
JAVA_OPTS="-Xmx64g -Xms64g \
  -XX:+UseG1GC \
  -XX:MaxGCPauseMillis=200 \
  -XX:InitiatingHeapOccupancyPercent=35 \
  -XX:G1HeapRegionSize=16m \
  -XX:+PrintGCDetails \
  -XX:+PrintGCDateStamps \
  -Xloggc:${DORIS_HOME}/log/fe.gc.log"
```

**方案三：使用 Observer FE 扩展读能力**

```sql
-- 添加 Observer FE 分担元数据查询压力
ALTER SYSTEM ADD OBSERVER "fe_observer_host:9010";

-- 注意：Observer 不参与 Master 选举，只提供只读服务
```

**方案四：元数据瘦身 — 合并不再变更的历史分区**

```sql
-- Doris 2.1+ 支持 Compaction 策略将老分区做冷处理
-- 减少历史分区内的 Tablet 活跃元数据
```

> **FE 内存水位线**：FE 堆内存 80% 以上 → 需要扩容或清理。理想水位 < 60%。

---

## 场景17：冷热数据未分层导致存储成本飙升

### 场景描述

日志表每日写入 50GB，保留 180 天，全部存在本地 SSD 上。SSD 存储成本很高，且 90% 的查询只访问最近 7 天数据。1T SSD 即将写满。

### 排查思路

1. **分析查询模式**：`audit.log` 中统计各时间段数据的查询频次。
2. **确认存储介质成本差异**：SSD vs HDD vs S3/HDFS。
3. **评估冷热分层可行性**：Doris 版本是否支持。

### 解决办法

**方案一：使用冷热分层（Doris 2.0+）**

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

-- 2. 创建 Storage Policy
CREATE STORAGE POLICY cold_7d_to_s3
PROPERTIES (
    "storage_resource" = "remote_s3",
    "cooldown_ttl" = "604800"  -- 7天后冷却
);

-- 3. 绑定到表/分区
ALTER TABLE log_events SET ("storage_policy" = "cold_7d_to_s3");

-- 4. 查看冷却进度
SHOW TABLETS FROM log_events;
-- CooldownState: COLD 表示已完成冷却
```

**方案二：按分区粒度设置冷却策略**

```sql
-- 不同分区不同策略
ALTER TABLE log_events MODIFY PARTITION p20240101 
SET ("storage_policy" = "cold_30d_to_s3");

-- 批量给 30 天前的分区标记为冷
-- 可通过脚本自动执行
```

**方案三：使用动态分区 + 冷热策略**

```sql
CREATE TABLE log_events (
    dt DATE,
    ...
) DUPLICATE KEY(dt, ...)
PARTITION BY RANGE(dt) ()
DISTRIBUTED BY HASH(...) BUCKETS 32
PROPERTIES (
    "dynamic_partition.enable" = "true",
    "dynamic_partition.time_unit" = "DAY",
    "dynamic_partition.start" = "-180",
    "dynamic_partition.end" = "3",
    "storage_policy" = "cold_7d_to_s3"  -- 全局默认策略
);
```

> **存储分层原则**：热数据（最近 7d）→ SSD，温数据（7-30d）→ HDD，冷数据（30d+）→ S3/HDFS。按查询频次阶梯降冷。

---

## 场景18：JDBC Catalog 外表查询性能差

### 场景描述

Doris 通过 JDBC Catalog 关联 MySQL 中的表，执行 `SELECT * FROM doris_table a JOIN mysql_catalog.db.dim b ON a.key = b.key`。查询非常慢，Profile 显示大部分时间消耗在 MySQL 侧拉取数据。

### 排查思路

1. **确认外表数据量**：MySQL 表是否过大，每次查询全量拉取。
2. **检查谓词下推**：Doris 是否把 WHERE 条件下推到了 MySQL。
3. **查看 JDBC 连接池配置**：连接数是否够。
4. **确认是否适合用物化视图缓存外表数据**。

### 解决办法

**方案一：小维表使用物化视图缓存**

```sql
-- 将 MySQL 外表中的维表数据定时同步到 Doris 内部表
CREATE MATERIALIZED VIEW dim_cache
REFRESH ASYNC EVERY(INTERVAL 1 HOUR)
AS SELECT * FROM mysql_catalog.db.dim_table;
```

**方案二：调整 JDBC Catalog 参数**

```sql
CREATE CATALOG mysql_catalog PROPERTIES (
    "type" = "jdbc",
    "user" = "root",
    "password" = "xxx",
    "jdbc_url" = "jdbc:mysql://host:3306?useSSL=false",
    "driver_url" = "mysql-connector-java-8.0.30.jar",
    "driver_class" = "com.mysql.cj.jdbc.Driver",
    "connection_pool_min_size" = "5",
    "connection_pool_max_size" = "20",
    "connection_pool_max_wait_time" = "5000"  -- ms
);
```

**方案三：使用 Broker Load 定期全量/增量同步**

```sql
-- 对于不需要实时性的维表，定期从外表全量导入 Doris 内表
-- 配合调度系统（DolphinScheduler / Airflow）定时执行
INSERT OVERWRITE TABLE dim_local
SELECT * FROM mysql_catalog.db.dim_table;
```

> **Catalog 使用原则**：外表适合小数据量、低频查询。大维表/热维表应物化到 Doris 内部。

---

## 场景19：数据更新/删除性能差 — 大批量 DELETE

### 场景描述

业务需要按条件批量删除过期的用户数据 `DELETE FROM user_data WHERE expire_time < '2025-01-01'`，预计删除 5 亿行。执行 2 小时后超时失败，或者执行成功但期间查询极慢。

### 排查思路

1. **确认 Delete 的数据量**：`SELECT COUNT(*) FROM user_data WHERE expire_time < '2025-01-01'`。
2. **检查 Delete 实现原理**：Doris 的 Delete 是标记删除（Delete Bitmap），不是物理删除。
3. **确认是否可以用更高效的方式实现**：比如分区级删除、重建表。

### 解决办法

**方案一：按分区删除（最优方案）**

```sql
-- 如果数据按 expire_time 分区
ALTER TABLE user_data DROP PARTITION p20240101, p20240102, ...;

-- 这是元数据操作，秒级完成，性能最优
```

**方案二：TRUNCATE + 重新导入**

```sql
-- 如果要删除的数据占大部分
-- 保留需要的数据到临时表
CREATE TABLE user_data_tmp AS 
SELECT * FROM user_data WHERE expire_time >= '2025-01-01';

-- 交替表
ALTER TABLE user_data RENAME user_data_old;
ALTER TABLE user_data_tmp RENAME user_data;
DROP TABLE user_data_old;

-- 注意：需要业务接受短暂不可用窗口
```

**方案三：分批删除（避免长事务）**

```sql
-- 每次删除一批，间隔执行
DELETE FROM user_data 
WHERE expire_time < '2025-01-01' 
LIMIT 100000;

-- 循环执行直到删除完毕
```

**方案四：使用 Unique Key 的部分列更新替代删除**

```sql
-- 添加 status 字段标记删除，避免 Doris 的 Delete 操作
ALTER TABLE user_data ADD COLUMN is_deleted BOOLEAN DEFAULT FALSE;

-- 查询时加过滤条件
SELECT * FROM user_data WHERE is_deleted = FALSE;
```

> **Delete 性能排序**：分区级 DROP（元数据操作，最快）>> 新建表筛选导入 > 分批 DELETE >>> 大批量 DELETE。

---

## 场景20：查询结果集过大导致传输 OOM

### 场景描述

用户执行 `SELECT * FROM large_table WHERE dt = '2026-05-01'`，结果集 5GB。查询执行过程中 BE 内存飙高，FE 与客户端之间数据传输超时。`SHOW PROC '/current_queries'` 显示该查询状态为 `FETCHING`。

### 排查思路

1. **确认结果集大小**：`SELECT COUNT(*) FROM large_table WHERE dt = '2026-05-01'`。
2. **是否需要全量结果**：是导出需求还是分析需求。
3. **检查 `query_timeout` 是否合理**。
4. **检查 `max_allowed_packet` 等相关网络参数**。

### 解决办法

**方案一：限制扫描行数和结果集大小**

```sql
-- Session 级别限制
SET query_timeout = 600;
SET exec_mem_limit = 8589934592;
SET max_scan_key_num = 100000000;   -- 最多扫描 1 亿行
SET max_pushdown_conditions_per_column = 1024;

-- 全局限制（fe.conf）
max_result_set_size = 5368709120;    -- 5GB
```

**方案二：使用分批拉取（Cursor）**

```sql
-- MySQL 协议支持流式拉取
-- 在客户端（如 JDBC）中设置
stmt.setFetchSize(1000);  // 每次拉取 1000 行

-- 或使用 SQL 分页
SELECT * FROM large_table WHERE dt = '2026-05-01'
ORDER BY id LIMIT 10000 OFFSET 0;
SELECT * FROM large_table WHERE dt = '2026-05-01'
ORDER BY id LIMIT 10000 OFFSET 10000;
```

**方案三：使用 EXPORT 功能导出大数据集**

```sql
EXPORT TABLE large_table
PARTITION (p20260501)
TO "hdfs://namenode:8020/export/large_table/"
WITH BROKER hdfs_broker
PROPERTIES (
    "column_separator" = ",",
    "line_delimiter" = "\n",
    "max_file_size" = "256MB"
);
```

**方案四：在 SQL 中使用聚合替代明细**

```sql
-- 如果是分析需求，先在 Doris 端聚合再返回小结果集
SELECT 
    hour(event_time) as h,
    COUNT(*),
    SUM(amount),
    AVG(duration)
FROM large_table
WHERE dt = '2026-05-01'
GROUP BY hour(event_time)
ORDER BY h;
```

---

## 场景21：BE 磁盘 IO 打满 — 不合理的数据存放策略

### 场景描述

BE 节点配置了 4 块 NVMe SSD 盘，但观察 `iostat -x 1` 发现只有 1 块盘 util 达到 99%，其他 3 块盘几乎空闲。高峰期该节点上的查询延迟很高。

### 排查思路

1. **确认 BE 存储路径配置**：`be.conf` 中 `storage_root_path` 是否所有盘都已配置。
2. **检查 Tablet 分布**：`SHOW TABLET FROM hot_table` 看 Tablets 是否集中在某块盘。
3. **确认是否有单盘容量快满的情况**：`df -h` 查看各盘使用率。
4. **检查磁盘调度策略**。

### 解决办法

**方案一：确保所有盘都在 storage_root_path 中**

```properties
# be.conf
# 错误：只配了一块盘
# storage_root_path = /data1/doris

# 正确：所有盘都配置
storage_root_path = /data1/doris,medium:ssd;/data2/doris,medium:ssd;/data3/doris,medium:ssd;/data4/doris,medium:ssd

# 每块盘标注介质类型：SSD 或 HDD
```

**方案二：手动均衡 Tablet**

```sql
-- 查看某个 BE 上的 Tablet 分布
SHOW TABLETS FROM table_name WHERE BackendId = 10001;

-- 如果有 Tablets 集中在一台 BE，通过 Decommission 重新分布
-- 先 Decommission 该 BE（Tablet 迁移走），再加回来
ALTER SYSTEM DECOMMISSION BACKEND "be_host:9050";
-- 等待迁移完成后
ALTER SYSTEM DROP BACKEND "be_host:9050";
ALTER SYSTEM ADD BACKEND "be_host:9050";
```

**方案三：调整 BE 磁盘间负载均衡参数**

```properties
# be.conf
# 磁盘使用率差异达到多少时触发均衡
balance_load_disk_safe_threshold = 0.85  # 默认 0.85

# 如果某盘使用率超过此阈值，不再向该盘写入新 Tablet
storage_high_watermark_usage_percent = 85
storage_min_left_capacity_bytes = 10737418240  # 10GB
```

**方案四：使用多目录 + 轮询策略**

```properties
# be.conf
# 多个目录间轮询分配 Tablet
storage_root_path = /data1/doris;/data2/doris;/data3/doris;/data4/doris
# BE 会自动轮询创建 Tablet，但老数据不会自动迁移
```

---

## 场景22：Nereids 优化器产生的执行计划不优

### 场景描述

Doris 2.0+ 默认开启了 Nereids 新优化器。某天一个核心报表 SQL 从原来的 3s 变成 30s，查看执行计划发现 Join Order 和之前完全不同，导致中间结果膨胀。

### 排查思路

1. **对比新旧优化器的 Plan**：`SET enable_nereids_planner = false; EXPLAIN VERBOSE SELECT ...`。
2. **检查统计信息是否过期**：`SHOW TABLE STATS 表名`。
3. **确认是否缺少 Analyze**：表数据量变化后未重新 Analyze。
4. **查看 Nereids 的 CBO 决策**：`EXPLAIN VERBOSE` 中的 Cardinality 估算是否准确。

### 解决办法

**方案一：更新统计信息**

```sql
-- 全量收集统计信息
ANALYZE TABLE report_table;

-- 抽样收集（对大表更快）
ANALYZE TABLE report_table WITH SYNC
PROPERTIES ("sample_percent" = "10");

-- 查看统计信息
SHOW TABLE STATS report_table;
SHOW COLUMN STATS report_table;
```

**方案二：使用 Hint 引导优化器**

```sql
-- 指定 Join 顺序
SELECT /*+ LEADING(t1 t2 t3) */ ...

-- 指定 Join 方式
SELECT /*+ SHUFFLE_JOIN(t1 t2) */ ...
SELECT /*+ BROADCAST_JOIN(t1 t2) */ ...

-- 关闭某个 Join 重排序
SET disable_join_reorder = true;
```

**方案三：回退到旧优化器（临时方案）**

```sql
-- Session 级别
SET enable_nereids_planner = false;

-- 或在具体 SQL 中指定
SELECT /*+ SET_VAR(enable_nereids_planner=false) */ ...;
```

**方案四：收集 FE 回退信息并反馈社区**

```bash
# 如果某个 SQL 在新优化器下严重回退
# 1. 保存 EXPLAIN 输出
# 2. 保存 Profile 信息
# 3. 关注社区 Issue 或升级小版本
```

---

## 场景23：Doris 2.x 升级后部分 SQL 回退

### 场景描述

从 Doris 1.2 升级到 Doris 2.1 后，部分 SQL 执行变慢甚至报错。常见现象：`Only support single table query in the legacy planner`、`Unknown function`、`Type mismatch`。

### 排查思路

1. **对比升级前和升级后的 Plan**。
2. **检查行为变更列表**：Doris Release Notes 中的 Incompatible Changes。
3. **确认是否涉及废弃的特性和参数**。
4. **确认客户端驱动版本是否兼容**。

### 解决办法

**方案一：先走灰度 — 用 Observer FE 做验证**

```sql
-- 升级策略：
-- 1. 添加一台新版本 Observer FE
-- 2. 将部分只读流量切到该 FE 进行验证
-- 3. 确认无问题后再滚动升级其余 FE

ALTER SYSTEM ADD OBSERVER "new_version_fe:9010";
-- 验证后
ALTER SYSTEM DROP OBSERVER "new_version_fe:9010";
-- 再滚动升级 Master FE
```

**方案二：关键行为变更检查清单**

```sql
-- 1. 检查 enable_nereids_planner（2.0+ 默认 true，1.2 没有 Nereids）
SET enable_nereids_planner = false;  -- 如果老 SQL 依赖旧优化器

-- 2. 检查 Date/Datetime 类型行为
-- Doris 2.0 改变了日期格式的处理

-- 3. 检查 String/Varchar 行为
-- Doris 2.0 String 改为 Varchar(*)

-- 4. 检查 BITMAP/ARRAY 类型
-- 行为有微调
```

**方案三：回退参数以确保兼容**

```sql
-- 回退到与 1.2 更接近的行为
SET enable_nereids_planner = false;
SET enable_fold_constant_by_be = false;

-- 或全局设置
ADMIN SET FRONTEND CONFIG ("enable_nereids_planner" = "false");
```

**方案四：分批迁移**

```text
阶段1：观察期（2周）
  - 维持 1.x 集群运行
  - 2.x 集群同步导入数据（双写或副本导入）
  - 少量业务切换验证

阶段2：灰度期（2周）
  - 低优先级业务切换
  - 核心业务保留在 1.x
  - 监控对比

阶段3：全量切换
  - 所有业务切到 2.x
  - 1.x 保留 1 周做回退预案
```

---

## 场景24：建表时副本数过多导致写入放大

### 场景描述

表设置了 3 副本，集群 6 个 BE。每次 Stream Load，数据要写 3 份到不同 BE。写入吞吐只有预期的 1/3，且磁盘使用是预期 3 倍。实际上业务数据在 Kafka 有 3 副本保证，Doris 侧不需要 3 副本。

### 排查思路

1. **检查副本数**：`SHOW CREATE TABLE` 查看 `replication_num` 或 `replication_allocation`。
2. **确认数据可靠性需求**：上游是否有 Kafka/CDC 等保证。
3. **确认是否有其他高可用手段**：定时 Backup。

### 解决办法

**方案一：降低副本数**

```sql
-- 从 3 副本降为 2 副本或 1 副本
ALTER TABLE my_table SET ("replication_num" = "2");

-- 或修改默认副本数
ADMIN SET FRONTEND CONFIG ("default_replication_num" = "2");
```

**方案二：对于实时数仓场景（数据在 Kafka 有保留），使用 1 或 2 副本**

```sql
CREATE TABLE realtime_events (
    ...
) DUPLICATE KEY(...)
DISTRIBUTED BY HASH(...) BUCKETS 32
PROPERTIES (
    "replication_num" = "1"  -- Kafka 中已有 3 副本
);
```

**方案三：高级用法 — 按表重要性分级**

```sql
-- 核心表：3 副本
CREATE TABLE core_metrics (...) PROPERTIES ("replication_num" = "3");

-- 日志表：1 副本（丢了可重放）
CREATE TABLE raw_logs (...) PROPERTIES ("replication_num" = "1");

-- 中间表：1 副本
CREATE TABLE tmp_agg (...) PROPERTIES ("replication_num" = "1");
```

> **副本数决策公式**：副本数 × 写入吞吐 × 存储成本 = 总成本。上游保证 + 下游需求 决定副本数。

---

## 场景25：物化视图异步刷新带来的数据一致性窗口

### 场景描述

Doris 2.0+ 异步物化视图，基表 `orders` 已写入最新 1 小时数据，但查询物化视图 `mv_orders_hourly` 时看不到最新数据。业务需要"查询物化视图时数据不能落后超过 5 分钟"。

### 排查思路

1. **确认物化视图刷新策略**：`SHOW CREATE MATERIALIZED VIEW` 查看刷新间隔。
2. **检查上次刷新时间**：`SHOW MATERIALIZED VIEW STATUS` 或相关系统表。
3. **确认数据延迟窗口对业务的影响**。

### 解决办法

**方案一：缩短刷新间隔**

```sql
-- 从 1 小时改为 5 分钟
ALTER MATERIALIZED VIEW mv_orders_hourly
REFRESH ASYNC EVERY(INTERVAL 5 MINUTE);

-- 或者设置为定时刷新（如每小时的第 5 分钟）
ALTER MATERIALIZED VIEW mv_orders_hourly
REFRESH ASYNC SCHEDULE EVERY '5 * * * *';
```

**方案二：使用同步物化视图（Rollup）消除延迟**

```sql
-- 同步物化视图：基表写入即更新，零延迟
-- 但只支持单表聚合，灵活性有限
CREATE MATERIALIZED VIEW mv_order_sync
AS SELECT 
    user_id, 
    dt,
    COUNT(*) as cnt,
    SUM(amount) as total
FROM orders
GROUP BY user_id, dt;

-- 查询时 Doris 自动路由到同步物化视图（对用户透明）
SELECT user_id, SUM(amount) FROM orders WHERE dt = '2026-05-26' GROUP BY user_id;
-- 自动命中 mv_order_sync，无需修改 SQL
```

**方案三：监控 + 告警**

```sql
-- 监控物化视图刷新延迟
SELECT 
    mv_name,
    last_refresh_time,
    TIMEDIFF(NOW(), last_refresh_time) AS lag
FROM information_schema.materialized_views
WHERE TIMEDIFF(NOW(), last_refresh_time) > '00:10:00';

-- 如果延迟超过阈值，手动触发刷新
REFRESH MATERIALIZED VIEW mv_orders_hourly;
```

**方案四：查询时 UNION 基表最新数据**

```sql
-- 构造一个视图，结合物化视图的"确定性"和基表的"新鲜度"
CREATE VIEW v_orders_realtime AS
SELECT * FROM mv_orders_hourly WHERE dt < CURDATE()
UNION ALL
SELECT * FROM orders WHERE dt >= CURDATE();
-- 历史数据走物化视图，今天的数据走基表
```

---

## 附录A：调优参数速查表

### FE 关键参数 (fe.conf)

| 参数 | 默认值 | 建议值 | 说明 |
|------|--------|--------|------|
| `max_running_txn_num_per_db` | 1000 | 2000-5000 | 高并发导入时调大 |
| `max_partition_num_per_table` | 4096 | 按需 | 分区数上限 |
| `default_replication_num` | 3 | 1-3 | 新表默认副本数 |
| `enable_nereids_planner` | true (2.0+) | true | 新优化器，一般开启 |
| `qe_max_connection` | 1024 | 2048+ | 最大客户端连接数 |
| `broadcast_row_count_limit` | 15000000 | 按需调整 | Broadcast 右表行数阈值 |

### BE 关键参数 (be.conf)

| 参数 | 默认值 | 建议值 | 说明 |
|------|--------|--------|------|
| `mem_limit` | 90% | 75%-85% | BE 内存上限 |
| `max_cumulative_compaction_num_singleton_disk` | 10 | 5-10 | Cumulative Compaction 并发 |
| `compaction_mem_limit` | 10% | 10%-20% | Compaction 内存占比 |
| `storage_root_path` | - | 所有数据盘 | 数据存放路径 |
| `max_tablet_version_num` | 2000 | 2000-5000 | Tablet 版本数上限 |

### Session 级别参数

| 参数 | 建议值 | 说明 |
|------|--------|------|
| `exec_mem_limit` | 4GB-16GB | 单查询内存限制 |
| `query_timeout` | 300-600 | 查询超时（秒） |
| `enable_profile` | true | 开启 Profile 分析 |
| `enable_spill` | true | 允许溢写到磁盘 |
| `broadcast_row_count_limit` | 动态调整 | Broadcast 阈值 |

---

## 附录B：调优决策树

```
查询慢？
  ├─ 点查慢？ → 检查前缀索引 + BloomFilter + 行存
  ├─ 聚合慢？ → 检查数据模型(Aggregate/Unique) + 物化视图
  ├─ Join慢？  → 检查 Join 策略 + Colocate + 统计信息
  └─ 扫描慢？ → 检查分区裁剪 + 索引 + Compaction

导入慢？
  ├─ 单批次慢？ → 调大 timeout + exec_mem_limit
  ├─ 吞吐低？   → 增大攒批 + 开启 Group Commit
  └─ 延迟高？   → 开启 Merge-On-Write + 调优 Compaction

内存/OOM？
  ├─ 查询OOM？  → 限制 exec_mem_limit + 开启 Spill
  ├─ BE OOM？   → 调整 mem_limit + 检查 MemTracker
  └─ FE OOM？   → 清理分区/Tablet + 调大堆内存

集群不稳定？
  ├─ 节点倾斜？ → 均衡 Tablet + 优化分桶策略
  ├─ 磁盘不均？ → 配置多盘 + 均衡策略
  └─ 版本数高？ → 降低导入频率 + 加速 Compaction
```

# Flink Checkpoint 机制总结

## 1. 什么是 Checkpoint

Checkpoint 可以理解成 Flink 作业的**自动存档**。

它的作用是：

- 定期保存作业当前的状态
- 记录数据源已经处理到什么位置
- 当任务失败时，从最近一次成功的检查点恢复

一句话理解：

> Checkpoint = 状态快照 + 数据读取位置快照

---

## 2. 为什么需要 Checkpoint

Flink 是流式处理框架，任务通常会长期运行，数据会不断进来。

如果没有 checkpoint，任务一旦失败，就会出现两个问题：

- 内存里的状态丢失
- 不知道数据已经处理到哪里

典型场景：

- 实时订单金额累计
- 实时 PV / UV 统计
- 实时风控规则匹配
- Kafka 数据消费计算

这些场景都依赖状态，一旦任务挂掉，如果不能恢复，结果就会错。

---

## 3. Checkpoint 保存了什么

Checkpoint 主要保存两类信息：

### 3.1 状态 State

例如：

- `sum` 的累计结果
- `count` 的计数结果
- 去重集合
- 窗口中的中间结果
- 定时器相关状态

### 3.2 Source 的消费位置

例如：

- Kafka 的 offset
- 文件读取位置

这样任务恢复时，既能恢复状态，也知道从哪里继续读数据。

---

## 4. Checkpoint 的核心思想

Flink 的 checkpoint 本质上是：

> 在不停机的情况下，给整个流处理作业拍一张一致的状态快照

它基于 **Chandy-Lamport 分布式快照算法** 的工程化实现。

为了实现这个过程，Flink 在数据流里引入了一个特殊标记：

- `Checkpoint Barrier`

---

## 5. Barrier 是什么

Barrier 可以理解成数据流中的一个**分界标记**。

比如一条流原本是：

```text
a1, a2, a3, a4, a5
```

触发一次 checkpoint 后，可能变成：

```text
a1, a2, a3, [barrier-7], a4, a5
```

它表示：

- `barrier-7` 之前的数据，处理结果要算进第 7 次 checkpoint
- `barrier-7` 之后的数据，不算进这次 checkpoint，而算进下一次

所以 barrier 的作用就是：

- 在流中划分 checkpoint 边界
- 告诉下游算子“该保存状态了”

---

## 6. Checkpoint 执行流程

可以按下面 5 步理解：

### 6.1 触发检查点

JobManager 中的 `CheckpointCoordinator` 通知 Source：

- 开始一次新的 checkpoint

### 6.2 Source 注入 Barrier

Source 在自己的输出流中插入 barrier。

### 6.3 Barrier 向下游传播

Barrier 会像普通数据一样，沿着数据流一直传到下游各个算子。

### 6.4 算子保存状态

算子遇到 barrier 时，会对当前状态做快照保存。

### 6.5 全部确认后完成

所有需要参与的任务都成功保存状态并 ack 后，这次 checkpoint 才算成功。

---

## 7. 单输入流中的 Checkpoint

如果算子只有一个输入，逻辑比较简单。

例如：

```text
Kafka -> map -> keyBy -> sum -> sink
```

当 `sum` 算子看到 barrier 时，说明：

- barrier 前的数据已经全部处理完成
- 当前状态可以安全保存

这时候保存出来的状态就是一致的。

---

## 8. 多输入流为什么需要 Barrier 对齐

难点主要在多输入算子，比如：

```text
订单流 ----\
            join -> sink
支付流 ----/
```

如果 `join` 算子先收到订单流的 barrier，但还没收到支付流的 barrier，这时不能立刻保存状态。

原因是：

- 订单流已经推进到 checkpoint N
- 支付流还停留在 checkpoint N 之前

此时保存状态会导致快照不一致。

所以 Flink 会等待：

> 所有输入通道上的同一个 barrier 都到齐

这个过程就叫：

- `Barrier Alignment`
- 分界线对齐

---

## 9. Barrier 对齐是怎么做的

假设某个双输入算子：

- 左边 barrier 先到
- 右边 barrier 还没到

这时算子会：

1. 记录左边已经到达 barrier
2. 暂时阻塞左边 barrier 之后的新数据
3. 继续处理右边 barrier 之前的数据
4. 等右边 barrier 也到达
5. 两边都到齐后保存状态
6. 再继续处理之前缓存的数据

因此：

- 对齐可以保证 `EXACTLY_ONCE`
- 但会引入等待和缓存开销

---

## 10. 为什么对齐能做到 Exactly-Once

因为对齐保证了：

> 每个算子做快照时，所有输入都停在同一个 checkpoint 边界上

这样恢复时：

- 状态能恢复到某个一致时刻
- Source 也能从对应位置继续消费

最终从结果上看，每条数据只会正确影响状态一次。

注意：

Flink 内部状态做到 exactly-once，不代表外部系统天然 exactly-once。  
如果要实现端到端 exactly-once，sink 也要支持事务或幂等。

---

## 11. AT_LEAST_ONCE 和 EXACTLY_ONCE 的区别

### 11.1 EXACTLY_ONCE

特点：

- 默认语义
- 要求更严格
- 多输入算子需要 barrier 对齐
- 恢复后结果不重不漏

适合：

- 金额统计
- 订单数统计
- 去重
- 对结果准确性要求高的场景

### 11.2 AT_LEAST_ONCE

特点：

- 至少处理一次
- 允许重复
- 不会少，但可能多
- 一般不会做严格对齐

适合：

- 允许少量重复的指标统计
- 监控类场景
- 对精确性要求不高的场景

---

## 12. 为什么 AT_LEAST_ONCE 会导致 sum/count 出错

因为 `sum`、`count` 这种逻辑是**非幂等**的。

举例：

- 当前 `sum = 100`
- 来了一条金额 `+20`
- 状态已经更新成 `120`
- 任务此时失败
- 恢复后这条 `+20` 又被重新消费一次

最终结果可能变成：

- `140`

所以在 `AT_LEAST_ONCE` 下：

- 重复数据不只是“多来一条”
- 它会直接导致聚合结果错误
- 常见表现是 `sum` 偏大、`count` 偏大

---

## 13. 什么是 Unaligned Checkpoint

当系统发生严重背压时，barrier 对齐可能会非常慢。

原因是：

- 某些通道很快到达 barrier
- 某些通道很慢
- 快通道后续数据被迫缓存等待

为了缓解这个问题，Flink 引入了：

- `Unaligned Checkpoint`
- 非对齐检查点

它的核心思路是：

> 不再强等所有 barrier 对齐，而是把网络缓冲区中尚未处理的数据也一起保存到 checkpoint

这样做的好处：

- checkpoint 更不容易因为背压而超时

代价：

- checkpoint 文件更大
- 存储和恢复成本更高

注意：

- unaligned checkpoint 只适用于 `EXACTLY_ONCE`
- `max-concurrent-checkpoints` 必须是 `1`

---

## 14. Checkpoint、Savepoint 的区别

### 14.1 Checkpoint

特点：

- 自动触发
- 频率高
- 主要用于故障恢复
- 更强调速度和恢复能力

### 14.2 Savepoint

特点：

- 一般人工触发
- 主要用于运维操作
- 适合升级、迁移、修改作业

一句话记忆：

- `Checkpoint` 偏自动容错
- `Savepoint` 偏人工运维

---

## 15. 代码层面怎么设置语义

### 15.1 DataStream API

```java
env.enableCheckpointing(60000);
env.getCheckpointConfig().setCheckpointingMode(CheckpointingMode.EXACTLY_ONCE);
```

如果想改成至少一次：

```java
env.enableCheckpointing(60000);
env.getCheckpointConfig().setCheckpointingMode(CheckpointingMode.AT_LEAST_ONCE);
```

### 15.2 Flink SQL

```sql
SET 'execution.checkpointing.interval' = '60s';
SET 'execution.checkpointing.mode' = 'EXACTLY_ONCE';
```

如果想改成至少一次：

```sql
SET 'execution.checkpointing.interval' = '60s';
SET 'execution.checkpointing.mode' = 'AT_LEAST_ONCE';
```

---

## 16. Checkpoint 时长相关配置怎么理解

生产里经常会把“checkpoint 时长”说成一类配置，但实际上要分清楚：

- `interval`：多久触发一次 checkpoint
- `timeout`：一次 checkpoint 最长允许跑多久
- `min pause`：两次 checkpoint 之间至少间隔多久
- `duration`：一次 checkpoint 实际花了多久

其中：

- `interval`、`timeout`、`min pause` 是配置项
- `duration` 是运行结果，不是配置项

### 16.1 interval 是什么

`interval` 表示：

> 两次 checkpoint 触发之间的时间间隔

例如：

```sql
SET 'execution.checkpointing.interval' = '60s';
```

表示每隔 60 秒触发一次 checkpoint。

它决定了：

- checkpoint 做得有多频繁
- 故障后最多可能回退多少处理进度

间隔越短：

- 存档越频繁
- 故障恢复时回退越少
- 但系统开销越大

间隔越长：

- 开销越小
- 但故障时可能回退更多数据

### 16.2 timeout 是什么

`timeout` 表示：

> 一次 checkpoint 从开始到结束，最多允许执行多久

例如：

```sql
SET 'execution.checkpointing.timeout' = '5 min';
```

如果某次 checkpoint 超过这个时间还没完成，就会被判定失败。

### 16.3 min pause 是什么

`min pause` 表示：

> 上一次 checkpoint 完成后，至少要等多久才能开始下一次

例如：

```sql
SET 'execution.checkpointing.min-pause' = '30s';
```

它的作用是避免系统几乎一直处于 checkpoint 中。

典型场景：

- `interval = 1min`
- checkpoint 实际耗时 = `40s`
- `min pause = 30s`

那么一轮 checkpoint 结束后，不会立刻开始下一轮，而是至少再等 30 秒。

### 16.4 duration 是什么

`duration` 不是你设置的值，而是：

> 某次 checkpoint 实际执行耗时

它通常在 Flink Web UI 的 `Checkpoints` 页面查看。

重点看：

- `End to End Duration`
- `Alignment Duration`
- `Sync Duration`
- `Async Duration`
- `Start Delay`

### 16.5 这些时间参数之间是什么关系

可以这样理解：

- `interval` 决定“多久发起一次”
- `timeout` 决定“最晚多久必须结束”
- `min pause` 决定“两次之间至少空多久”
- `duration` 决定“这次实际跑了多久”

如果：

- `duration` 经常接近 `interval`

说明 checkpoint 太频繁，或者系统已经有性能瓶颈。

如果：

- `duration` 经常超过 `timeout`

说明 checkpoint 会频繁失败。

### 16.6 生产环境一般怎么设置

没有固定标准，通常按任务类型来定：

- 实时性高、状态不大：`10s ~ 30s`
- 常规实时任务：`30s ~ 1min`
- 大状态任务：`1min ~ 5min`

比较稳妥的起点通常是：

- 普通任务先用 `30s` 或 `1min`
- 大状态任务先用 `1min` 或 `2min`

### 16.7 一个实用的生产判断方法

先给一个初始值，然后观察 Web UI：

1. 看 `End to End Duration`
2. 看 `Alignment Duration`
3. 看 `State Size`
4. 看是否存在 BackPressure

经验上：

- 如果 checkpoint 平均耗时长期接近触发间隔，说明间隔偏激进
- 如果 `Alignment Duration` 很高，优先怀疑反压
- 如果 `Async Duration` 很高，优先怀疑状态落盘或远端存储慢

### 16.8 常见建议配置

#### Flink SQL

```sql
SET 'execution.checkpointing.interval' = '60s';
SET 'execution.checkpointing.timeout' = '5 min';
SET 'execution.checkpointing.min-pause' = '30s';
SET 'execution.checkpointing.max-concurrent-checkpoints' = '1';
```

#### DataStream API

```java
env.enableCheckpointing(60_000);
env.getCheckpointConfig().setCheckpointTimeout(5 * 60 * 1000L);
env.getCheckpointConfig().setMinPauseBetweenCheckpoints(30_000);
env.getCheckpointConfig().setMaxConcurrentCheckpoints(1);
```

### 16.9 一个面试可直接说的结论

“checkpoint 时长相关配置要区分 interval、timeout、min pause 和实际 duration。interval 决定多久触发一次，timeout 决定一次 checkpoint 最长能跑多久，min pause 用来避免连续 checkpoint 压垮系统，而 duration 是实际运行耗时，需要通过 Flink Web UI 观察。生产上通常从 30 秒到 1 分钟起步，再结合 duration、alignment time 和状态大小进行调优。”

---

## 17. 幂等写入、事务写入、2PC 是什么

### 16.1 幂等写入

幂等写入指：

> 同一条数据重复写多次，最终结果不变

例如：

- 按主键 upsert
- 按唯一键覆盖写入

幂等主要解决：

- 重试导致的重复写问题

### 16.2 事务写入

事务写入指：

> 一批数据要么全部成功，要么全部失败

事务主要解决：

- 只写成功一半的问题

### 16.3 2PC

2PC 是：

- `Two-Phase Commit`
- 二阶段提交

它是事务写入的一种经典实现方式。

过程分两步：

1. 预提交
2. 正式提交

在 Flink 中通常表现为：

- 先把数据写入 sink 的临时事务
- checkpoint 成功后再正式提交
- checkpoint 失败则不提交

一句话理解：

- 幂等：重复写不怕
- 事务：写一半不行
- 2PC：事务写入的一种实现机制

---

## 18. Doris 作为 Sink 是否支持 Exactly-Once

支持，但要分情况。

通常情况下：

- Doris Connector 可以结合 Flink checkpoint 和 2PC 支持 exactly-once

前提包括：

- Flink 开启 checkpoint
- checkpoint 模式为 `EXACTLY_ONCE`
- Doris sink 开启事务能力
- 任务从 checkpoint / savepoint 恢复

如果采用某些 batch 模式，则通常不能保证 exactly-once，只能做到：

- `AT_LEAST_ONCE`
- 或依赖主键幂等做兜底

---

## 19. 电商场景理解 Checkpoint

场景：

- Kafka 中有订单流
- Flink 对订单金额按用户做实时累计
- 最终写入 Doris

处理逻辑：

```text
Kafka -> Flink sum(amount) -> Doris
```

### 18.1 使用 EXACTLY_ONCE

- Checkpoint 保存用户累计金额状态
- 同时保存 Kafka offset
- 任务失败后从最近 checkpoint 恢复
- 同一笔订单不会被重复累加

结果：

- 实时金额统计准确

### 18.2 使用 AT_LEAST_ONCE

- 失败恢复后部分订单可能会重复消费
- `sum(amount)` 可能重复累加

结果：

- 金额偏大
- 指标不准

因此对于金额、订单数、去重这类业务，通常更适合：

- `EXACTLY_ONCE`

---

## 20. 高频面试问答

### 19.1 什么是 Checkpoint

Checkpoint 是 Flink 的一致性快照机制，用于保存状态和消费位置，实现故障恢复。

### 19.2 Barrier 是什么

Barrier 是插入数据流中的检查点边界标记，用来划分哪些数据属于当前 checkpoint。

### 19.3 为什么需要 Barrier 对齐

因为多输入算子必须在所有输入都推进到同一个 checkpoint 边界时才能保存一致状态。

### 19.4 AT_LEAST_ONCE 和 EXACTLY_ONCE 区别

- `AT_LEAST_ONCE`：可能重复
- `EXACTLY_ONCE`：不重不漏

### 19.5 为什么 sum/count 在 AT_LEAST_ONCE 下会出错

因为聚合逻辑不是幂等的，重复回放会导致重复累加，结果偏大。

### 19.6 2PC 是什么

2PC 是二阶段提交，是事务写入的一种实现方式，常用于 sink 端 exactly-once。

### 19.7 Checkpoint 和 Savepoint 区别

- checkpoint 用于自动故障恢复
- savepoint 用于人工升级迁移

---

## 21. 最后总结

记住下面 8 句话基本就够了：

1. Checkpoint 是 Flink 的自动存档机制。
2. 它保存的是状态和 source 消费位置。
3. Barrier 是 checkpoint 的边界标记。
4. 多输入算子要靠 barrier 对齐来保证一致性。
5. `EXACTLY_ONCE` 适合准确统计场景。
6. `AT_LEAST_ONCE` 可能导致 sum/count 重复累加。
7. 背压严重时可以考虑 unaligned checkpoint。
8. sink 端要实现端到端 exactly-once，通常需要事务或幂等能力。

---

## 22. 参考资料

- Flink Checkpointing 文档  
  <https://nightlies.apache.org/flink/flink-docs-master/docs/dev/datastream/fault-tolerance/checkpointing/>

- Flink Fault Tolerance 文档  
  <https://nightlies.apache.org/flink/flink-docs-stable/docs/learn-flink/fault_tolerance/>

- Flink 配置文档  
  <https://nightlies.apache.org/flink/flink-docs-release-2.1/zh/docs/deployment/config/>

- Doris Flink Connector 文档  
  <https://doris.apache.org/docs/4.x/ecosystem/flink-doris-connector/>

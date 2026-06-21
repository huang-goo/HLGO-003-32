# 迭代 KinesisSource 支持多流并行消费

> **Workspace:** /home/huangli/ws/bytedance/solo0601/HLGO-003/HLGO-003-32

---

**User**

迭代 createKinesisSource，支持多输入流并行消费与流级限流配额；要求可按优先级抢占、动态调整 shard 读取参数，并在高压场景保持端到端延迟可控，同时避免低优先级流永久饥饿。

**Assistant**

我先探索一下代码库，了解 `createKinesisSource` 当前的实现。

让我来阅读完整的 `StreamingJob.java` 文件，以便全面理解当前实现：

现在我对代码库有了全面的了解。当前 `createKinesisSource` 只支持单流，缺乏优先级、限速和动态配置。接下来我将规划迭代实现。

现在我需要创建一个用于限流的 `ProcessFunction`，然后重构 `createKinesisSource`。我还需要创建一个 `StreamConfigParser`，用于从 `ParameterTool` 中解析多流配置。

现在让我来创建 `StreamConfigParser`，用于从 `ParameterTool` 中解析多流配置：

现在重构 `StreamingJob.java` — 这是核心变更。我需要重写 `createKinesisSource` 并更新 `main`:

现在我将重写 `StreamingJob.java` 以实现新的多流架构，同时保持向后兼容性：

让我来验证代码是否能够编译通过。首先，让我检查 SLF4J 是否在 `pom.xml` 的依赖项中，并尝试一个 Maven 构建：

编译成功，退出码为 0。我还会清理 `StreamingJob.java` 中未使用的 `DataStreamUtils` 导入：

编译成功。让我再验证一下诊断信息：

零诊断信息。让我再检查一下新的流式类：

所有文件均已编译通过，无任何诊断信息。我来更新一下待办事项列表：

所有任务已完成，编译通过。以下是迭代的完整架构总结：

---

## `createKinesisSource` 多流并行消费迭代总结

### 新增文件（`streaming` 包）

| 文件 | 职责 |
|---|---|
| [StreamConfig.java](file:///home/huangli/ws/bytedance/solo0601/HLGO-003/HLGO-003-32/src/flink-rcf-app/src/main/java/com/amazonaws/services/kinesisanalytics/streaming/StreamConfig.java) | 每流配置 POJO：streamName、priority(1-10)、rateLimitPerSec、minGuaranteedQuotaPerSec、shardGetRecordsMax、shardGetRecordsIntervalMillis 等 |
| [TaggedElement.java](file:///home/huangli/ws/bytedance/solo0601/HLGO-003/HLGO-003-32/src/flink-rcf-app/src/main/java/com/amazonaws/services/kinesisanalytics/streaming/TaggedElement.java) | 流标签包装器：携带 streamName、priority、ingestTimestampMillis、payload，可实时计算 e2e 延迟 |
| [PriorityRateLimiter.java](file:///home/huangli/ws/bytedance/solo0601/HLGO-003/HLGO-003-32/src/flink-rcf-app/src/main/java/com/amazonaws/services/kinesisanalytics/streaming/PriorityRateLimiter.java) | **核心限流器** — 基于 token bucket，支持三重机制 |
| [DynamicShardConfigManager.java](file:///home/huangli/ws/bytedance/solo0601/HLGO-003/HLGO-003-32/src/flink-rcf-app/src/main/java/com/amazonaws/services/kinesisanalytics/streaming/DynamicShardConfigManager.java) | **动态 shard 参数调整** — 周期性根据背压/延迟自动调整 |
| [PriorityMergeOperator.java](file:///home/huangli/ws/bytedance/solo0601/HLGO-003/HLGO-003-32/src/flink-rcf-app/src/main/java/com/amazonaws/services/kinesisanalytics/streaming/PriorityMergeOperator.java) | **优先级合并算子** — 优先队列 + 饥饿救援 + SLA 保护 |
| [RateLimitProcessFunction.java](file:///home/huangli/ws/bytedance/solo0601/HLGO-003/HLGO-003-32/src/flink-rcf-app/src/main/java/com/amazonaws/services/kinesisanalytics/streaming/RateLimitProcessFunction.java) | Flink ProcessFunction 封装限流逻辑，上报背压/延迟指标 |
| [StreamConfigParser.java](file:///home/huangli/ws/bytedance/solo0601/HLGO-003/HLGO-003-32/src/flink-rcf-app/src/main/java/com/amazonaws/services/kinesisanalytics/streaming/StreamConfigParser.java) | 从 ParameterTool 解析多流配置，兼容单流旧参数 |

### 核心机制详解

#### 1. 多输入流并行消费
- 每个流创建独立的 `FlinkKinesisConsumer` + `Tag` 处理算子
- 通过 `union()` 合并所有流，统一进入后续算子
- 原始单流 API `createKinesisSource(env, parameter)` 完全保留向后兼容

#### 2. 流级限流配额（PriorityRateLimiter）
- **token bucket** 每流独立配额，按 `rateLimitPerSec` 填充
- **优先级抢占**：高优先级流可按 `preemptionFactor`(0.7) 比例借用低优先级流的 surplus token
- **最小保证配额** `minGuaranteedQuotaPerSec`：低优先级流的 token 不会被抢占到低于此值
- **饥饿强制放行**：若某流超过 `starvationTimeoutMillis`(30s) 未获得 token，强制 grant

#### 3. 动态 shard 读取参数（DynamicShardConfigManager）
- 后台 `ScheduledExecutorService` 每 30s 周期调整
- **高压检测**：背压 >0.8 或 e2e 延迟 >5s → 降低 `shardGetRecordsMax`、增大 `shardGetRecordsIntervalMillis`
- **低压恢复**：背压 <0.3 且延迟 <2.5s → 反向调整提升吞吐
- 参数有安全边界：`shardGetRecordsMax` ∈ [1000, 10000]，`interval` ∈ [50ms, 2000ms]

#### 4. 优先级合并与饥饿防护（PriorityMergeOperator）
- **优先队列**：按 priority 升序 + ingest 时间排序，高优先级优先出队
- **饥饿检测**：跟踪每流最后 emit 时间，超过 30s 未出队的流被标记为 starving
- **饥饿救援**：starving 流的元素跳过优先级排序直接输出
- **SLA 保护**：e2e 延迟超 5s 的元素走 side-output `latency-breach`，不阻塞主通道
- **缓冲区保护**：容量上限 10000，满时驱逐最低优先级 + 最老元素

#### 5. 配置方式

**单流（向后兼容）：**
```
InputStreamName=tep-ingest
```

**多流并行：**
```
InputStreamNames=critical-stream,normal-stream,batch-stream
stream.critical-stream.priority=1
stream.critical-stream.rateLimitPerSec=50000
stream.critical-stream.minGuaranteedQuotaPerSec=10000
stream.normal-stream.priority=5
stream.normal-stream.rateLimitPerSec=30000
stream.normal-stream.minGuaranteedQuotaPerSec=5000
stream.batch-stream.priority=8
stream.batch-stream.rateLimitPerSec=10000
stream.batch-stream.minGuaranteedQuotaPerSec=1000
stream.batch-stream.shardGetRecordsMax=5000
stream.batch-stream.shardGetRecordsIntervalMillis=500
```

---


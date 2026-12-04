# cmd/consumer 内存管理与条件式 Spool 设计方案

- **Status**：Draft
- **Date**：2026-11-29

## 问题分析

`cmd/consumer` 通过有界通道连接 `source -> decode.Group -> Conductor -> Writer` 四级流水线。结合当前代码结构，高内存占用的直接诱因来自发送停等、源头缺少细粒度控流以及局部结构性阻塞：

1. **下游刷写小批停等放大内部囤积**
   - [Conductor.flush](../../cmd/consumer/conductor/conductor.go#L641-L679) 每轮最多攒取 `roundRows = 1024` / `roundBytes = 2 MiB`，交由 [Writer.writeBatch](../../cmd/consumer/writer/writer.go#L340-L400) 后在 `<-flushed` 上同步等待整批完全落盘再进入下一轮。
   - 只要同批中存在一条慢 SQL 或热点行，[mysql.Sink](../../downstreamadapter/sink/mysql/sink.go#L224-L317) 的其余并行 worker 就会空转等待，写入吞吐受阻并直接拉长已解码事件在 `Conductor.pendingDML` 中的滞留时间。

2. **源头缺少按分区 / 按表的细粒度控流**
   - **Kafka 跨分区水位偏斜**：当个别慢分区滞后并拖住全局 `watermark` 时，领先分区的数据仍持续进入 `Conductor.pendingDML`；直接停读整个 `source` 会使慢分区失去推进机会而死锁。
   - **Cloud Storage 同版本多表聚集**：[storageReader.Read](../../cmd/consumer/source/storage.go#L510-L538) 目前在 `TableVersion` 切换或整轮扫描完成后才推进水位，同一 `TableVersion` 下的多张表会共同滞留内存直至版本边界。

3. **单行解码对象膨胀与不可反压的结构性积压**
   - MQ 单行解码默认分配 `chunk.InitialCapacity`（32 槽）chunk，进入 [Writer.AddDML](../../cmd/consumer/writer/writer.go#L137-L165) 前长期以单行形态占用堆空间。
   - 部分场景下即使启用源头控流也无法解除内存压力（若停止拉取输入则会形成自死锁）：
     - Kafka 所有领先分区暂停后，最慢分区自身在下一个 `ResolvedTs` 到达前已积满内存（单分区超大事务或长时间未收到水位）；
     - [pulsarReader](../../cmd/consumer/source/pulsar.go#L155-L185) 通过单个多分区 `Consumer` 订阅全部分区，当前无法单独暂停领先分区；
     - Simple 协议大量缺少表结构的 DML 先行到达并停留在 `Conductor.waiting`，必须继续读取输入流以获取后续 `Bootstrap`/`DDL`；
     - Storage 单张表在一个 `TableVersion` 下存在大量跨 dispatcher 或跨日期、且 `CommitTs` 交错的数据文件。

## 方案设计

### 目标与非目标

- **目标**：在不引入常态磁盘写放大、且不引发分区饥饿死锁的前提下，控制 `cmd/consumer` 进程内存上界并释放 `mysql.Sink` 并发吞吐。
- **非目标**：不提供跨进程重启恢复；本地 Spool 仅作临时暂存，不作为上游 offset 提交凭据（offset 确认严格受限于 `Writer` 持久化后的 checkpoint）。

### 四步改造路线（按收益排序）

#### 1. `Writer` 改为异步流式下推（第一优先级）

- 去掉 [Writer.writeBatch](../../cmd/consumer/writer/writer.go#L340-L400) 中每轮 `<-flushed` 的同步阻塞，消除小批停等对 `mysql.Sink` 并发度的限制。
- 由 `Writer` 维护轻量级在途追踪（在途最小 `CommitTs` 与在途字节总数），行去重后直接异步调用 `target.AddDMLEvent(dml)`。
- 仅在在途字节总数达到背压上限时等待部分在途回调完成；执行 [Writer.WriteDDL](../../cmd/consumer/writer/writer.go#L214-L256) 前同步等待前序在途 DML 全部 `PostFlush` 完成，保持 `DDL Barrier` 语义不变。

#### 2. `Conductor` 内存配额、Kafka 分区反压与 Storage 按表排空（第二优先级）

该层全部在内存中执行，常态零磁盘 I/O：

- **单协程记账与阈值**：由 `Conductor` 单协程无锁统计 `pendingDML`（`Rows.MemoryUsage()`）与 `waiting` 原始消息字节数；暴露单一配置项 `--memory-quota`（如默认 `1 GiB`，`0` 表示关闭），内部派生反压高水位 `high = 75%`、恢复低水位 `low = 50%` 与 Spool 触发阈值 `spill = 85%`。
- **Kafka 按分区反压（`PartitionPauser`）**：
  - 在 `cmd/consumer/source` 定义可选接口：
    ```go
    type PartitionPauser interface {
        PausePartitions(partitions []int32)
        ResumePartitions(partitions []int32)
    }
    ```
  - [kafkaReader](../../cmd/consumer/source/kafka.go#L115-L150) 通过 `franz-go` 的 `kgo.Client.PauseFetchPartitions` / `ResumeFetchPartitions` 实现该接口。
  - **防死锁不变量**：当内存达到 `75%` 时，仅暂停 `partitionWatermarks[p] > c.watermark` 的领先分区（水位全部相等时保留最少积压分区），**始终保持推住当前全局水位的最慢分区活跃**；内存回落至 `50%` 以下后恢复已暂停分区。
- **Storage 按 `(TableVersion, Table)` 边界提前排空**：
  - `storageReader` 按 `(TableVersion, Schema, Table)` 顺序派发文件；当同一 `TableVersion` 下某张表的最后一份 DML 文件读取完成时，发出该表的完成边界信号，让 `Conductor` 立即将该表数据刷往下游，消除同版本多表叠加滞留。

#### 3. 前置同表同事务行合并（第三优先级，按压测结果决定）

- 若大流量压测与 `pprof` 显示单行 32 槽 chunk 在 `Conductor.pendingDML` 阶段仍占堆大头，则在 [Conductor.queueDML](../../cmd/consumer/conductor/conductor.go#L495-L520) 对相邻同表、同 `CommitTs`、同 schema 的行提前合并，减少单行在排队期间的对象开销。

#### 4. 基于 `pkg/sink/spool` 的条件式 Block Spool（第四优先级，仅结构性阻塞兜底）

当源头控流与加速仍无法抑制内存增长时，仅在特定条件下启用基于磁盘的 `pkg/sink/spool`：

- **严格激活门槛（需同时满足）**：
  1. `bufferedBytes >= 85% * memoryQuota`；
  2. 源未实现 `PartitionPauser`，或所有可暂停的领先分区均已暂停而最慢分区仍在继续推高内存。
- **懒初始化实现常态零盘开销**：
  - 进程启动时不创建临时目录与 segment 文件，直到首次跨过上述门槛才懒初始化 [pkg/sink/spool.Spool](../../pkg/sink/spool/spool.go#L223-L290) 实例；常态下零磁盘写入与序列化成本。
  - 复用 `pkg/sink/spool` 的多 segment 滚动、`--spool-disk-quota` 配额控制、引用计数回收与后台 `runSegmentReclaimer` 文件清理。
- **对 `pkg/sink/spool` 的最小适配**：
  - 当前 `Spool` 对外仅提供 `[]*common.Message` 编解码接口，且 [WithMemoryRatio](../../pkg/sink/spool/spool.go#L144-L159) 在传 `0` 时会回退默认值 `0.2`。
  - 需要在 `Spool` 上增加裸字节块强制落盘与读取方法（如 `TryEnqueueBlob` 与 `LoadBlob`），直接复用内部 [appendBlobLocked](../../pkg/sink/spool/spool.go#L776-L801)、底层文件 `ReadAt` 与 [Release](../../pkg/sink/spool/spool.go#L698-L732)，避免在 consumer 侧做无意义的 `common.Message` 伪装或重复维护 segment 生命周期。
- **块级暂存与回载回收**：
  - 仅挑选 `commitTs > effectiveWatermark()` 的冷行，按表聚合成 `2–4 MiB` 的 [BatchDMLEvent](../../pkg/common/event/dml_event.go#L241-L257) 字节块（或超额 `waiting` 原始消息字节）写入 `Spool`；内存仅保留几十字节的轻量句柄：
    ```go
    type spilledBlock struct {
        tableID     int64
        tableInfo   *common.TableInfo
        minCommitTs uint64
        maxCommitTs uint64
        entry       *spool.Entry
        rowCount    int
    }
    ```
  - 当 `effectiveWatermark() >= minCommitTs`（或对应 DDL 到达需排空表前 DML）时，按 `minCommitTs` 顺序通过 `LoadBlob` 读回并发入 `tableQueue`，随即调用 `spool.Release(entry)` 释放引用；当 `spool-disk-quota` 触顶时直接 fail-fast 退出；进程退出 `defer` 调用 `spool.Close()` 清理工作目录。

## 风险与验证

- **主要风险**：
  - *误暂停最慢分区导致水位停滞*：强制不变量保证最低水位所在集合中至少保留活跃分区，配合进度日志观测各分区暂停持续时间。
  - *频繁触发临界抖动*：`75%` 触发、`50%` 恢复、`85%` 激活 Spool，通过滞回区间抑制震荡。
- **验证场景**：
  - **下游异步流式压测**：验证 `Writer` 异步下推下 `mysql.Sink` worker 并发度提升与堆驻留下降。
  - **Kafka 分区偏斜 + `-race`**：模拟 1 个慢分区与多个快分区，确认领先分区暂停、全局水位正常推进且进程内存稳定在 `--memory-quota` 内。
  - **Storage 多表同版本测试**：验证单表完成即刻刷写，不等待版本切换。
  - **条件式 Spool 边界**：常态运行无 spool 目录与文件创建；注入结构性积压触发 `85%` 后校验零丢失、零乱序、segment 自动回收以及超出 `--spill-disk-quota` 时的 fail-fast 行为。
- **待确认决策**
  1. Pulsar 分区偏斜场景：直接依靠第 4 步条件式 `Spool` 兜底，还是将 `pulsarReader` 拆分为每分区独立 `Consumer` 以支持 `PartitionPauser`？
  2. 实施节奏：先完成第 1、2 步并依据压测表现决定后续步骤，还是连同第 3、4 步连续推进？

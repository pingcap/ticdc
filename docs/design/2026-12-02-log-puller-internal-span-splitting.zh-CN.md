# Log Puller 内部 Span 拆分设计

本文介绍当前已经实现的 server 级内部拆分机制，对应的[英文设计文档](2026-12-02-log-puller-internal-span-splitting.md)保留不变。

一次订阅原本覆盖一个完整的表 key 范围。开启本功能后，puller 可以把这个范围拆成多个内部子 span，各自维护 Region 状态和事件处理路径，再把数据和消费进度汇总到原始订阅。调用方继续使用原来的订阅 ID、数据消费回调和 resolved ts 回调。

## 1. 背景与范围

有些表受业务约束，无法在 maintainer 层拆成多个 dispatcher，但单次订阅仍可能覆盖大量 TiKV Region。提出本设计时的业务场景约有 150 万 Region、200 MB/s 流量，并伴随持续的 puller resolved-ts lag。这些数字用于说明需求背景，尚未作为当前实现的压测验收结果。

原先，一个 `subscribedSpan` 维护整个订阅范围的 RangeLock、事件缓存和一个 dynstream path。一次异步消费尚未完成时，这条事件路径需要等待；计算整个 span 的进度时，也需要处理该范围内的 Region 状态。拆成多个子 span 后，每片涉及的 Region 更少，某一片等待消费完成时，其他片仍可继续处理。

本功能由 `logservice/logpuller` 负责。maintainer 的 dispatcher 调度、EventStore 的订阅身份与存储组织、TiKV 数据 scan、scan admission，以及下游事务处理继续沿用现有机制。各子 span 共用 client 的内存配额和 Region 请求调度资源。

拆分不会减少 Region 总数或流量。原始订阅的 resolved ts 仍由最慢的子 span 决定，也不承诺吞吐量随子 span 数量成比例增长。

## 2. 配置

公开配置由 [`PullerSplitConfig`](../../pkg/config/puller.go) 定义，示例见 [`server.toml`](../../server.toml)：

```toml
[puller]
enable-span-split = false
region-threshold = 500000
region-count-per-span = 100000
```

| 配置项 | 含义 |
| --- | --- |
| `enable-span-split` | 是否在初始化订阅时统计 Region 并决定是否切分，默认关闭。 |
| `region-threshold` | 原始订阅的 Region 数量严格大于此值时才切分，等于此值时保持原始 span。 |
| `region-count-per-span` | 选择边界时，每个内部 span 的目标 Region 数量，最后一片可以更小。 |

两个数量参数必须大于 0，且 `region-count-per-span` 不能大于 `region-threshold`。即使开关关闭，也会校验这些参数。

`subscriptionClient` 在构造时复制配置，随后用它处理新建订阅。配置作用于该 server 上使用此 client 的所有 changefeed，不放在 changefeed 配置或 `[debug.puller]` 中。各 server 应保持配置一致，避免订阅迁移后采用不同策略。已存在的订阅不会动态调整子 span 数量和边界。

这是一项 server 资源使用策略：调用方的订阅范围和输出约定保持不变，本地 Region 状态管理的粒度发生变化。公开开关、触发阈值和每片目标值分别控制是否启用、何时启用以及拆分规模。

开启功能并使用默认值时，50 万 Region 保持一个 span，150 万 Region 拆成 15 个内部 span。规则针对每次 `Subscribe` 调用，原始范围也可以只是表的一部分。

## 3. 订阅模型与 ID

| 对象 | 作用 |
| --- | --- |
| `logicalSubscription` | 表示调用方的一次订阅，通过原始 ID 协调初始化、激活和取消。 |
| `subscribedSpan` | 保存一个 key 范围的 Region RangeLock、事件缓存、startTs 和回调；注册后的实例负责接收 Region 事件。 |
| `spanSplitPlan` | 统计原始范围内的 Region 数量，保留候选子 span 边界。 |
| `splitSubscription` | 管理全部子 span，转发数据、汇总消费完成后的进度，并协调清理。 |

`logicalSubscriptions` 保存“原始订阅 ID → `logicalSubscription`”。从排队、规划到激活和停止，map 中始终是同一个对象。初始化阶段没有额外的 pending map，激活时也不需要把订阅从一组登记迁移到另一组登记。

现有的 `spanRegistry` 保存实际接收 Region 事件的 span。未拆分时登记原始 span；拆分后只登记各个子 span，原始 `subscribedSpan` 保留调用方的完整范围、回调和取消标记。

例如，调用方的原始 ID 是 100，内部子 span 可以使用 101～115。调用方仍然通过 `Unsubscribe(100)` 取消整个订阅。所有子 span 都分配新 ID，第一片也不复用原始 ID。

调用方和子 span 均通过 `AllocSubscriptionID` 申请 ID。它使用包级别的 `atomic.Uint64`，同一进程中的多个 client 实例共享这个分配器。EventStore 和 DDL fetcher 的生产调用路径也使用它，因此内部和外部的并发申请不会冲突，同一组子 span 的 ID 不要求连续。

这个保证的前提是传给 `Subscribe` 的 ID 来自该分配器；直接自行指定整数不在这个保证之内。

## 4. 初始化与 Region 调度

```mermaid
flowchart TD
    A[Subscribe 登记逻辑订阅] --> B[subscriptionCh]
    B --> C[handleSubscriptions 执行初始化]
    C --> D{是否开启拆分}
    D -->|否| E[选择原始 span]
    D -->|是| F[统计 Region 并记录候选边界]
    F --> G{数量是否超过阈值}
    G -->|否| E
    G -->|是| H[选择内部子 span]
    E --> I[激活全部选定的 span]
    H --> I
    I --> J[提交普通 rangeTask 到 rangeTaskCh]
    J --> K[复用 Region 发现与请求调度]
```

`Subscribe` 先登记逻辑订阅，再进入初始化队列。开关开启或关闭时，初始化均异步执行。`subscriptionCh` 容量为 1024，`handleSubscriptions` 最多同时执行 1024 个初始化任务；队列满时会对 `Subscribe` 施加背压。

选定 span 后，`activate` 先注册全部事件路径和 Region 状态，再提交初始 Region 调度任务。每个子 span 继承原始订阅的 startTs、BDR 过滤标记、基础 scan 优先级、resolved-ts 推进间隔和优先级策略的 lag 阈值。

初始化器为每个实际注册的 span 提交普通 `rangeTask`。`handleRangeTasks` 只对这些具体范围发现 Region、调度请求，不包含 `logicalSubscription` 字段或切分规划分支。它的并发上限与初始化任务的上限独立。

### 4.1 Region 遍历与边界选择

`forEachRegion` 使用 `RegionCache.BatchLoadRegionsWithKeyRange`，每批最多加载 1024 个 Region。它按 key 顺序遍历连续覆盖范围，遇到空洞或加载错误时重试，并检查 context 和订阅停止状态。规划阶段通过回调统计数量，调度阶段通过回调创建 Region 请求。

`spanSplitPlan` 中几个字段的职责如下：

| 字段 | 含义 |
| --- | --- |
| `originalSpan` | 原始完整范围及其 TableID、KeyspaceID，规划期间保持不变。 |
| `startKey` | 下一片候选 span 的起点。 |
| `regionCount` | 已遍历的 Region 数量。 |
| `spans` | 已生成的候选子 span。 |

每累计 `region-count-per-span` 个 Region，规划器就复制边界 key，显式构造一个新的 `TableSpan`。最后一个 Region 可能超出原始范围，需要用原始 EndKey 截断。遍历完成后，`finish` 根据总数返回原始范围，或者候选子 span 加上最后的尾片。

当前算法按目标数量装满各片，最后一片可能很小。例如 1,500,001 个 Region、每片目标 100,000 时，会得到 15 片各 100,000 个 Region，加一片只有 1 个 Region 的尾片，尚未实现把总数相对均分到 16 片。

相对均分需要先知道总数，再选择边界。可以保存全量 Region 列表，也可以先计数、再遍历一次选边界，分别付出临时内存或额外遍历的成本。这两种均分方式均未在当前版本实现。

边界在初始化后固定。遍历得到的 Region 数量是当时观测的结果，并不是冻结 TiKV 拓扑的事务快照。后续 Region split 或 merge 会改变各片覆盖的 Region 数量，但不会触发重新规划。

规划器额外保留的是候选边界，不是全量 Region 列表。不过底层接口仍会填充共享 RegionCache，不能据此认为整体内存只与子 span 数量有关。

规划完成后，正常请求调度还会遍历各个选定范围。因此，开启本功能会额外增加一次完整的 Region 元数据遍历，即使最终没有超过阈值也有这项成本。这次遍历不执行 TiKV 数据 scan。

maintainer 的 [`regionCountSplitter`](../../maintainer/split/region_count_splitter.go) 使用 `LoadRegionsInKeyRange`，由 client-go 循环分批加载并汇总全量 Region 列表，再按下标选取均分边界。puller 直接使用批量接口，复用已有遍历过程，无需在规划器中额外汇总全量 Region 列表。两种接口都需要遍历 Region 元数据。

## 5. 数据消费与总水位推进

### 5.1 各片独立处理，使用原始 consumer

每个子 span 拥有自己的 RangeLock、KV 缓存和 dynstream path。不同 path 可以独立排序、处理和等待消费完成，但不代表每个子 span 都有一个专属事件处理线程。

子 span 的数据回调进入 `splitSubscription.consume`，再调用原始 consumer。`consumeMu` 只串行化 consumer 的调用，在 consumer 返回时释放，不会一直持有到异步消费完成。

现有 consumer 约定保持不变：

- 返回 `true`：事件处理器等待完成回调，之后才能报告该批进度并唤醒本片事件路径。
- 返回 `false`：事件处理器可以立即完成该批处理。

因此，A 片等待异步消费完成时，B 片可以继续处理另一批数据。如果原始 consumer 的同步调用本身很慢，仍会占用 `consumeMu`，拖慢其他片的调用。

所有子 span 继续使用原来的 EventStore consumer 和存储身份，没有为它们新增 EventStore DB 分片或 dispatcher。

### 5.2 每个拆分订阅只有一个协程推进总水位

子 span 通过原有 `advanceResolvedTs` 回调调用 `splitSubscription.updateProgress`。对于异步消费的批次，事件处理器会在 consumer 完成之后调用它。

`updateProgress` 只在 `mu` 下更新本片的消费进度，再向容量为 1 的 `progressCh` 发送非阻塞通知。最新进度保存在子 span 状态中，通知不携带时间戳。队列中已有通知时可以合并后续通知，但不会丢弃最新状态；这里也不合并数据批次和消费完成回调。

全部子 span 注册完成后，每个 `splitSubscription` 启动一个水位推进协程。它的 `run` 循环接收通知，调用 `advanceResolvedTs` 计算最小值并执行原始回调。未拆分的订阅不创建这个协程。

```text
子 span 消费完成
    → 更新本片进度
    → 非阻塞通知 progressCh
    → 返回并唤醒本片事件路径

水位推进协程收到通知
    → 检查全部子 span 是否就绪
    → 计算最小消费进度
    → 必要时调用原始订阅的水位回调
```

子 span 的完成回调不再负责计算总水位或执行原始水位回调。即使原始水位回调正在执行，其他子 span 仍可以记录进度并继续自己的处理。

汇总使用的是消费完成后的进度，不直接读取 RangeLock 或 debug 信息中的子 span resolved ts。每片进度初始为 startTs，`ready=false`；第一次报告后置为 `ready=true`。所有片都至少报告一次，才向原始订阅输出总水位。

```text
A=1200，B=1300，C=1400 → 对外报告 1200
B 推进到 1500         → 总水位保持 1200
A 推进到 1250         → 对外报告 1250
```

单片进度只增不减。第一次汇总结果可以等于 startTs，此后的报告必须大于上一次结果。最后报告过的总水位及原始回调都只有水位推进协程访问，因此不再需要 `advanceMu` 来保证通知顺序。

通知合并允许跳过中间时间戳；全部片就绪后，下一次计算读取最新状态并报告其最小值。没有额外的轮询周期或定时等待，但异步通知和协程调度仍有成本。

## 6. Region split、merge 与范围正确性

子 span 按左闭右开的 key 范围连续覆盖原始订阅，彼此不重叠。每个 Region 请求都使用“Region 范围与所属子 span 范围的交集”，并通过 TiKV `ChangeDataRequest.StartKey/EndKey` 传递该范围。

例如 A 为 `[a,m)`，B 为 `[m,z)`，之后 merge 得到 Region R=`[h,t)`，横跨两片。两个请求如下：

| 子 span | Region ID | 请求范围 |
| --- | --- | --- |
| A | R | `[h,m)` |
| B | R | `[m,t)` |

key=`m` 只属于 B。协议依赖 TiKV 根据请求范围过滤事件。puller 按 `(subscriptionID, regionID)` 跟踪状态和路由响应，同一个 Region ID 可以同时对应不同订阅 ID 的独立请求。

Region 恢复过程保留原来的子 span 归属，在重新发现 Region 时再次计算交集。汇总层没有增加数据去重机制，继续沿用现有重试语义。

## 7. 创建、取消与删除的协调

### 7.1 激活与取消使用同一把锁

“登记逻辑订阅”和“激活实际 span”是两个阶段。`Subscribe` 一旦把对象放入 map，`Unsubscribe` 就可以找到它，包括尚未初始化的情况。`logicalSubscription.mu` 负责协调激活与取消：

| 取消时的状态 | 处理方式 | 删除逻辑登记的时机 |
| --- | --- | --- |
| 排队或规划中，`active=false` | 标记原始 span 停止。 | 立即按对象身份有条件删除。 |
| 已激活，未拆分 | 通过现有流程停止原始 span 的 Region 请求。 | 该 span 的 Region 范围释放完成后。 |
| 已激活，已拆分 | 标记父订阅停止，再停止全部子 span。 | 所有子 span 的 Region 范围释放完成后。 |

取消先拿到锁时，后续 `activate` 会看到停止标记，不再注册任何 span。激活先拿到锁时，会在锁内完成全部注册并设置 `active=true`，取消方随后停止这组完整的 span，不会看到注册到一半的状态。

初始化任务可能在 map 删除后仍持有对象引用，但停止标记会阻止它重新激活事件路径。

### 7.2 清理由实际 Region 范围释放驱动

`onTableDrained` 移除事件路径和 `spanRegistry` 登记。对子 span，还会通知 `splitSubscription` 从 `children` 中移除它。父订阅已停止且子集合为空时，才删除原始逻辑订阅。

删除会核对对象身份，并使用 `CompareAndDelete`，避免旧清理直接按 ID 无条件删除当前登记。这不表示支持使用同一 ID 并发创建多个订阅。

锁的职责如下：

| 锁 | 保护内容 |
| --- | --- |
| `logicalSubscription.mu` | 激活过程、active/split 字段，以及取消时选择哪条清理路径。 |
| `splitSubscription.mu` | 子 span 集合及各片消费进度。 |
| `consumeMu` | 原始数据 consumer 的调用。 |

计算出总水位后，推进协程先释放 `splitSubscription.mu`，再执行原始回调，因此回调可以调用 `Unsubscribe`。consumer 同步调用完成回调时，只更新进度并发送非阻塞通知，可以在仍持有 `consumeMu` 时返回。

停止子 span 的操作也在 `splitSubscription.mu` 外执行，因为空 RangeLock 可能同步触发 `drained`，后者需要获取这把锁。

### 7.3 水位协程退出与异步回调

停止父订阅时，在同一个锁和停止状态转换下关闭一次 `stopCh`。水位推进协程收到这个信号或 client context 取消后退出。

`progressCh` 保持打开，迟到的消费完成回调不会向已关闭的通知 channel 发送。`Unsubscribe` 不等待水位协程结束，因此原始水位回调可以取消自己的订阅，不会等待自己退出。

`Unsubscribe` 仍是异步操作。这里的 drain 指 Region 范围释放和事件路径移除，不等待所有 EventStore 消费完成回调。迟到的回调可能继续持有对象引用；进度更新会检查父订阅停止状态，但取消不会等待已经进入调用方代码的回调结束。client 的 `Close` 生命周期沿用现有实现。

## 8. 可观测性与资源成本

成功切分时记录原始订阅 ID、表 ID、观测到的 Region 数和子 span 数。现有 puller debug API 展示实际注册的 span，子 span 通过 `parent_subscription_id` 关联原始订阅，未拆分项省略该字段。

```text
GET /debug/puller?subscription_limit=20&region_limit=1&keyspace=default
```

接口返回本地最慢订阅的有界集合，最多 20 个，因此较大的子 span 组可能无法在一次快照中完整展示。`initialized` 和子 span 的 debug resolved ts 本身不能证明 consumer 已完成全部写入，端到端检查还需结合 changefeed checkpoint 和下游数据。

对于 N 个 Region、S 个子 span：

- 规划器额外保留 O(S) 个边界记录和临时批次元数据；共享 RegionCache 和最终 Region 状态仍随 N 增长。
- 每个子 span 增加独立的事件路径、缓存和进度记录。
- 每个拆分订阅增加一个水位推进协程，以及通知和停止 channel。
- 记录单片进度的工作量为 O(1)，一次总水位计算遍历 S 片，为 O(S)；连续通知可以合并。

子 span 内部的 Region 进度计算覆盖更小的范围，但整体 CPU、内存和延迟收益需要根据实际负载评估。相对均分 Region、按流量均衡和动态调整子 span 均未在当前实现中提供。

## 9. 实现位置与验证

| 文件 | 职责 |
| --- | --- |
| [`logical_subscription.go`](../../logservice/logpuller/logical_subscription.go) | 初始化队列处理、激活与取消。 |
| [`split_subscription.go`](../../logservice/logpuller/split_subscription.go) | 边界规划、子 span 创建、数据转发、单协程水位推进和整组清理。 |
| [`subscription_client.go`](../../logservice/logpuller/subscription_client.go) | Subscribe/Unsubscribe 入口、队列接入、Region 遍历和 drain 回调。 |
| [`debug.go`](../../logservice/logpuller/debug.go) | debug API 中的子订阅与父订阅关联。 |

单元测试覆盖配置校验、阈值边界、连续范围覆盖、内部 ID 和参数继承、激活前后取消、激活与取消并发、队列阻塞时取消、异步和同步完成回调、并发进度上报，以及独立 dynstream path。测试也模拟片内 Region 被替换的情况，确认未完成的恢复会阻止总水位提前推进。

并发进度测试会先阻塞原始水位回调，让子 span 同步确认消费并继续并发更新，随后验证单一推进协程报告的是最新最小值，并且可以在回调中取消自己的订阅。

MySQL 集成测试 [`puller_span_split`](../../tests/integration_tests/puller_span_split/run.sh) 使用一个 CDC server、一张表、4 个显式创建的 Region 和 12 行数据，将触发阈值和每片目标都设为 2，同时关闭 maintainer 表拆分：

1. 通过 debug API 确认多个已初始化子订阅具有不同 ID、相同父 ID，同时 dispatcher 数量仍为一个表 dispatcher 加 table trigger。
2. 校验 startTs 之后、创建 changefeed 之前提交的数据，覆盖初始扫描和边界 key。
3. 在一个事务中跨片执行 UPDATE、DELETE、INSERT，等待 checkpoint 越过后续申请的 TSO，再逐行核对最终结果。

该集成测试已加入 MySQL 轻量 CI，并在本地 TiDB/TiKV 8.5 环境执行通过。分支上的 logpuller 全包 race 测试也已通过。标准运行入口为：

```sh
go test -race -tags=intest ./logservice/logpuller -count=1 -timeout=180s
make integration_test_mysql CASE=puller_span_split
```

当前测试尚未直接覆盖跨子 span 的 Region merge，可针对第 6 节中“同一 Region 被两片同时订阅”的场景补充回归测试。尚未完成 150 万 Region、200 MB/s 规模的性能验证，小规模集成测试验证的是功能正确性。

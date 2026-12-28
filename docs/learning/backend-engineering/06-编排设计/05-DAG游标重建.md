# DAG 游标重建：基于条目流恢复进度与计划一致性核对

假设一张 DAG 同时推进 `orders`（订单查询）和 `tickets`（工单查询）两条分支，下游汇总节点 `summary` 等两者完成。进程重启时，`orders` 已经跑完并写入了 `NodeFinished`，`tickets` 刚写下 `NodeStarted` 还没返回，`summary` 尚未开始。内存里的 `DagCursor` 随进程一起消失，现在需要在另一台机器上接着跑。

能不能只恢复一个变量 `currentNode = "tickets"`？不能。图里允许多个分支并行推进，单个「当前节点指针」只能指一个位置：它会漏掉 `orders` 已经完成的事实，也无法表达「`tickets` 是在途还是待重试」这类状态。要恢复并行图的执行进度，必须把每个节点各自走过的条目轨迹分别重放出来，重建 `DagCursor`。

## 进度摘要的信息损失：为什么百分比或单一当前节点指针不足以恢复

假设 `orders` 和 `tickets` 两条支线各占全图一半工作量，考虑三种「完成度 50%」的现场：

1. **现场一**：`orders` 已有 `NodeFinished(SUCCEEDED)`，`tickets` 连 `NodeStarted` 都没有——只需继续调度 `tickets`。
2. **现场二**：`tickets` 已有 `NodeFinished(SUCCEEDED)`，`orders` 尚未开始——只需继续调度 `orders`。
3. **现场三**：`orders` 和 `tickets` 都已经写入 `NodeStarted`、两边都未结束——没有任何新节点可直接当作「未开始」处理，需要先按在途/中断规则处理这两条分支。

三种现场如果只给接手实例报一个「进度 50%」，它根本不知道应该先碰哪条分支。就算额外再保存一张「最后启动的节点是 `tickets`」的记录，在现场三下照样会漏掉同样在途的 `orders`。百分比和单指针都是把多维状态压成一维后的有损摘要，恢复调度需要的是每个节点各自的状态快照。

恢复时真正需要的两份材料是：

- **`DagPlan`（执行计划）**：由 `DagDefinition` 编译而来的静态结构，规定有哪些节点 ID、每个节点的类型（`TOOL`/`MODEL`/`RULE`）与引用、写标记、重试上限以及直接前驱集合。它回答「这张图应该有哪些格子、依赖关系是什么」，但不记录本次运行填了哪些格子。
- **条目流（`List<Entry>`）**：本次运行持久化写下的执行事实，其中 `NodeStarted` 和 `NodeFinished` 记录了每个 `nodeId` 实际开始过几次、每次以什么 `status` 结束、产出了什么 `output`、消耗了多少 `usage`、附带什么 `error`。

这就是为什么 `DagCursor.rebuild(DagPlan plan, List<Entry> entries, RunId runId)` 必须同时接收计划和条目：用计划初始化全部节点槽位并提供 `maxRetries` 等判断参数，再用条目流把实际发生过的开始与结束重放进去。

## DagCursor 重建过程：按 runId 过滤条目并重放节点事件

先看一个具体的重放例子。假设持久化条目按序号升序排列，内容简写如下：

| 序号 | `runId` | 条目载荷（简化） |
| --- | --- | --- |
| 1 | `R1` | `NodeStarted("orders")` |
| 2 | `R1` | `NodeStarted("tickets")` |
| 3 | `R1` | `NodeFinished("orders", SUCCEEDED, output="12", ...)` |
| 4 | `R2` | `NodeFinished("tickets", SUCCEEDED, output="99", ...)` |

现在只为运行 `R1` 重建游标。正确结果是：`orders` 状态为 `SUCCEEDED`、输出为 `"12"`；`tickets` 处于「已开始但没有结束状态」的状态，`status()` 为 `null`，`attempts()` 为 `1`。第 4 条虽然也叫 `tickets` 且状态是成功，但它属于另一笔运行 `R2`，绝不能算到 `R1` 头上。

对应的实现就是 `DagCursor.rebuild` 的核心循环：

[DagCursor.rebuild · 按 runId 过滤并重放节点开始与结束事件](../../../../holdfast-core/src/main/java/io/github/ggbnffj/holdfast/internal/orchestration/DagCursor.java#L80-L89)

```java
for (Entry entry : entries) {
    if (!entry.runId().equals(runId)) {
        continue;
    }
    if (entry.payload() instanceof EntryPayload.NodeStarted started) {
        cursor.recordStarted(started.nodeId());
    } else if (entry.payload() instanceof EntryPayload.NodeFinished finished) {
        cursor.recordFinished(finished.nodeId(), finished.status(), finished.output(), finished.usage(),
                finished.error());
    }
```

逐行拆解这段循环的行为：

1. **`!entry.runId().equals(runId)` 时 `continue`**：条目列表参数来自会话条目流（按序号升序），同一个会话里可能先后存在多次运行（例如用户追问或不同请求共用会话）。先用 `runId` 过滤，把 `R2` 等其他运行的节点事件全部挡在外面，这是重建不串数据的第一道防线。
2. **`EntryPayload.NodeStarted` 分支调用 `cursor.recordStarted(started.nodeId())`**：表示该节点发生了一次开始事件。`recordStarted` 内部把 `started` 置为 `true`、`attempts` 累加 1，并把当前 `status` 清为 `null`。如果同一节点之前失败过一次、后来又重试开始，后一条 `NodeStarted` 会把它当前状态重新标为「进行中未结束」，而 `attempts` 累计为 2。
3. **`EntryPayload.NodeFinished` 分支调用 `cursor.recordFinished(...)`**：把 `status`、`output`（null 归一化为 `""`）、`usage`（null 归一化为 `Usage.NONE`）和 `error`（null 归一化为 `""`）一并写回该节点的进度，并将 `started` 置为 `false`。可见恢复的不只是「跑没跑完」，还有产物正文和用量。
4. **其他载荷类型**：既不是 `NodeStarted` 也不是 `NodeFinished`（例如 `RunStarted`、`UserMessage` 或审批相关条目）时，两个 `instanceof` 都不命中，直接跳过，不改变节点进度。

```mermaid
flowchart LR
  E["按顺序读记录"] --> F["只看 R1"]
  F --> A["订单：成功，输出 12"]
  F --> B["工单：只有开始记录"]
  A --> J["重新计算谁能继续"]
  B --> J
```

把上面的结果代回调度判断：`orders` 已进入 `completed()` 和 `outputs()`，无需重查；`tickets` 只有开始记录，`status()` 为 `null`，`terminal` 为 `false`，仍处于 `pending()` 中；`summary` 的前驱 `tickets` 未达终态，因此也不会进入 `frontier()`。

必须强调边界：**这里重建的是内存中的调度进度，并不自动授权把任何没结束的节点直接重做一遍。** 对只读节点和写节点，「已开始未结束」的处理方式完全不同，后文专门展开。

## 计划与配置快照一致性：避免节点标识相同而语义漂移

进度既然能从条目重建，为什么还要特别核对 `plan` 从哪来？因为 `rebuild` 并不自己发明节点定义，它是把历史条目套进调用方传入的 `DagPlan` 中。先看 `rebuild` 的开头几行：

[DagCursor.rebuild · 先按给定计划初始化空游标](../../../../holdfast-core/src/main/java/io/github/ggbnffj/holdfast/internal/orchestration/DagCursor.java#L76-L83)

```java
public static DagCursor rebuild(DagPlan plan, List<Entry> entries, RunId runId) {
    Objects.requireNonNull(entries, "条目列表不能为空");
    Objects.requireNonNull(runId, "运行标识不能为空");
    DagCursor cursor = new DagCursor(plan);
    for (Entry entry : entries) {
        if (!entry.runId().equals(runId)) {
            continue;
        }
```

`new DagCursor(plan)` 先按计划里的节点集合建立进度表。后续 `recordStarted(nodeId)` 和 `recordFinished(nodeId, ...)` 都要通过 `progress(nodeId)` 查这张表——如果条目里出现了一个当前 `plan` 中根本不存在的 `nodeId`，`progress(nodeId)` 会直接抛出 `IllegalArgumentException`（错误信息为节点不存在提示），使恢复失败。方法 Javadoc 也明确声明了「条目引用了计划里不存在的节点」这一异常条件。

更隐蔽的情况是 **节点 ID 还在，但语义或拓扑已经变了**。假设原运行使用的旧计划里节点 `"a"` 表示「查询订单数」；应用发版后，新默认计划里节点 `"a"` 被改成了「发起退款申请」。两个计划里都有 `"a"`，用新计划重建时不会发生任何「节点不存在」异常，历史条目里 `"a"` 的成功结果和输出就会被当作「退款结果」继续往下游传，后续依赖边和输入映射也可能已经面目全非。`nodeId` 直接消失反而容易报错暴露；`nodeId` 不变但含义变了才最危险。

所以恢复必须尽量绑定原运行钉住的配置，而不是临时借用一份最新的默认 `AgentDefinition`。看 `RunAttempt` 普通恢复路径在重放游标前做的准备：

[RunAttempt · 普通恢复前恢复会话状态并取回钉住的配置快照](../../../../holdfast-core/src/main/java/io/github/ggbnffj/holdfast/internal/runtime/RunAttempt.java#L1096-L1108)

```java
SessionState state = SessionState.load(sessionId, stored);
Holder holder = new Holder(kernel.store(), sessionId, runId, token, kernel.lease(),
        reason -> cancellation.cancel(reason, kernel.clock().now()), kernel.commitObserver());
if (!holder.commit(List.of(new ExecutionStore.UpdateRun(recovering.record())))) {
    lost();
    return;
}
if (interrupted) {
    kernel.telemetry().runTakenOver(runId, recovering.record().interruptions());
}
ConfigSnapshot snapshot = kernel.configSnapshot(current.configHash());
if (snapshot == null) {
    failRecovery(recovering, state, holder, "配置快照取不回：" + current.configHash().value());
```

这段代码的顺序值得注意：

1. **先恢复会话状态并建立执行权句柄**：`SessionState.load(sessionId, stored)` 从存储条目恢复 `state`；构造 `Holder` 绑定租约、取消回调与提交观察者。
2. **先提交运行恢复状态变更**：`holder.commit(List.of(new ExecutionStore.UpdateRun(recovering.record())))` 把接管/恢复后的运行记录写入存储；若提交失败（说明执行权已丢失），直接走 `lost()` 返回，不再继续恢复。
3. **记录接管遥测**：若属于中断接管（`interrupted`），调用 `kernel.telemetry().runTakenOver` 上报。
4. **按运行记录上的 `configHash` 取回原配置快照**：`kernel.configSnapshot(current.configHash())` 用的是运行记录携带的配置哈希 `current.configHash()`，不是当前最新配置的哈希。如果快照返回 `null`（例如配置快照已被清理或无法读取），代码直接进入 `failRecovery` 分支，失败原因写明 `"配置快照取不回：" + current.configHash().value()`。

这个失败分支换来的是明确的计划一致性保证：即便上半张图已经做完，只要拿不回这笔运行当初钉住的配置快照，内核也宁可让恢复明确失败，也不悄悄把剩余步骤切换到新版定义上继续执行。

除了节点定义和拓扑，1.0 还把**节点实际引用的模型渠道有效配置**一并纳入快照钉住。`ConfigSnapshots.referencedChannels` 会把 DAG 中所有 `MODEL` 节点的 `node.reference()`（以及 Chained 各阶段 `stage.modelChannel()`）与默认主渠道一起去重收集进快照 `channelConfigs`。恢复时 `pinned.requireRestorable(definition)` 会对这些引用渠道逐一预检模型端口、输入字符预算与投影版本（见 [PinnedChannels 接管预检](../07-取消与恢复/04-接管与状态重建.md)）：如果某个未开始分支原本引用 `model-a`（温度 `0.3`），而本实例现在默认是 `model-b`，恢复后调度到该分支时仍按快照里的 `model-a` 参数发起调用；若该钉住配置无法还原，在发起模型调用前就会停止恢复。`ModelConfigPinningTest` 中的 `shouldCoverDagModelNodeChannelsOnTakeover` 和 `shouldCoverChainedStageChannelOnTakeover` 分别验证了 DAG 模型节点与 Chained 阶段的多渠道覆盖。

<details>
<summary>只有 NodeStarted 没有 NodeFinished 的节点，为什么不能一律重发一次？</summary>

因为对「只读」和「写入」两类操作，重发的风险完全不对等。只读查询再发一次通常只是多花时间、多付一次调用费用；而对一个声明了 `write = true` 的节点，上次进程可能在已经调用外部接口、改完业务表之后，还没来得及写入 `NodeFinished` 条目就宕机了。此时盲目重发，就可能重复扣款或重复建单。

内核因此没有把所有未结束节点都塞回 `frontier` 重发，而是对写节点设计了专门的中断处理路径。在[RunAttempt 处理中断写节点的代码](../../../../holdfast-core/src/main/java/io/github/ggbnffj/holdfast/internal/runtime/RunAttempt.java#L2234-L2258)（`closeUnknownWriteNodes` 及其提交更新逻辑）中，这类节点会在正常挑选候选节点之前先被收口成明确记录，再参与后续调度。图的恢复从来不能用「把整张图从头再跑一遍」来替代。

</details>

## 中断写节点的收口：closeUnknownWriteNodes 标记未知结果而非重发

把刚才进度表里那个「只有开始记录」的节点换一下业务含义，看看为什么不能用同一套重发逻辑。设游标里节点 `n1` 都是 `progress.started() == true` 且 `progress.status() == null`：

- 若 `n1` 是只读查询（`write = false`），恢复后允许重新发起调用；最坏情况是上一次其实已经查出结果但没落库，再查一次拿到同样结果。
- 若 `n1` 是写节点（`TOOL` 类型，`write = true`，作用是向外部系统提交创建订单），恢复器就面对一个无法从 `NodeStarted` 条目中消除的信息缺口：
  - 若上次在发出业务请求后、写回完成条目前宕机，直接重发就会在外部系统里**多创建一张订单**；
  - 若上次其实在发出请求之前就退出，直接假定成功又会**漏掉这一单**。

`NodeStarted` 只证明「开始尝试过」，证明不了外部副作用是否生效，再读多少遍这条开始记录也填不上这个信息缺口。因此 DAG 主循环在挑选候选节点之前，先调用专门方法把这类写节点收口：

[RunAttempt.closeUnknownWriteNodes · 筛选已开始但未完成的写节点](../../../../holdfast-core/src/main/java/io/github/ggbnffj/holdfast/internal/runtime/RunAttempt.java#L2234-L2243)

```java
private boolean closeUnknownWriteNodes(SessionState state, Holder holder, DagPlan plan, DagCursor cursor) {
    for (String nodeId : plan.ids()) {
        ExecutionPlan.NodePlan node = plan.node(nodeId);
        DagCursor.NodeProgress progress = cursor.progress(nodeId);
        if (!node.write() || !progress.started() || progress.status() != null) {
            continue;
        }
        Entry finished = state.propose(runId, OUTSIDE_TURNS, nodeId,
                new EntryPayload.NodeFinished(nodeId, ToolStatus.FAILED, node.outputKey(), DAG_OUTPUT_REF + nodeId,
                        "", Usage.NONE, DAG_UNKNOWN_WRITE, kernel.clock().now()));
```

把 `if` 条件里的三个跳过项逐个去掉，剩下的正是目标节点集合：

- `!node.write()` 为 `true`（不是写节点）→ 跳过：只读节点不受此收口影响，后续按普通调度规则重新执行未完成的尝试。
- `!progress.started()` 为 `true`（最近一次并未处于已开始未结束状态）→ 跳过：从没开始过的写节点没有任何外部副作用风险，后面可以正常派发。
- `progress.status() != null` 为 `true`（已经有结束状态）→ 跳过：已经明确记录过 `SUCCEEDED` 或 `FAILED` 等结果的不需要补写未知结论。

三项都不跳过的只有「**声明会写（`write = true`）、已经开始（`started == true`）、尚无结束状态（`status == null`）**」这一类节点。代码接着构造的**不是工具调用任务，而是一条失败完成条目 `NodeFinished`**：`status` 为 `ToolStatus.FAILED`，`outputKey` 沿用 `node.outputKey()`，`outputRef` 为 `"node:" + nodeId`（`DAG_OUTPUT_REF` 前缀拼接），`output` 为空串 `""`，`usage` 为 `Usage.NONE`，`error` 为常量 `DAG_UNKNOWN_WRITE`（值为 `"写节点中断，结果未知，不再重复执行"`）。

看[提交以后怎样更新游标](../../../../holdfast-core/src/main/java/io/github/ggbnffj/holdfast/internal/runtime/RunAttempt.java#L2244-L2253)：`finished` 条目与关闭打开的台账记录（`addOpenLedgerFinishes`）一起交给 `holder.commit` 原子提交；提交失败走 `lost()` 返回 `false`，成功后执行 `state.confirm()`，再调用 `cursor.recordFinished(nodeId, ToolStatus.FAILED, "", Usage.NONE, DAG_UNKNOWN_WRITE, false)` 更新内存游标并上报 `nodeFinished` 遥测。注意这里显式传入的最后一个参数 `retryable` 是 **`false`**——它同时把该节点在游标里的状态固化为不可重试的终态（`terminal` 中 `!node.retryable()` 立即返回 `true`），让这份失败立刻成为后续调度能看见的事实。

回到下游汇总节点，这里有一个容易踩坑的细节。`NodeFinished` 条目本身格式完整、`outputKey` 也照常填写，但里面的 `output` 正文是空串 `""`，真正的原因写在 `error`（`DAG_UNKNOWN_WRITE`）和 `status`（`FAILED`）里（同时因为状态不是 `SUCCEEDED`，它也不会进入 `cursor.outputs()` 的成功输出映射）。如果下游只盯着「有没有一份 `output` 字符串」，把空串默认当成数值 `0`（比如把成交额当成 0 元），算术流程照样跑完，业务结论却全错了。正确的做法是结合 `status` 与 `error` 理解这份不确定性，由下游规则决定是否停止交付、或者等待业务侧对账给出可靠结论，而不是把空产物静默解释为正常数值。

```mermaid
flowchart LR
  A["重建节点进度"] --> B["已开始却没有结果的写节点"] --> C["以失败记录这个疑点"] --> D["根据已有结论重新调度"]
```

<details>
<summary>节点被标成 FAILED 后，可以对客户说「我们确定没有提交订单」吗？</summary>

不能。`ToolStatus.FAILED` 搭配 `DAG_UNKNOWN_WRITE`（`"写节点中断，结果未知，不再重复执行"`）表达的是运行时侧的结论：**无法把这一步当作成功继续，也不能安全地自动再做一次**。它对外部业务系统里到底有没有那笔订单不作肯定或否定证明——业务表或外部支付/订单系统里可能已经有那一单，是否真实发生必须去查外部凭据或对账记录。

还要区分普通工具路径与 DAG 路径在条目形态上的差别。普通工具恢复有自己的待对账/结果未知处理语义，不要原封不动套到这段 DAG 补写的记录上。代码上，[恢复入口对 DAG 的专门分支](../../../../holdfast-core/src/main/java/io/github/ggbnffj/holdfast/internal/runtime/RunAttempt.java#L1158-L1161) 和[图调度主循环开始前的专门调用](../../../../holdfast-core/src/main/java/io/github/ggbnffj/holdfast/internal/runtime/RunAttempt.java#L2094-L2102) 都会走到 `closeUnknownWriteNodes`。两条路径都以「写结果未知、不再自动重发」的谨慎原则处理不明写入，但最后落到条目流里的形式是普通 `NodeFinished`（`FAILED` + `DAG_UNKNOWN_WRITE` 错误说明），不一定与普通工具路径的待对账结局长得一样。

</details>

## DagCursor 重建的完整性验证：完成集合、待办集合与产物映射

前面讲了 `rebuild` 按什么规则重放，现在看测试怎样检验重建结果是否完整。用例 `shouldRebuildTheCheckpointFromNodeEntries` 定义了两个 `MODEL` 节点 `a`、`b`（`b` 通过 `inputs` 依赖 `a` 的输出，边 `a -> b`），模型预设响应依次为 `"一"` 和 `"二"`。等整次运行执行完毕后，直接拿持久化条目重建一个新游标。

设想一个有缺陷的实现只恢复了「哪些节点完成了」的名单，却忘了把 `NodeFinished` 里的 `output` 填进游标。下面的断言里哪几条仍然会通过，哪一条会失败？

[DagOrchestrationTest · shouldRebuildTheCheckpointFromNodeEntries](../../../../holdfast-core/src/test/java/io/github/ggbnffj/holdfast/internal/runtime/DagOrchestrationTest.java#L395-L402)

```java

DagCursor cursor = DagCursor.rebuild(plan, entries(handle), handle.runId());

assertThat(cursor.completed()).containsExactly("a", "b");
assertThat(cursor.pending()).isEmpty();
assertThat(cursor.outputs()).containsEntry("a", "一").containsEntry("b", "二");
assertThat(cursor.frontier()).isEmpty();
assertThat(cursor.allTerminal()).isTrue();
```

逐条看这五项断言分别检验什么：

1. `cursor.completed()` 为 `Set` 顺序的 `"a", "b"`：验证只有状态为 `ToolStatus.SUCCEEDED` 的节点才进入已完成集合，且按计划顺序返回。
2. `cursor.pending()` 为空：验证没有任何仍处于「非终态」（包括可重试失败）的遗留节点。
3. `cursor.outputs()` 包含 `"a" -> "一"` 和 `"b" -> "二"`：**这条是关键差异项**。如果只恢复完成标志而不调 `recordFinished` 写入 `output`，或者写错了节点对应的输出，前两条和最后两条断言照样全绿，只有这一条能抓出「知道做完了，却不知道做出了什么」。而 `outputs()` 本身也只收集 `status == SUCCEEDED` 节点的 `output`。
4. `cursor.frontier()` 为空：两个节点自身都已终态，`frontier()` 不会把已完成节点再次列为候选。
5. `cursor.allTerminal()` 为 `true`：整张图的所有节点均达到终态，重建后可以直接判断运行已具备收尾条件。

这组断言直接检查游标内部状态，比只看最终回复文本更贴近恢复动作本身。运行下方命令可复跑该用例：

```bash
mvn -pl holdfast-core "-Dtest=DagOrchestrationTest#shouldRebuildTheCheckpointFromNodeEntries" test
```

<details>
<summary>怎样排除「先重复做一遍已完成节点，再丢掉第二份结果」的假恢复？</summary>

只检查最终 `RunStatus.COMPLETED` 或最终回复文本，区分不了「从条目恢复进度并跳过已完成节点」和「把已完成节点偷偷重跑一遍，然后把新结果丢掉」。两种做法交给用户的最终文本可能一模一样，但过程中对模型和外部服务的调用次数完全不同。

另一个[跨实例接管实验](../../../../holdfast-core/src/test/java/io/github/ggbnffj/holdfast/internal/runtime/DagOrchestrationTest.java#L291-L304)（`shouldTakeOverAndSkipCompletedNodes`）专门把这两个维度拆开统计：它给新接管的 `Kernel` 换了一个全新的假模型实例 `replay`，断言 `replay.requests()` 的数量（`"只重跑未完成的节点"`）恰好为 `1`，并回到持久化条目里检查节点 `a` 的 `NODE_STARTED` 记录仍然只有 `1` 条。前者证明恢复后确实只发起了一次新的模型调用，后者证明历史里 `a` 没有被第二次启动。如果节点背后调用的是按次计费的模型 API 或外部计费服务，「重跑后丢弃」与「真正跳过」的差别会直接体现在真实账单上。

</details>

## 跨实例接管验证：已完成节点跳过与未完成节点续跑

前一个测试在一张已经跑完的图上做 `DagCursor.rebuild`，证明了静态重建方法能读对状态；但静态读完之后程序并没有继续调度。下面这个实验更进一步，构造半途现场并让**另一个内核实例**真正接手执行到底。

场景按 `shouldTakeOverAndSkipCompletedNodes` 精确搭建：

- 图定义：两个 `MODEL` 节点 `a` 和 `b`，`b` 的输入 `Map.of("a", TEXT)` 依赖 `a` 的输出，依赖边 `a -> b`。
- 直接预置到存储里的半途现场：会话与运行记录已创建并置为 `RUNNING`，条目流依次写入了 `SessionCreated`、`RunStarted`、`UserMessage`，随后是 `a` 的 `NodeStarted` 和 `NodeFinished`（状态 `SUCCEEDED`、输出 `"完成"`），再往后只有 `b` 的 `NodeStarted`——`b` 没有 `NodeFinished`。同时 `clock.advance(LEASE.plusSeconds(1L))` 把时钟拨过原执行者租约期限，使原持有者失效。
- 接手方：一个**全新的 `ScriptedFakeModel`**（变量名叫 `replay`，但里面只放了一句预设响应 `.willReply("续跑")`）和新建的 `Kernel` 实例，测试调用 `kernel.sweepQueuedRuns()` 触发巡检接管，再 `executor.runAll()` 推进执行。

**节点类型限制必须先说清**：这里的 `a` 和 `b` 都是 `MODEL` 节点，不是非幂等写节点。因此下面观察到的「只继续未完成节点」不能拿去论证「已开始的写节点也可以直接重跑」——写节点的未决结果由上一节的 `closeUnknownWriteNodes` 专门收口。本节要验证的问题是：**对于 `a`、`b` 这两项模型工作，接手实例能否做到保留 `a` 的已有结果、只补做欠着结果的 `b`？**

```mermaid
flowchart TB
  A["a 已结束，有输出"] --> B["b 已开始，缺结果"]
  B --> S["新实例重建"]
  S -->|应保留| V["a 的原有产物"]
  S -->|应继续| N["b 的未决工作"]
```

假设接管逻辑有缺陷，重新进入图执行时不看已有节点进度、直接从图头开始跑，那么新的 `replay` 模型会先后为 `a` 和 `b` 各收到一次请求。最终运行照样能 `COMPLETED`、最终文本可能也一样是 `"续跑"`，光看回复文字根本发现不了错误。下面这条断言模拟了「从头把图跑一遍」的猜想：

```java
// 教学反例：下面是待检验的猜想，不是项目断言
assertThat(replay.requests()).hasSize(2);
```

上面这段断言是故意写错的猜想，不会放进工程编译。运行下方的原测试用例，或查看[原测试对应位置](../../../../holdfast-core/src/test/java/io/github/ggbnffj/holdfast/internal/runtime/DagOrchestrationTest.java#L261-L298)中的真实断言（约第 298 行），确认新模型实例实际收到的请求数（原测试不包含这段反例）。

```bash
mvn -pl holdfast-core "-Dtest=DagOrchestrationTest#shouldTakeOverAndSkipCompletedNodes" test
```

<details>
<summary>核对结果：若只给新机器保存节点名字，没有保存 a 的输出呢？</summary>

先看原测试验证接管行为的三项核心断言：

[DagOrchestrationTest · shouldTakeOverAndSkipCompletedNodes](../../../../holdfast-core/src/test/java/io/github/ggbnffj/holdfast/internal/runtime/DagOrchestrationTest.java#L291-L302)

```java
ScriptedFakeModel replay = new ScriptedFakeModel().willReply("续跑");
Kernel kernel = kernel(agent, replay);

kernel.sweepQueuedRuns();
executor.runAll();

assertThat(store.run(queued.runId()).orElseThrow().status()).isEqualTo(RunStatus.COMPLETED);
assertThat(replay.requests()).as("只重跑未完成的节点").hasSize(1);
assertThat(entries(session.sessionId(), queued.runId()))
        .filteredOn(entry -> entry.type() == EntryType.NODE_STARTED)
        .filteredOn(entry -> ((EntryPayload.NodeStarted) entry.payload()).nodeId().equals("a"))
        .hasSize(1);
```

对照[测试中手工预置的条目与运行记录](../../../../holdfast-core/src/test/java/io/github/ggbnffj/holdfast/internal/runtime/DagOrchestrationTest.java#L275-L289)来看：写入存储的第 4 条（序号 `4L`）是 `a` 的 `NodeStarted`，第 5 条是 `a` 的 `NodeFinished("a", SUCCEEDED, OUT, "node:a", "完成", ...)`，第 6 条是 `b` 的 `NodeStarted`。这里的 `queued` 是早已登记在原 `session` 下的那笔运行，`queued.runId()` 在接管前后不变。

不要因变量名叫 `replay` 就以为它在做回放诊断（`kernel.replay`）：这段代码由 `sweepQueuedRuns()` 巡检驱动，接管的是原来那笔卡在半途的运行，在**同一个 `sessionId`、同一个 `runId`** 上继续执行并写入 `RUN_RESUMED`（该测试第 304 行紧接着断言了 `RUN_RESUMED` 条目为 1 条），而不是另开一条隔离的新运行。

这组断言的设计正好堵住了「假完成」和「假恢复」两个漏洞：

- 如果实现「什么都不执行，直接把运行状态改成 `COMPLETED`」，最终 `status` 断言确实会变绿，但 `replay.requests()` 会是 `0` 而不是 `1`，请求数断言失败。
- 如果实现「把 `a` 重跑一遍、再跑 `b`」，请求数和状态可能蒙混过关，但条目流里 `a` 的 `NODE_STARTED` 会变成 2 条，`hasSize(1)` 断言失败。
- 现在 `replay.requests()` 恰好 `hasSize(1)`，且历史里 `a` 的 `NODE_STARTED` 仍为 1 条，两项一起成立才说明：已完成的 `a` 被真正跳过，只有未完成的工作消耗了一次新模型调用。

再回答本折叠块的问题：如果重建时只保存「`a` 已完成」的节点名或布尔值，却不保存 `a` 的输出 `output`，会发生什么？`a` 确实不会出现在重跑候选里——只数「重跑了谁」的断言可能照样通过；但 `b` 的 `inputs` 声明了 `Map.of("a", TEXT)`，`b` 执行时需要读取 `a` 的产物作为输入材料，结果传递链就断了。

把两节测试连起来看，一个合格的 DAG 检查点恢复必须同时支撑两件事，缺一不可：

1. **分辨每个节点的进度状态**：知道哪些已达终态该跳过（本节的 `replay.requests()` 与 `NODE_STARTED` 计数验证），哪些只开始未结束需要继续处理；
2. **保留并传递已完成节点的产物**：把 `NodeFinished.output()` 重建回游标（上一节的 `cursor.outputs()` 断言验证 `"a" -> "一"`、`"b" -> "二"`），让后续依赖它的节点能拿到真实输入，而不是只拿到一个「前面做完了」的空信号。

</details>

## 仅记录完成布尔值的局限：下游无法取得上游产物

只用一个布尔值标记「订单已完成」，能解决「要不要跳过订单查询」这一个问题，却解决不了「汇总节点拿什么去汇总」这下一个问题。

<details>
<summary>核对结论：布尔值只能指示跳过谁，无法提供下游计算所需的实际数值</summary>

不能直接完成汇总。以「订单查询完成，产出 12」为例，布尔值 `true` 只能告诉调度器「`orders` 节点不用再执行、前驱检查时可视为已结束」，但下游规则要计算的 `12` 并不在布尔值里。

回看 `DagCursor.rebuild` 传给 `recordFinished` 的参数：`cursor.recordFinished(finished.nodeId(), finished.status(), finished.output(), finished.usage(), finished.error())`。`output`（以及 `usage`、`error`）是从 `EntryPayload.NodeFinished` 里显式取出并写回 `NodeProgress` 的；随后 `outputs()` 方法按节点遍历，把状态为 `SUCCEEDED` 的节点的 `output()` 收集成 `nodeId -> output` 映射，供下游读取上游产物。只记布尔值的实现省掉的正是 `output` 这一段状态。

可以对照两组测试把「读法」和「行为」拼成闭环：[检查点重建测试](../../../../holdfast-core/src/test/java/io/github/ggbnffj/holdfast/internal/runtime/DagOrchestrationTest.java#L385-L405)验证从条目重建出的 `cursor` 能同时答出 `completed()`、`pending()` 和 `outputs()`（`"a" -> "一"`、`"b" -> "二"`）；[真正接管并跳过已完成节点的测试](../../../../holdfast-core/src/test/java/io/github/ggbnffj/holdfast/internal/runtime/DagOrchestrationTest.java#L261-L307)验证在半途接管的真实执行流程里，`a` 不重复启动（`NODE_STARTED` 仍为 1）、新模型只收到 1 次请求、运行最终 `COMPLETED` 并记录 1 条 `RUN_RESUMED`。一个证明恢复出来的数据足够完整，一个证明这份数据在实际接管调度中驱动了正确的行为。

</details>


## 口述总结

这篇讲 DAG 重启后凭什么不重做已经做完的活。只记一个「当前节点」或百分比不够，因为并行分支各有进度，下游还需要上游产出的具体结果。DagCursor.rebuild 按当前 runId 过滤条目，重放节点开始和完成记录，重建完成集、在途集和产物表。但重放前必须核对原计划与快照一致，节点 ID 没变不代表语义没变；还按运行钉住的快照预检引用渠道的模型和预算。上次卡在派发中的写节点不会一律重发，而是先标记未知结果收口。只记一个完成布尔值，下游就拿不到上游产物了。

---

[← DAG 依赖调度](04-DAG依赖调度.md)　·　[返回目录](../README.md)　·　[取消协议 →](../07-取消与恢复/01-取消标志传递.md)

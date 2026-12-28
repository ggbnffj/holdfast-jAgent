# DAG 依赖调度：就绪判定、终止规则与失败传播

一张报告汇总 DAG 有两个上游分支：`orders`（订单查询，成功返回）和 `tickets`（工单查询，第一次超时，或重试耗尽后仍然失败），下游是一个 `RULE` 规则节点 `summary` 负责汇总。此时调度器面临一个选择：一见到 `tickets` 失败就立刻终止整次运行，还是等 `tickets` 彻底定局后放行 `summary`，把「拿到哪些结果、缺了哪份数据」交给汇总规则判断？

两种业务诉求都可能存在，关键在于调度器的职责边界：**调度器负责判断上游是否还有产生新结果的可能（是否到达终态），不替业务规则决定「缺一份材料能不能交付」。** 过早因失败退出会剥夺 `summary` 处理部分失败的机会；把尚未结束的重试当成定局又会放行半成品输入。

```mermaid
flowchart TD
  A["订单：成功"] --> J["汇总：收到两个分支的终局"]
  B["工单：失败，重试已尽"] --> J
  J --> D["由汇总规则判断结果能否使用"]
```

## 候选前沿的计算依据：终态（terminal）而非成功（succeeded）

判断下游节点能不能开始，要看它的全部直接前驱是否都达到**终态** `terminal`，而不是「返回过一次结果」，也不是「执行成功」。

- 只看「返回过」不够：`tickets` 第一次调用超时返回了 `TIMEOUT`，但如果它是只读节点且还允许重试，第二次重试仍可能拿到正确结果。若此时把 `tickets` 当成已结束并启动 `summary`，第二次重试产出的正确值就没有汇合点可去。
- 只认「成功」也不够：`tickets` 最后一次重试仍然 `FAILED`，结果已经不可能再变。若必须等 `SUCCEEDED` 才放行下游，任何能容忍缺失、专门处理失败的汇总规则都永远等不到执行机会。

所以调度器要找的是一个中间标准：**这个节点后续还会不会再变化？** 成功不会再变；不可重试的失败或重试耗尽后的失败也不会再变；只有「失败但还能继续重试」以及「尚未返回结果」的状态仍可能变化。

## 节点就绪判定：frontier 依赖检查与在途节点过滤

`DagCursor` 把「当前依赖条件已满足的待执行节点集合」称为并行前沿 `frontier()`。它的实现遍历所有尚未终态的节点，只把直接前驱全部 `terminal` 的节点放进返回集合：

[DagCursor.frontier · 逐一检查直接前驱是否达到终态](../../../../holdfast-core/src/main/java/io/github/ggbnffj/holdfast/internal/orchestration/DagCursor.java#L165-L174)

```java
boolean ready = true;
for (String predecessor : plan.predecessors(node.nodeId())) {
    if (!terminal(progress.get(predecessor))) {
        ready = false;
        break;
    }
}
if (ready) {
    frontier.add(node.nodeId());
}
```

假设正在检查汇总节点 `summary`：`plan.predecessors("summary")` 是编译计划时从依赖边汇总出的直接前驱集合，例如 `["orders", "tickets"]`。循环逐个检查前驱节点在当前 `progress` 表中的进度，只要有一个 `!terminal(...)`（包括还没有任何状态的新节点，或仍在途、或失败后仍可重试的节点），`ready` 就置为 `false` 并 `break`，本轮不会加入 `frontier`。

注意条件写的是 `terminal`，不是 `succeeded`。完整规则见 [DagCursor.terminal 的完整判定](../../../../holdfast-core/src/main/java/io/github/ggbnffj/holdfast/internal/orchestration/DagCursor.java#L271-L287)：失败和超时是否要算终态，取决于还能不能重试；而一次刚失败、仍可重试的只读查询不能立刻当成「已经结束」。此外，`frontier()` 只看依赖关系，不看节点是否已经在执行中；[执行器的就绪过滤逻辑](../../../../holdfast-core/src/main/java/io/github/ggbnffj/holdfast/internal/runtime/RunAttempt.java#L2188-L2196)还会把在途节点排除掉，所以 `frontier` 不是派发回执。

下面这段 `terminal` 主体把各种 `ToolStatus` 分得最清楚：

[DagCursor.terminal · 失败与超时的终态判断](../../../../holdfast-core/src/main/java/io/github/ggbnffj/holdfast/internal/orchestration/DagCursor.java#L276-L287)

```java
if (status == ToolStatus.SUCCEEDED || status == ToolStatus.REJECTED || status == ToolStatus.CANCELLED
        || status == ToolStatus.INVALID_ARGUMENTS) {
    return true;
}
if (status != ToolStatus.FAILED && status != ToolStatus.TIMEOUT) {
    return false;
}
if (!node.retryable()) {
    return true;
}
ExecutionPlan.NodePlan planned = plan.node(node.nodeId());
return planned.write() || node.attempts() > planned.maxRetries();
```

（完整方法在片段上方还有一行 `if (status == null) return false;`，即从未结束过的节点一定不是终态。）按代码顺序理解各分支：

1. **确定终态**：`SUCCEEDED`（成功）、`REJECTED`（被拒绝）、`CANCELLED`（已取消）、`INVALID_ARGUMENTS`（参数非法）直接返回 `true`。这些都代表该节点不会再因正常重试产生新结果。
2. **其他非失败/超时状态**：返回 `false`，不按终态处理。
3. **`FAILED` 或 `TIMEOUT` 时先看错误是否可重试**：若 `!node.retryable()`（例如错误类别明确不可重试，或调用方已标记不可重试），立即返回 `true`，无需把剩余重试次数用完。
4. **错误可重试时再看写标记与已尝试次数**：`return planned.write() || node.attempts() > planned.maxRetries();`——若 `planned.write()` 为 `true`（写节点），直接返回 `true`，因为写节点不做自动重试，失败后即为定局；若是只读节点（`planned.write()` 为 `false`），则比较 `node.attempts()`（已经进行的尝试次数）是否大于 `planned.maxRetries()`（允许的最大重试次数）。

代入一个具体数字：某只读查询节点的 `maxRetries = 1`（最多重试 1 次，即最多尝试 2 次），`write = false`，两次超时的错误都带 `retryable = true`。

- **第 1 次尝试失败后**：`node.attempts()` 为 `1`。计算 `planned.write() || node.attempts() > planned.maxRetries()` 得到 `false || (1 > 1)`，结果为 `false`——不是终态，还可以发起第 2 次尝试。
- **第 2 次尝试也失败后**：`node.attempts()` 变为 `2`。此时 `2 > 1` 为 `true`——达到终态，不会再有第 3 次尝试。

把这个判定应用到 `summary` 的就绪条件（且暂时忽略在途过滤）：

| `tickets` 当前现场 | `tickets` 是否已达终态（还会变化吗） | 仅就依赖条件看，`summary` 能否进入候选 |
| --- | --- | --- |
| 只读可重试，第 1 次 `FAILED`/`TIMEOUT` 且 `attempts() = 1 ≤ maxRetries()` | 未终态（还能重试产生新结果） | 不能，`ready = false` |
| 最后一次重试仍失败，或本次失败 `retryable = false` | 已终态（不会再产生新结果） | 能（若 `orders` 也已终态） |
| 任意一次尝试返回 `SUCCEEDED` | 已终态 | 能（若 `orders` 也已终态） |

有了 `frontier`，为什么还需要在途集合过滤？看 `RunAttempt` 对候选名单的二次加工：

[RunAttempt.readyDagNodes · 从候选前沿中剔除在途节点](../../../../holdfast-core/src/main/java/io/github/ggbnffj/holdfast/internal/runtime/RunAttempt.java#L2266-L2274)

```java
private static List<ExecutionPlan.NodePlan> readyDagNodes(DagPlan plan, DagCursor cursor, Set<String> inFlight) {
    List<ExecutionPlan.NodePlan> ready = new ArrayList<>();
    for (String nodeId : cursor.frontier()) {
        if (!inFlight.contains(nodeId)) {
            ready.add(plan.node(nodeId));
        }
    }
    return ready;
}
```

`cursor.frontier()` 只排除自身已达终态的节点。一个已派发但尚未返回的节点（尤其是没有前驱的根节点）自身未终态、前驱条件也已满足，每次循环扫描都会继续出现在 `frontier()` 里。如果不减去 `inFlight`（调用处传入 `flights.keySet()`，即已发出但未返回的节点 ID 集合），调度循环每转一圈都会把同一个在途查询重复派发一次。`!inFlight.contains(nodeId)` 才把「依赖上就绪」收敛为「本次循环可新派发」。

## 分支失败与运行完成的共存条件：汇总节点作为出口

回到开头的业务问题：分支失败与整次运行 `COMPLETED` 能不能同时出现？答案是能，只要下游规则节点消费了这个失败并成功产出结果，成为最终成功的出口节点。

`DagOrchestrationTest` 中的[分支隔离与汇总决策用例（bad、good 与 join）](../../../../holdfast-core/src/test/java/io/github/ggbnffj/holdfast/internal/runtime/DagOrchestrationTest.java#L182-L199)把这一点做成了可复现测试。图里一共三个节点、两条依赖边：

- `bad`：`TOOL` 节点，引用工具 `"fail"`（固定失败），`maxRetries` 为 `NO_RETRIES`（不重试）；
- `good`：`TOOL` 节点，引用工具 `"echoish"`（正常返回）；
- `join`：`RULE` 规则节点，引用命名谓词 `"failureObserved"`，`inputs` 为 `Map.of("bad", TEXT, "good", TEXT)`，同时接收两个上游的信息；边为 `bad -> join` 和 `good -> join`。

执行过程按本文的终态规则推进：`bad` 失败后因为不可重试（`retryable` 为 false）立即满足 `terminal`；`good` 成功后也满足 `terminal`；两个直接前驱都终态后，`join` 进入 `frontier` 并被派发。`join` 的规则谓词检查上游传入的失败信息，自己以 `SUCCEEDED` 结束。由于 `bad` 不是最终出口（sink），最终出口 `join` 成功，整次运行以 `RunStatus.COMPLETED` 收尾。

因此断言 `status(handle) == RunStatus.COMPLETED` 并不代表内核吞掉了 `bad` 的异常：`bad` 的失败状态仍然如实记录在 `NodeFinished` 条目和游标进度里，`join` 也确实观察到了失败。是业务规则在明知有分支失败的前提下选择了产出可用结果。

## 就绪队列为空时的三种分支：全部终态、等待在途结果与死锁保护

调度主循环最容易写错的地方，是把「这一轮没有新节点可发」直接等同于「整张图跑完了」。

设想 `orders` 和 `tickets` 两个根节点刚刚被派发出去，网络请求还在路上；`summary` 依赖两者，前驱未终态所以不在 `frontier` 里；`orders` 和 `tickets` 自己又都在 `inFlight` 里被 `readyDagNodes` 过滤掉。此时 `ready` 是一个空列表。如果循环第一行写的是 `if (ready.isEmpty()) return;`（按结束处理），运行会在两个查询都还没回来时提前宣告结束，永远不做汇总。

正确的做法是把 `ready.isEmpty()` 拆成三种情况，分别处理：

| 剩余节点与全图状态 | 在途工作（`flights`） | 调度器下一步动作 |
| --- | --- | --- |
| 全部节点都已终态（`cursor.allTerminal()` 为 `true`） | 不再需要新结果 | 调用 `finishDag(...)` 进入整次运行的收尾并返回 |
| 还有节点未达终态 | `flights` 非空，至少有一个在途任务可能带回新结果 | 调用 `takeDagResult(...)` 等待/轮询一项完成结果，更新游标后继续循环 |
| 还有节点未达终态 | `flights` 为空，没有任何在途任务能提供新结果 | 记录 `DAG_DEADLOCK` 警告，以 `FinishCause.CALL_FAILED` 收口并返回 |

对应代码见 `RunAttempt` 主循环的就绪分支：

[RunAttempt · ready 为空时的收尾、死锁判定与等待分支](../../../../holdfast-core/src/main/java/io/github/ggbnffj/holdfast/internal/runtime/RunAttempt.java#L2121-L2132)

```java
List<ExecutionPlan.NodePlan> ready = readyDagNodes(plan, cursor, flights.keySet());
if (ready.isEmpty()) {
    if (cursor.allTerminal()) {
        finishDag(run, state, holder, plan, cursor, budget, ledger);
        return;
    }
    if (flights.isEmpty()) {
        LOGGER.warn(DAG_DEADLOCK);
        settle(run, state, holder, FinishCause.CALL_FAILED, "");
        return;
    }
    DagNodeResult result = takeDagResult(completion, flights, flightIds, DAG_POLL_MILLIS);
```

注意 1.0 中 `finishDag` 的调用参数末尾多了一个 `ledger`（`DagBudgetLedger` 预算账本）：开启节点预算后，图的收尾和节点派发都要经过这本账做预算核对（见本文最后一节 [DAG 节点预算](#dag-节点预算与-run-联合约束)）。

三个出口的含义不能混淆：

1. **`cursor.allTerminal()` 后调用 `finishDag` 返回**：这里的 `return` 只表示 DAG 调度循环不再派发任何节点、进入收尾。不能仅凭 `allTerminal` 或 `finishDag` 这个名字推出「业务一定成功」——`finishDag` 内部还会检查预算是否超限，并逐一检查图的出口（sink）节点状态：只有全部出口都是 `ToolStatus.SUCCEEDED` 才以 `FinishCause.GOAL_REACHED` 完成，否则按出口是否含 `REJECTED` 分别给出 `FinishCause.REJECTED` 或 `FinishCause.CALL_FAILED`（未到达终态的节点不属于 `allTerminal` 分支）。
2. **`flights.isEmpty()` 但 `!cursor.allTerminal()`**：这才是真正的无法推进故障分支。图里还有未定局节点，但候选列表为空、也没有任何在途工作会带回结果来解开依赖（例如异常状态组合下的死锁）。内核记录 `DAG_DEADLOCK` 日志并调用 `settle(..., FinishCause.CALL_FAILED, "")` 终止运行，而不是永远空等。
3. **最后的 `takeDagResult(...)`**：既不是结束，也不是失败，而是正常的在途结果等待。它从 `ExecutorCompletionService`（`completion`）按 `DAG_POLL_MILLIS` 间隔尝试取回一项已完成的节点结果；取到后交给 `applyDagResult` 写入条目与游标（代码在后续行），再 `continue` 回到循环开头重算 `ready`。

<details>
<summary>实际上游还没回来，为什么不立即反复重扫候选集合？</summary>

在没有新结果返回的几微秒内连续重扫 `frontier`，每个前驱的 `status` 和 `attempts` 都没变，算出来的 `ready` 只会是同一个空列表，纯粹空转耗 CPU。先调用 `takeDagResult` 等在途完成事件，拿到结果并更新游标后再重算，依赖判断才有发生变化的可能。按 `DAG_POLL_MILLIS` 间隔检查也不是永久无感知地堵死线程——超时或周期到达后循环仍会重新检查执行权、关闭与取消信号。

读[并行分支与汇合时序实验](../../../../holdfast-core/src/test/java/io/github/ggbnffj/holdfast/internal/runtime/DagOrchestrationTest.java#L156-L181)（`shouldRunReadOnlyBranchesInParallelAndWaitForTheAggregate`）时，可以把断点停在 `left`、`right` 两个只读节点已发出、`join` 尚未开始的位置：这一刻 `ready` 为空、`flights` 非空，正好对应上表第 2 行。测试断言 `join` 的 `NODE_STARTED` 同时晚于 `left` 和 `right` 的 `NODE_FINISHED`；如果把「暂时没有新活可派」写成「全部完成」，这个用例就会立刻抓出「漏掉汇总提前交付」的错误。

</details>

## 上游失败的传递：由 RULE 汇总节点消费分支失败

设计容错汇总时，上游失败本身就是一种需要传给下游的输入信息。假设汇总节点的业务职责是「两份数据都在就出完整报告，缺一份就产出带缺失说明的降级报告」，那么如果调度器在任意节点 `FAILED` 时立即向上抛异常终止运行，`summary` 规则就永远没有机会被调用。

`shouldIsolateABranchFailureAndLetTheAggregateDecide` 故意定义了一个名为 `failureObserved` 的规则谓词来观察上游失败——它要求 `join` 在 `bad` 失败的情况下依然能拿到执行机会并作出判断：

[DagOrchestrationTest · shouldIsolateABranchFailureAndLetTheAggregateDecide](../../../../holdfast-core/src/test/java/io/github/ggbnffj/holdfast/internal/runtime/DagOrchestrationTest.java#L190-L198)

```java

executor.runAll();

assertThat(status(handle)).isEqualTo(RunStatus.COMPLETED);
assertThat(dagTools.failureObserved()).isTrue();
assertThat(nodeFinished(handle)).filteredOn(finished -> finished.nodeId().equals("bad"))
        .singleElement().satisfies(finished -> assertThat(finished.status()).isEqualTo(ToolStatus.FAILED));
assertThat(nodeFinished(handle)).filteredOn(finished -> finished.nodeId().equals("good"))
        .singleElement().satisfies(finished -> assertThat(finished.status()).isEqualTo(ToolStatus.SUCCEEDED));
```

运行下方的 Maven 命令可以复跑这个分支隔离用例：

```bash
mvn -pl holdfast-core "-Dtest=DagOrchestrationTest#shouldIsolateABranchFailureAndLetTheAggregateDecide" test
```

这组断言把「业务容错」和「掩盖错误」区分开了，四条缺一不可：

- `status(handle)` 为 `RunStatus.COMPLETED`：出口 `join` 成功结束，整次运行正常完成。
- `dagTools.failureObserved()` 为 `true`：汇总谓词在代码里确实感知到了失败输入（该布尔标记由规则侧观测后置位），不是调度器悄悄忽略 `bad`、按全量成功把 `join` 糊弄过去。
- `nodeId = "bad"` 的 `NodeFinished.status()` 为 `ToolStatus.FAILED`：坏分支自己的历史记录仍然是失败，没有被篡改或抹除，单看这一个节点绝不能得出成功结论。
- `nodeId = "good"` 的 `NodeFinished.status()` 为 `ToolStatus.SUCCEEDED`：正常分支的结果如实保留为成功，汇总器拿到的是「一份成功 + 一份明确失败」的完整终态组合。

也就是说，调度器没有替业务决定「分支失败能不能接受」，而是把每个分支的定局结果如实送达，把「结果够不够用」留给 `RULE` 规则去判断。

<details>
<summary>把坏分支换成一个仍在运行的查询，能用同样的理由让汇总先出结论吗？</summary>

不能。已知定局失败和结果尚未返回是两回事：前者 `terminal` 为 `true`，后者前驱 `status` 尚未定局（或在重试窗口内还会变化），`frontier()` 里的 `ready` 直接就是 `false`，`join` 连候选资格都拿不到，更谈不上「先给出结论」。

对照[只读分支并行与汇合用例](../../../../holdfast-core/src/test/java/io/github/ggbnffj/holdfast/internal/runtime/DagOrchestrationTest.java#L156-L181)：独立的 `left`、`right` 只读节点有机会并发执行（测试断言 `dagTools.maxConcurrency()` 为 2），但 `join` 的 `NODE_STARTED` 被严格约束在两个前驱的 `NODE_FINISHED` 之后（断言 `joinStarted > leftFinished` 且 `joinStarted > rightFinished`）。调度器提供的是「所有前驱都到达终态后才放行汇合」这一时机保证；材料到齐之后业务上合不合用，再交给规则节点判断。

</details>

## 只读节点重试时的进度判定：按节点当前状态而非事件计数

再考虑会恢复的故障：一个偶尔不可用的只读工具节点 `flaky`（`maxRetries = 1`），第 1 次调用返回 `FAILED`，第 2 次重试成功返回 `SUCCEEDED`，且两次尝试使用同一个 `callId`（用例名 `shouldRetryAReadOnlyNodeWithTheSameCallId` 强调的就是同调用标识下重试）。

如果给调度器写一条「收到一条节点结束通知，就从下游剩余依赖计数里减一」的规则，在单次尝试就成功的演示里看似很好用，遇到重试就会出大问题。先看几个容易误读的信号：

| 观察到的信号 | 最危险的误读 | 应继续核对的事实 |
| --- | --- | --- |
| 出现第 1 条 `NodeFinished(FAILED)` | 这条分支已经定局结束 | 本次错误是否 `retryable`、`attempts()` 是否已超过 `maxRetries()` |
| 同一 `nodeId` 再次出现 `NodeStarted` | 图里多执行了一个新节点 | 这是同一节点的新一次尝试：`attempts()` 加 1，并清除上一次结束状态 |
| 随后出现 `NodeFinished(SUCCEEDED)` | 第 1 次失败记录是伪造的 | 两次结束都真实发生过；当前节点进度取最近一次状态 `SUCCEEDED`，两条历史条目都保留 |

换个角度看测试目标：图上定义的工具节点只有一个 `flaky`，但「图上有几个节点定义」和「工具方法实际被调用了几次」是两个维度。如果按「一个节点只调用一次工具」来写断言，就会忽略重试：

```java
// 教学反例：下面是待检验的猜想，不是项目断言
assertThat(dagTools.flakyCalls()).isEqualTo(1);
```

上面这段断言是故意写错的猜想，不会放进工程编译。运行下方的原测试用例，或查看[原测试对应位置](../../../../holdfast-core/src/test/java/io/github/ggbnffj/holdfast/internal/runtime/DagOrchestrationTest.java#L357-L365)中的真实断言（约第 365 行），确认 `flaky` 工具的实际调用次数（原测试不包含这段反例）。

```bash
mvn -pl holdfast-core "-Dtest=DagOrchestrationTest#shouldRetryAReadOnlyNodeWithTheSameCallId" test
```

<details>
<summary>核对结果：如果错误明确不可重试，还需要用完重试次数才算终态吗？</summary>

先看原测试的完整断言：

[DagOrchestrationTest · shouldRetryAReadOnlyNodeWithTheSameCallId](../../../../holdfast-core/src/test/java/io/github/ggbnffj/holdfast/internal/runtime/DagOrchestrationTest.java#L364-L368)

```java
assertThat(status(handle)).isEqualTo(RunStatus.COMPLETED);
assertThat(dagTools.flakyCalls()).isEqualTo(2);
assertThat(entries(handle)).filteredOn(entry -> entry.type() == EntryType.NODE_STARTED).hasSize(2);
assertThat(nodeFinished(handle)).extracting(EntryPayload.NodeFinished::status)
        .containsExactly(ToolStatus.FAILED, ToolStatus.SUCCEEDED);
```

用 `DagCursor` 内部 `recordStarted` 与 `recordFinished` 的更新逻辑理解这组数字：

- `recordStarted` 把 `started` 置为 `true`、`attempts()` 加 `1`，并把当前 `status` 清回 `null`（准备接收新一轮结果）。所以条目流里 `EntryType.NODE_STARTED` 有 2 条，表示同一个逻辑节点 `flaky` 实际启动了两次尝试，而不是图里有两个同名节点。
- `recordFinished` 把状态、输出、用量、错误写入该节点的当前进度，`started` 置回 `false`。条目流按顺序留下 `ToolStatus.FAILED` 和 `ToolStatus.SUCCEEDED` 两条结束记录——历史不被物理改写，第一次失败真实发生过；而 `progress.get("flaky").status()` 反映的是最新一次结果 `SUCCEEDED`，`terminal` 返回 `true`。
- `dagTools.flakyCalls()` 为 `2` 直接证明工具方法进了两次；运行最终 `status(handle)` 为 `RunStatus.COMPLETED`，证明第二次成功后下游与收尾正常推进。

这也说明「看到一条结束事件就把依赖计数减一」为什么不可靠。把它放到一个双前驱场景做推演（这是基于计数规则的逻辑推演，上面的单节点测试专门提供「同一节点确实会产生多次结束记录」这一证据）：假设汇总节点 `summary` 等 `A` 和 `B` 两个前驱，`A` 第 1 次失败、第 2 次成功，`B` 仍在运行。如果每收到一条结束通知就减 1，`A` 的两条 `NodeFinished` 会把 `summary` 的两个等待名额全部扣成 0，在 `B` 还没回来时错误放行汇总。正确做法是按 `nodeId` 查询当前 `progress` 并判断 `terminal(...)`：现在 `A` 已终态、`B` 未终态，`summary` 继续等待。无论中间发过多少次重试通知，每个前驱在依赖检查里只占一个位置。

再回答本折叠块的问题：无需机械耗尽 `maxRetries`。`terminal` 在判断次数上限之前先看 `if (!node.retryable()) return true;`——不可重试的错误一旦发生就直接定局。对照[不可重试错误的对照用例](../../../../holdfast-core/src/test/java/io/github/ggbnffj/holdfast/internal/runtime/DagOrchestrationTest.java#L520-L531)（`shouldNotRetryANonRetryableModelFailure`）：`auth` 模型节点配置了 `maxRetries = 3`，但假模型抛出的是鉴权失败 `ModelErrorCategory.AUTHENTICATION_FAILED`。最终运行状态为 `RunStatus.FAILED`，`model.requests()` 只有 `1` 次（断言说明 `"鉴权失败不重试，只调用一次"`），`nodeFinished` 也只有一条 `ToolStatus.FAILED`。鉴权失败属于不可重试错误，`node.retryable()` 为 `false`，`terminal` 在次数判断之前就返回了 `true`——错误类别是否可重试的优先级高于剩余重试次数。

依赖判定时，先把每位直接前驱的当前进度逐一检查是否 `terminal`；全部前驱定局之后，「上游有失败记录，数据还能不能用」才是留给下游业务规则回答的下一问。

</details>

## 就绪判定退化为只认成功的影响

`terminal` 与 `succeeded` 的区别决定了失败能否以显式输入的形式流向容错节点。如果把终态判定改窄成只认成功，整张图的容错语义会立刻改变。

<details>
<summary>核对结论：若把 terminal 换成只认成功，失败分支的下游将失去执行机会</summary>

如果把 `terminal` 换成只认 `ToolStatus.SUCCEEDED`，那么以 `FAILED` 定局的分支（如 `bad`）在下游眼里就**永远不算就绪前驱**：`join` 永远不会进入 `frontier()`。此时若其他在途任务都跑完了，`flights` 变为空，主循环会走到 `flights.isEmpty()` 分支，按 `DAG_DEADLOCK` 警告和 `FinishCause.CALL_FAILED` 把运行判为失败——`join` 处理坏分支的代码一行也没机会跑。

因此，「分支失败隔离 + 汇总规则决定能否交付」依赖的正是 `terminal` 对不可重试失败的承认。反过来，如果某个业务**要求输入数据必须齐全且全部成功**才能汇总，应当在汇总 `RULE` 谓词或下游业务校验里明确检查并拒绝不完整输入（返回非 `SUCCEEDED` 或抛出业务可识别的失败结果），而不能假设调度器已经替业务检查了数据质量——调度器保证的是「前驱不再变化」，不保证「前驱全部成功且业务数据合格」。

</details>

## DAG 节点预算与 Run 联合约束

前面讲 Run 预算时，约束对象是整条运行的累计消耗（见 [回合预算管理](../03-运行主循环/02-回合预算管理.md)）。在一张并行 DAG 里，这带来一个自然的需求：「整张图还剩 100 个 token，能不能限制某个查询分支最多用 10 个，别让它一个节点把其他分支的额度吃光？」

1.0 在 ticket 10（候选增强 E2，规格 D5）加入了 **DAG 节点预算**，并且作为**默认关闭的可选开关**交付：配置键 `holdfast.dag.node-budget-enabled` 默认 `false`。开关关闭时，即使 `DagDefinition.Node` 上填了 `budget(...)` 字段，节点预算也**完全不生效**，行为与只按 Run 预算计算完全一致（测试 `shouldIgnoreNodeBudgetWhenTheSwitchIsOff` 与 `shouldEnforceTheNodeBudgetOnlyWhenEnabled` 专门对照这一点）。开放公开节点 `budget` 字段本身保持兼容，但是否执行由开关决定。

### 核心原则：只能收紧，不能放宽；未配置继承 Run

`DagBudgetLedger`（内核内部共享账本）在每次派发节点尝试前同步执行 `checkStart`，结束后 `settle` 结算并释放未用预占。它的两条核心约束是：

- **节点上限只能收紧整次运行的剩余额度，绝不能给节点额外扩充预算**。实际生效额度取「节点剩余额度」与「Run 当前剩余额度」中更严格的那一个（未给节点配置 `budget` 时直接继承 Run 剩余约束，`shouldInheritRunRemainingWhenNodeBudgetIsAbsent`）。
- **四项预算字段的正数约束与「适用维度」要分开看**：`Budget` 记录类要求 `maxTurns`、`maxToolCalls`、`maxTokens`、`maxWallClock` 四项都填**正数**（不能填 0 表示无限）。但单步的 DAG 节点并不会执行多轮循环，所以账本只按**节点类型**挑选适用的维度来比较，其余字段即使填了正数也不参与判断（见 [DagBudgetLedger.checkStart 的 token 分支](../../../../holdfast-core/src/main/java/io/github/ggbnffj/holdfast/internal/runtime/DagBudgetLedger.java#L194-L206)）：

```java
long maxTokens = runBudget.maxTokens();
long runTokens = total(record.usage()) + reservedTokensTotal;
boolean runTokenBreach = runTokens >= maxTokens;
long nodeTokenUsed = nodeTokens.getOrDefault(node.id(), 0L);
Long nodeTokenLimit = node.type() == DagDefinition.NodeType.MODEL && node.budget() != null
        ? node.budget().maxTokens() : null;
boolean nodeTokenBreach = nodeTokenLimit != null && nodeTokenUsed >= nodeTokenLimit;
if (nodeTokenBreach) {
    if (runTokenBreach && maxTokens < nodeTokenLimit) {
        return new Breach(BudgetScope.RUN, BudgetGate.TOKENS, runTokens, maxTokens, null);
    }
    return new Breach(BudgetScope.NODE, BudgetGate.TOKENS, nodeTokenUsed, nodeTokenLimit, node.id());
}
```

看 `nodeTokenLimit` 那一行的三元表达式：`node.type() == MODEL` 为真才取 `node.budget().maxTokens()`，否则一律是 `null`！据此把适用维度整理成下表（对应测试 `shouldIgnoreNonApplicableDimensionsOnToolNodes` / `OnModelNodes` / `OnRuleNodes`）：

| 节点类型 | 参与节点级判断的预算维度 | 明确不参与判断（即使填了值） |
| --- | --- | --- |
| `TOOL`（工具节点） | 工具调用次数（尝试次数）、墙钟时限 | `maxTokens`（节点级 token 不用于工具节点判断）、`maxTurns`（回合维度对所有单步节点均不适用） |
| `MODEL`（模型节点） | token 数、墙钟时限 | 节点级 `maxToolCalls`、`maxTurns`（Run 级工具次数与回合约束仍照常约束运行整体） |
| `RULE`（规则节点） | 仅墙钟时限 | 节点级 `maxTokens`、`maxToolCalls`、`maxTurns` |

Run 级本身的约束不会被豁免：Run 的回合数检查在 `checkStart` 最前面（`record.turnCount() + inFlightTurns.size() >= maxTurns` 直接按 Run 回合耗尽拦截），Run 级工具次数、token 与墙钟也都照常检查。

### 归因给谁：是节点自己的上限到了，还是 Run 剩余被别的分支分光了

`DagBudgetLedger` 判断耗尽时不仅返回「停了」，还返回一个 `Breach(scope, gate, used, limit, nodeId)`，其中 `scope` 是内部枚举 `BudgetScope.RUN` 或 `BudgetScope.NODE`（`code` 分别为 `"run"`、`"node"`），用来区分责任归属：

- 如果节点自身额度到了（`nodeTokenBreach` 为真）：先看 Run 是不是也到了且 **Run 上限比节点上限更小**（`maxTokens < nodeTokenLimit`），若是则归因给 `RUN`；否则归因给 `NODE`，`Breach` 里带上 `node.id()`。
- 墙钟归因多了一层按时间折算的比较（见 `checkStart` L217–L223）：因为节点墙钟起点比 Run 受理时刻晚（节点可能排在后面才开始），会比较「节点墙钟上限」与「节点开始时 Run 剩余的墙钟」——如果节点墙钟上限比当时 Run 剩余墙钟还宽裕，说明真正卡住它的是 Run 总墙钟，归因给 `RUN`。

归因到哪个作用域，直接决定遥测和测试里数哪个计数器：`scope == RUN` 计入 `runBudgetEvents()`，事件闸门名为 `BudgetGate` 原名（如 `TOKENS`）；`scope == NODE` 计入 `nodeBudgetEvents()`，闸门名带 `node.` 前缀（如 `node.tokens`）。**沿用已有的 `BudgetExhausted` 遥测事件结构，不新增公开密封接口事件类型**；同时节点标识只进入返回的耗尽元数据与日志，**不放进低基数指标标签**（避免按节点数爆炸指标基数）。无论哪种预算耗尽，运行的 `FinishCause` 都是 `BUDGET_EXHAUSTED`。

### 并发预留与预占结算：不能让三个分支都看见「还剩 5」

如果并行分支只在各自结束时才扣账，3 个分支同时看见「Run 还剩 5」，会一起跑出去总共花掉 15。`DagBudgetLedger` 在 `checkStart` 通过之后、写入 `node.started` 之前调用 `startAttempt` **同步预占额度**，用 `reservedTokensTotal` 把在途节点的预留先扣掉（[DagBudgetLedger.startAttempt 的 token 预占](../../../../holdfast-core/src/main/java/io/github/ggbnffj/holdfast/internal/runtime/DagBudgetLedger.java#L250-L262)）：

```java
long maxTokens = runBudget.maxTokens();
long available = Math.max(0L, maxTokens - total(record.usage()) - reservedTokensTotal);
long nodeTokensBefore = nodeTokens.getOrDefault(node.id(), 0L);
Long nodeLimit = node.budget() != null ? node.budget().maxTokens() : null;
long reservation;
if (nodeLimit == null) {
    reservation = available;
} else {
    reservation = Math.min(Math.max(0L, nodeLimit - nodeTokensBefore), available);
}
reservedTokens.put(node.id(), reservation);
reservedTokensTotal += reservation;
effectiveTokenLimits.put(node.id(), nodeTokensBefore + reservation);
```

看 `available` 的计算：不仅减掉 `record.usage()`（已落库用量），还减掉 `reservedTokensTotal`（其他在途节点已经占走的预留）。预占量取 `min(节点剩余额度, Run 可用剩余)`。节点结束时 `settle` 释放未用完的预留并按实际用量入账，异常放弃时 `abandon` 释放预留；`checkStart` / `startAttempt` / `settle` 都是 `synchronized` 方法，由 DAG 调度线程串行调用，检查与预占不会交错。

用 `shouldReserveTokensAcrossParallelModelNodes` 把并发抢占和归因算清楚：设 **Run 总 token 上限为 10**，并排 3 个模型节点 `a`、`b`、`c` **各自节点上限为 5**，假模型每次返回用量 `5`。每个节点花 5 在自己的上限内是合法的，前两个节点预占后就把 Run 的 10 占满了（见 [测试断言](../../../../holdfast-core/src/test/java/io/github/ggbnffj/holdfast/internal/runtime/DagNodeBudgetTest.java#L503-L514)）：

```java
RunRecord failed = store.run(handle.runId()).orElseThrow();
assertThat(failed.status()).isEqualTo(RunStatus.FAILED);
assertThat(failed.finishCause()).isEqualTo(FinishCause.BUDGET_EXHAUSTED);
assertThat(parallel.requests()).as("只剩一份额度，第三个分支不派发").hasSize(2);
assertThat(parallel.maxConcurrency()).isEqualTo(2);
assertThat(totalTokens(failed.usage())).as("实际消耗不超 Run 上限").isLessThanOrEqualTo(10L);
assertThat(telemetry.runBudgetEvents()).singleElement().satisfies(event -> {
    assertThat(event.gate()).isEqualTo(BudgetGate.TOKENS);
    assertThat(event.used()).isEqualTo(10L);
    assertThat(event.limit()).isEqualTo(10L);
});
assertThat(telemetry.nodeBudgetEvents()).isEmpty();
```

注意最后两个计数器：虽然图里给每个节点都设了 `5` 的节点上限，但失败的却是 **`runBudgetEvents()`（计数 1 条，`gate` 为 `TOKENS`）而 `nodeBudgetEvents()` 为空**！原因是前两个并行分支确实正常执行完了（模型调用 2 次、总用量恰好 10），轮到第三个分支时它自己才用了 0、没到它的节点上限 5，它是被 **Run 剩余额度耗尽（`runTokens = 10 >= 10`）** 拦下的，因此归因给 Run 而不是节点。对照 `shouldOnlyTightenTheRemainingRunBudget` 与 `shouldAttributeNodeBudgetExhaustionBeforeRunBudget` 就能看清两种归因何时相反。

### 墙钟起点、审批与接管：已用量和预算绝不因中断而清零

节点预算在异常恢复场景下有四条必须守住的规则（都有独立测试）：

1. **墙钟起点分离**：`runElapsed` 从运行 `record.createdAt()`（受理时刻）起算，中间的审批等待、挂起、接管时间全都计入；`nodeElapsed` 则从该节点**首次 `node.started` 的时刻**（`nodeWallStart` 用 `merge(..., 取最早值)` 记录）起算。因此一个节点排队等审批等了 10 秒还没真正开始，**不会吃掉节点自己的墙钟预算**（`shouldStartNodeWallClockAfterApprovalWait`），但会正常消耗 Run 的总墙钟（`shouldKeepRunWallClockAcrossApprovalWait`）。
2. **审批、取消不复位已用量**：已消耗的回合、工具尝试和 token 在 `shouldKeepRunUsageAcrossApprovalWait`、`shouldKeepUsageAcrossCancel` 中验证保持不变；被拒绝的写节点已按拒绝流程收口，不会被误报成预算耗尽（`shouldKeepRejectedWriteNodeWithoutFalseBudgetExhaustion`）。
3. **接管从条目重建账本，已完成节点不重跑**：`DagBudgetLedger` 构造器（[恢复重建代码](../../../../holdfast-core/src/main/java/io/github/ggbnffj/holdfast/internal/runtime/DagBudgetLedger.java#L84-L125)）扫描当前 `runId` 的条目恢复用量——`ToolCallRequest` 与 `TOOL` 节点 `NodeStarted` 恢复工具尝试计数，`NodeFinished` 恢复模型节点 token 与 `nodeWallStart`，已完成节点集合不再参与派发（`shouldSkipCompletedNodesAndKeepRunUsageAfterTakeover`、`shouldRestoreNodeUsageAfterTakeover`）。
4. **接管补判「已完成但没来得及查预算」的节点**：上一个实例如果在节点跑完提交结果后、执行预算检查前崩溃，新实例不能装没看见——构造器会算 `initialBreach` 检查已完成节点的结束结果是否已超节点预算（`shouldReportNodeBudgetExceededByAFinishedNodeAfterTakeover`），恢复后优先报告这笔初始超限，不再派发新工作。而节点配置本身也在配置快照里（测试 `shouldRoundTripNodeBudgetThroughConfigSnapshot`），换实例后不会因为配置来源不同把上限读丢。审批与恢复不重复写由 `shouldNotDuplicateApprovalOrWriteAfterRecovery` 验证。

```bash
mvn -pl holdfast-core "-Dtest=DagNodeBudgetTest#shouldReserveTokensAcrossParallelModelNodes+shouldOnlyTightenTheRemainingRunBudget+shouldIgnoreNonApplicableDimensionsOnToolNodes+shouldStartNodeWallClockAfterApprovalWait+shouldRestoreNodeUsageAfterTakeover+shouldIgnoreNodeBudgetWhenTheSwitchIsOff" test
```


## 口述总结

这篇讲 DAG 怎么挑下一个节点，以及 1.0 加的节点预算。就绪看的是前驱到达终态 terminal，不是成功 succeeded，这样失败分支也能把失败当输入交给容错汇总节点；就绪为空时看三种情况：全终态就收尾，还有在途任务就等结果，没候选也没在途才是死锁失败。节点预算开关默认关闭，开了以后只能收紧 Run 剩余额度：工具节点比工具次数和墙钟，模型节点比 token 和墙钟，规则节点只比墙钟。派发前同步预占防并发超支，谁耗尽归谁账，Run 从受理算墙钟而节点从首次开始算。

---

[← DAG 定义校验](03-DAG定义校验.md)　·　[返回目录](../README.md)　·　[DAG 游标重建 →](05-DAG游标重建.md)

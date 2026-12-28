# DAG 定义校验：结构规则、引用检查与拦截时机

假设一个 DAG 中有个节点要执行写备注工具 `writeNote`。构造节点时写成 `node("write", DagDefinition.NodeType.TOOL, "writeNote", inputs, outputKey, false, ...)`，最后一个布尔参数 `write` 传成了 `false`。这张图没有环、依赖边齐全，引用的工具名 `"writeNote"` 也真实注册在宿主工具表里——但这样的图能按只读节点安全调度吗？

不能。写工具被标成只读后，调度器可能把它和其他只读分支并发派发，风险声明也与实际副作用不符。难点在于：**单看图结构看不出 `writeNote` 会不会写业务表，必须结合宿主的工具登记信息核对节点的 `write` 声明。** 这也是 DAG 定义校验分层进行的根本原因。

## DAG 校验的三个层次：结构合法性、宿主引用与业务语义

DAG 从定义到执行要过三层检查，每一层掌握的材料不同，能回答的问题也不同：

1. **图结构校验**（`DagDefinition` 构造时完成，不依赖宿主注册表）：检查节点列表非空、节点 ID 非空白且不重复、边两端节点存在、无自环与重复边、`inputs` 与直接前驱边一致，以及整张图无环。这些错误只看定义本身就能判定。
2. **引用与风险声明校验**（`ExecutionPlanCompiler` 编译 `ExecutionPlan` 时完成，依赖宿主提供的 `DefinitionReferences`）：核对 `TOOL` 节点引用的工具已注册、`MODEL` 节点引用的模型渠道存在、`RULE` 节点引用的命名谓词已注册，并检查指向写工具的 `TOOL` 节点是否声明了 `write = true`。定义里只写了字符串名字，真实存在性和风险属性要查宿主的登记信息才能知道。
3. **业务语义校验**（内核无法替代宿主完成）：例如把上周订单数据接到了本周口径的参数位置，只要来源节点 ID、依赖边和引用名都合法，内核结构检查就会放行。统计口径对不对，仍需业务侧用已知数据验证结果。

先把第 1 层里的「无环」说透。假设 `MODEL` 节点 `a` 的输入需要 `b` 的输出，`b` 的输入又需要 `a` 的输出，对应边 `a -> b` 和 `b -> a`。即使给调度器分配两条空闲线程也不会更快：两个节点的前驱都未达终态，缺的不是执行线程，而是第一个能开始计算的输入。如果不提前拒绝，运行时没有任何节点能进入就绪候选，最终只能触发死锁保护报错。

看 `OrchestrationDefinitionsTest` 怎样在定义构造阶段拦截环：

[OrchestrationDefinitionsTest · 构造包含 a↔b 环的定义](../../../../holdfast-core/src/test/java/io/github/ggbnffj/holdfast/OrchestrationDefinitionsTest.java#L134-L139)

```java
assertThatThrownBy(() -> new DagDefinition(
        List.of(node("a", DagDefinition.NodeType.MODEL, CHANNEL, Map.of("b", "out"), "out"),
                node("b", DagDefinition.NodeType.MODEL, CHANNEL, Map.of("a", "out"), "out")),
        List.of(new DagDefinition.Edge("a", "b"), new DagDefinition.Edge("b", "a"))))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("存在环");
```

注意断言包住的是 `new DagDefinition(...)` 这一行，测试根本没有创建运行、也没有发送用户输入。异常类型是 `IllegalArgumentException`，消息包含 `"存在环"`（对应内部常量 `CYCLE = "DAG 存在环"`，由拓扑排序访问节点数少于节点总数触发）。把可静态判定的结构错误拦在构造期，能避免运行期把「图配置成环」误诊为「某个模型或工具响应缓慢」。

## 结构校验与编译期引用校验的分工

两层校验共用一张图，但执行时机和输入材料不同：

```mermaid
flowchart LR
  D["定义：节点、输入、边"] --> S["检查结构"]
  S --> C["编译时核对实际引用"]
  R["宿主登记的工具和模型"] --> C
  C --> P["可交给执行器的计划"]
```

结构检查只需要 `nodes`、`edges` 和各节点的 `inputs`，见 [OrchestrationDefinitionsTest 中缺失依赖、非直接前驱与环的用例](../../../../holdfast-core/src/test/java/io/github/ggbnffj/holdfast/OrchestrationDefinitionsTest.java#L124-L152)。引用检查则必须等到编译计划时，由 `ExecutionPlanCompiler` 拿着 `DefinitionReferences`（宿主已登记的工具 `tools()`、写工具 `writeTools()`、模型渠道 `modelChannels()`、命名谓词 `predicates()` 集合）逐个核对 `node.reference()`。

先看 `TOOL` 分支怎样同时检查「工具存在」和「写声明一致」：

[ExecutionPlanCompiler.checkReference · TOOL 节点工具存在性与写声明检查](../../../../holdfast-core/src/main/java/io/github/ggbnffj/holdfast/internal/orchestration/ExecutionPlanCompiler.java#L137-L143)

```java
if (node.type() == DagDefinition.NodeType.TOOL && !references.tools().contains(node.reference())) {
    throw new IllegalArgumentException(NODE_TOOL_UNKNOWN + node.reference());
}
if (node.type() == DagDefinition.NodeType.TOOL && references.writeTools().contains(node.reference())
        && !node.write()) {
    throw new IllegalArgumentException(NODE_WRITE_UNDECLARED + node.reference());
}
```

两个 `if` 对应两种不同的配置错误：

- **第一个 `if`：引用未注册**。节点 `reference()` 不在 `references.tools()` 中，抛 `NODE_TOOL_UNKNOWN` 异常。工具根本没注册，执行时不可能调成功，直接拦截。
- **第二个 `if`：写风险未声明**。`node.reference()` 确实在 `tools()` 里（能过第一关），但它同时属于 `references.writeTools()`，而节点却标了 `write() == false`，抛 `NODE_WRITE_UNDECLARED` 异常。这一检查很有价值：工具找得到也会失败。因为调度器依据 `node.write()` 决定并发策略（只读节点可并行，写节点并发恒为 1）与风险治理路径，把写工具伪装成只读会破坏调度安全，所以宁可明确报配置错误，也不把一笔写操作当成查询放出去。

（同一方法紧接着还有 `MODEL` 对 `references.modelChannels()`、`RULE` 对 `references.predicates()` 的存在性检查，本文后面讲请求级覆盖计划时会用到 `RULE` 分支。）

引用核对通过后，编译器把公开定义转成调度器消费的 `NodePlan`：

[ExecutionPlanCompiler.compileDag · 核对引用并构造 NodePlan](../../../../holdfast-core/src/main/java/io/github/ggbnffj/holdfast/internal/orchestration/ExecutionPlanCompiler.java#L116-L122)

```java
List<ExecutionPlan.NodePlan> nodes = new ArrayList<>(definition.nodes().size());
for (DagDefinition.Node node : definition.nodes()) {
    checkReference(node, references);
    nodes.add(new ExecutionPlan.NodePlan(node.id(), node.type(), node.reference(), node.inputs(),
            node.outputKey(), node.write(), node.timeout(), node.maxRetries(), node.budget(),
            predecessors(node.id(), definition.edges())));
}
```

每个 `NodePlan` 保留了节点的标识 `id()`、类型 `type()`、引用目标 `reference()`、输入映射 `inputs()`、输出键 `outputKey()`、写标记 `write()`，以及超时 `timeout()`、最大重试次数 `maxRetries()`、节点预算 `budget()`。最后一个参数 `predecessors(node.id(), definition.edges())` 从所有依赖边里汇总出该节点的**直接前驱集合**——即「我开始之前必须等谁结束」。后续调度器直接读这个集合判断就绪，不需要去解析节点的自然语言描述猜测顺序。

<details>
<summary>计划对象中能看到某个参数字段，是否代表它在执行时一定独立生效？</summary>

不能直接画等号。字段出现在 `NodePlan` 里只说明编译阶段把它保留了下来；要承诺它运行时有效，还必须找到执行路径中实际读取并强制检查该字段的代码，再通过限制两侧输入的实验验证。

以 `node.budget()` 为例：单节点预算字段与整次运行的总预算不是同一项保障。按节点预算（`NodeBudget`）的设计规则，只有显式开启 `holdfast.dag.node-budget-enabled` 时节点预算才生效（默认关闭，关闭时 `budget` 字段不改变执行行为）；即便开启，节点预算也只能在运行剩余预算的基础上进一步收紧（取两者更严格者），不能突破运行总预算。看到计划里存了配置，和证明它按预期约束了执行，中间还差执行点与实验证据。

</details>

## 业务语义校验的边界：结构与引用合法不等于业务口径正确

即使结构检查与引用检查都通过，也不能保证业务结论正确。内核不知道业务字段背后的统计口径。

举一个具体的映射错误：图中有上游节点 `lastWeekOrders`（查询上周订单数）和 `thisWeekOrders`（查询本周订单数），下游规则节点 `summary` 有个输入参数期望接收本周订单数。若配置把 `summary` 的边写成 `lastWeekOrders -> summary`，`inputs` 写成 `Map.of("lastWeekOrders", "currentWeekTotal")`，并把 `lastWeekOrders` 注册为合法工具/模型节点——结构检查会发现 `lastWeekOrders` 是已存在的直接前驱、边与输入键互相覆盖，`summary` 的引用与字段名也都非空，于是全部放行。

但对 `checkInputs` 来说，`inputs` 的键是来源节点标识、值是输出键/参数名，它只核对「来源是不是合法直接前驱、有没有漏掉前驱」，不理解 `"currentWeekTotal"` 这个业务参数应该装本周数据还是上周数据。这类口径错误只能靠业务测试用已知输入校验输出来发现，不能指望 DAG 校验器代替领域验收。

## 输入映射与依赖边的一致性校验

下面这个错误比写声明更隐蔽，因为图里没有任何非法名字。设三个合法的只读节点：A 查订单，C 查退货，B 算净收入。配置只声明了一条边 `A -> B`，却在 B 的 `inputs` 里同时映射了 A 和 C 的输出（例如 `Map.of("A", "orders", "C", "returns")`）。

这张图无环、A/B/C 三个 ID 都在节点列表里、`reference` 也都非空。但若调度器只看边 `A -> B`，A 一完成，B 的图前驱就「齐了」，调度器可能立刻启动 B——而 B 的业务计算还需要 C 的退货数据。在开发机上如果 C 恰好比 A 先返回，演示每次都能过；换到 C 偶尔网络变慢的环境里，B 就偶发拿不到数据。间歇性缺数比稳定报错难排查得多，因此内核在定义层强制 `inputs` 与直接前驱边双向一致。

先做正向检查（从 `inputs` 的键反查边）：

[DagDefinition.checkInputs · 输入来源必须是已登记的直接前驱](../../../../holdfast-core/src/main/java/io/github/ggbnffj/holdfast/DagDefinition.java#L186-L198)

```java
for (Node node : nodes) {
    Set<String> sources = predecessors.getOrDefault(node.id(), Set.of());
    for (String source : node.inputs().keySet()) {
        if (GOAL_SOURCE.equals(source)) {
            continue;
        }
        if (!ids.contains(source)) {
            throw new IllegalArgumentException(INPUT_SOURCE_UNKNOWN + source);
        }
        if (!sources.contains(source)) {
            throw new IllegalArgumentException(INPUT_SOURCE_NOT_DEPENDENCY + source);
        }
    }
```

这里把「来源节点存在」和「来源节点是直接前驱」分成两个问题，并且有一个明确的外部输入例外：

- `GOAL_SOURCE.equals(source)` 时直接 `continue`：`GOAL_SOURCE` 的值是 `"$goal"`，代表由外部请求带入的运行目标输入。它本来就来自用户/调用方，不要求你在 `nodes` 里再造一个名为 `"$goal"` 的上游节点，也不要求有对应的依赖边。
- `!ids.contains(source)`：来源名字连定义中的节点 ID 都不是，抛 `INPUT_SOURCE_UNKNOWN`（`"DAG 节点的输入映射引用了不存在的来源："`）。
- `!sources.contains(source)`：名字确实在 `ids` 里，但 `sources`（从 `edges` 中所有 `edge.to() == node.id()` 收集出的 `edge.from()` 集合）不包含它，抛 `INPUT_SOURCE_NOT_DEPENDENCY`。在我们的例子里，C 是合法节点，但没有 `C -> B` 这条边，`sources` 只有 `{A}`，因此在第三道判断抛 `INPUT_SOURCE_NOT_DEPENDENCY`（`"...非直接前驱：C"`）。

只有正向检查还不够，因为 `inputs` 里少写某个前驱也不会被上面的循环发现。所以紧接着做反向检查：

[DagDefinition.checkInputs · 每个直接前驱都必须在输入映射中声明](../../../../holdfast-core/src/main/java/io/github/ggbnffj/holdfast/DagDefinition.java#L199-L203)

```java
for (String source : sources) {
    if (!node.inputs().containsKey(source)) {
        throw new IllegalArgumentException(INPUT_MISSING + source);
    }
}
```

把两个集合写出来对照最清楚。以节点 B 为例：

- `sources`：由指向 B 的依赖边推导出的直接前驱集合；
- `node.inputs().keySet()`（去掉特殊键 `"$goal"` 后）：B 声明要接收的输入来源集合。

正向循环检查的是「第二个集合（除 `$goal`）里的每个元素都在 `ids` 和 `sources` 里」，反向循环检查的是「`sources` 里的每个元素都在 `node.inputs()` 的键里」。两个方向合起来，等价于要求**非 `$goal` 的输入来源集合与直接前驱集合完全相等**。

用编辑动作验证两个方向的必要性：

1. 给 B 补上边 `C -> B`，但不改 `inputs`（键仍只有 `"A"`）：正向循环通过，反向循环在 `source = "C"` 时因 `!node.inputs().containsKey("C")` 抛 `INPUT_MISSING`（`"DAG 节点的输入映射缺少前驱：C"`）。这表示调度器知道要等 C，但配置没说把 C 的哪份输出接到哪个参数上。
2. 反过来，只在 B 的 `inputs` 加上 `"C"`，不补边 `C -> B`：反向循环无需报错（`sources` 里的 A 仍在 `inputs` 中），但正向循环会在 `source = "C"` 处因 `sources` 不含 C 抛 `INPUT_SOURCE_NOT_DEPENDENCY`。

少做任何一边，都会留下「图看着连上了、运行时输入却接不齐」的配置。

<details>
<summary>已有 A → B、B → C 两条边时，C 能否直接在 inputs 里引用 A 的输出？</summary>

按这里的直接前驱规则不能。对节点 C 来说，`sources` 只包含直接指向 C 的 `B`（即 `{B}`），不包含间接上游 `A`。如果在 C 的 `inputs` 里写 `"A"`，会因为 `"A"` 不在 `sources` 中抛出 `INPUT_SOURCE_NOT_DEPENDENCY`（`"...非直接前驱：A"`）。

如果 C 确实需要用 A 的产物，有两种合规写法：

1. 显式补上依赖边 `A -> C` 并在 C 的 `inputs` 中声明 `"A"`。这让数据依赖与就绪依赖保持一致：C 在 A 和 B 都到达终态前不会被调度。
2. 让中间节点 B 在自己的输出中显式携带或透传 C 所需的数据，C 只从直接前驱 B 取输入。

可对照 [OrchestrationDefinitionsTest 中缺少输入与多余来源的用例](../../../../holdfast-core/src/test/java/io/github/ggbnffj/holdfast/OrchestrationDefinitionsTest.java#L143-L160) 核对两类报错。排查这类配置问题时，直接对 `sources` 和 `inputs().keySet()` 做集合差运算，比猜哪个节点执行更快可靠得多。

</details>

## 写工具节点的风险声明校验：单节点写工具反例

为了排除环、多分支汇合、输入映射等干扰，可以把复现场景压缩到最小：整张图只有一个 `TOOL` 节点 `id = "write"`，`reference = "write"`，`inputs` 只引用外部目标 `GOAL`（`"$goal"`），`write` 参数为 `false`。智能体也正常声明了允许工具集合 `Set.of("write")`。先判断：`kernel(agent, ...)` 构造内核时能不能通过？

[DagOrchestrationTest · 单节点写工具未声明写风险时被拒](../../../../holdfast-core/src/test/java/io/github/ggbnffj/holdfast/internal/runtime/DagOrchestrationTest.java#L423-L428)

```java
DagDefinition definition = dag(List.of(
        node("write", DagDefinition.NodeType.TOOL, "write", Map.of(GOAL, TEXT), OUT, false, NO_RETRIES)));
AgentDefinition agent = agent(definition, Set.of("write"));

assertThatThrownBy(() -> kernel(agent, new ScriptedFakeModel()))
        .hasMessageContaining("写节点");
```

构造定义这一步不会抛异常：节点 ID 是 `"write"`，`inputs` 键是 `GOAL`（`"$goal"`）享有例外，没有边自然没有环，`Node` 自身校验和 `DagDefinition` 结构校验都能通过。异常是在创建内核编译执行计划、执行 `checkReference` 时抛出的——因为 `"write"` 属于宿主写工具集合，而节点最后一个布尔参数 `false` 表示未声明写节点，于是抛出带 `"写节点"` 字样的 `IllegalArgumentException`。

注意断言为什么写 `.hasMessageContaining("写节点")`，而不只写 `.isInstanceOf(IllegalArgumentException.class)`：如果只断言异常类型，哪怕代码把 `"write"` 错写成不存在的工具名（触发 `NODE_TOOL_UNKNOWN`）也会让测试变绿，根本证明不了内核核对了写风险声明。想进一步做正向对照，可以保持工具注册、节点 ID 和输入完全不变，只把第 6 个参数 `false` 改成 `true`（与工具真实风险一致），这次计划编译就能通过风险声明检查。

运行下方命令可复跑该用例：

```bash
mvn -pl holdfast-core "-Dtest=DagOrchestrationTest#shouldRejectAWriteToolNodeThatIsNotDeclaredAsWrite" test
```

<details>
<summary>把 write 改成 true 通过编译后，接下来是否一定能写入备注表？</summary>

不一定，也不代表会立刻写入。把 `write` 改为 `true` 恢复的是**计划对节点风险的真实描述**，不是替业务方免除审批或跳过治理。写节点进入执行阶段时仍需经过工具权限与审批策略检查：写工具默认不属于 `READ_ONLY`，需要人工审批时整个 DAG 运行会挂起为 `RunStatus.WAITING` 并释放执行权，批准后才恢复并实际调用工具。

[DAG 写节点审批挂起用例](../../../../holdfast-core/src/test/java/io/github/ggbnffj/holdfast/internal/runtime/DagOrchestrationTest.java#L217-L240)（`shouldSuspendTheWholeRunForEachWriteApproval`）检验的正是这一步：`write1` 和 `write2` 都是声明了 `write = true` 的合法节点，计划编译和运行受理都能通过，但运行时第一次停在 `write1` 审批（`tools.calls()` 为 0），批准 `write1` 执行一次后又在 `write2` 处进入 `WAITING`，第二次批准后才 `COMPLETED`、`tools.calls()` 达到 2。配置通过校验证明「计划描述合法」，执行成功还需要审批、放行和工具调用各自的证据。

</details>

## 请求级覆盖计划的校验时机：受理阶段拒绝而非运行时降级

宿主启动时登记的默认 DAG 可以很简单：只有一个 `MODEL` 节点 `id = "a"`、`reference = CHANNEL`，负责生成草稿。现在业务方希望单次请求自定义审核方式，通过 `RunSpec.builder().plan(override).build()` 给这次 `start` 传入一张覆盖计划 `override`：只有一个 `RULE` 节点 `id = "b"`、`reference = "missing"`——而宿主从未注册过名为 `"missing"` 的规则谓词。

这两张图各自只有一个节点，都不可能成环，节点 ID、输入 `Map.of(GOAL, TEXT)` 也合法。问题在于 `override` 的 `RULE` 引用在宿主的 `DefinitionReferences.predicates()` 集合里不存在。

如果把校验只放在应用启动时，`override` 那时还不存在，根本无从校验；如果一律拖到节点真正派发执行时才检查引用是否存在，调用方早已从 `start` 拿到运行编号，运行可能已经在队列里排了很久、写入了运行开场条目。此时才报错，排障和解释成本都高得多。内核的做法是在受理或启动阶段就结合宿主 `DefinitionReferences` 编译并校验计划，发现引用不合法立即拒绝本次启动。

```mermaid
sequenceDiagram
  participant U as 业务入口
  participant K as 受理层
  participant P as 计划校验
  U->>K: 带临时规则计划
  K->>P: 用宿主的登记材料核对
  P-->>K: 规则引用不存在
  K-->>U: 明确拒绝
```

假如有人提出一种「温和降级」方案：覆盖计划里的规则谓词找不到时，不抛异常，而是静默回退去执行宿主的默认草稿图。默认图包含模型节点，一旦真的执行默认图，假模型 `model` 就会至少收到一次请求。下面这条断言模拟的正是这种回退预期：

```java
// 教学反例：下面是待检验的猜想，不是项目断言
assertThat(model.requests()).isNotEmpty();
```

上面这段断言是故意写错的猜想，不会放进工程编译。运行下方的原测试用例，或查看[原测试对应位置](../../../../holdfast-core/src/test/java/io/github/ggbnffj/holdfast/internal/runtime/DagOrchestrationTest.java#L406-L418)中的真实断言（约第 418 行），确认模型实际收到的请求列表是否为空（原测试不包含这段反例）。

```bash
mvn -pl holdfast-core "-Dtest=DagOrchestrationTest#shouldRejectAnInvalidDagPlanAtAdmission" test
```

<details>
<summary>核对结果：拒绝一条非法请求与让整个服务启动失败，分别适用于什么场景？</summary>

先看原测试对拒绝位置和副作用范围的断言：

[DagOrchestrationTest · shouldRejectAnInvalidDagPlanAtAdmission](../../../../holdfast-core/src/test/java/io/github/ggbnffj/holdfast/internal/runtime/DagOrchestrationTest.java#L413-L418)

```java
assertThatThrownBy(() -> kernel.start(RunSpec.builder().agent(AGENT_KEY).caller(CALLER).input(INPUT)
        .plan(override).build()))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("谓词");
assertThat(store.queuedRuns(10)).isEmpty();
assertThat(model.requests()).isEmpty();
```

先看[用例中的默认模型图与覆盖规则图](../../../../holdfast-core/src/test/java/io/github/ggbnffj/holdfast/internal/runtime/DagOrchestrationTest.java#L406-L412)：测试先用合法的默认 `MODEL` 定义 `definition` 成功调用 `kernel(definition)` 创建了内核——说明宿主服务本身启动正常。出错时刻是调用 `kernel.start(...)` 并传入 `.plan(override)` 时，抛出的 `IllegalArgumentException` 消息包含 `"谓词"`（对应 `NODE_PREDICATE_UNKNOWN` 谓词未注册提示），从而把「规则谓词不存在」与「工具名写错」「输入映射格式错误」等其他非法定义区分开。

后两行断言限定了失败的边界：

- `store.queuedRuns(10)` 为空：受理没有成功落入排队队列，不会有一条坏配置运行留在队列里等后台慢慢报错。
- `model.requests()` 为空：既没有执行那张非法的 `override` 图，也没有偷偷拿默认模型图跑一遍兜底工作。

注意证据的适用边界，不要把结论过度放大。这两条断言能推翻「静默回退到默认模型图执行」，也能证明查询时刻没有排队运行；但不能据此宣称「数据库从头到尾没有执行过任何读写 SQL」——`queuedRuns(10).isEmpty()` 只是一个查询接口在返回时刻的快照结果，它没有统计数据库层的全部语句。如果验收要求是「某个具体业务动作绝对不能发生」，应当在执行该动作的代码位置或工具调用桩上记录次数并断言为 0，而不是从最终的空队列倒推历史零写入。

回到本折叠块的场景选择：两种处理都合理，关键看坏配置的生命周期和影响范围。宿主默认计划缺失或非法时，所有请求都会受影响，应当在内核构造/应用启动阶段直接失败（fail fast），让部署在上线时立刻暴露问题；而某一次请求临时携带的 `override` 计划有误，只代表这一个请求的配置非法，应当在这次 `start` 受理时抛异常拒绝，让调用方修正请求，既不波及其他使用默认计划的正常请求，也不让整个服务启动失败。两个校验时机位置不同，原则一致：**在掌握足够校验材料的那一刻尽早暴露无法兑现的配置要求。**

</details>

## 图结构校验与写风险校验的独立性

「有没有环」和「节点风险声明对不对」是两类完全独立的属性，不存在谁通过就能代替谁的保证关系。一张只有一个节点的图没有任何边，在图论上必然无环，但照样可能因为引用错误或写风险漏标而被拒绝。

<details>
<summary>核对结论：可能，单节点图仍会因写风险未声明或引用不存在而被拒绝</summary>

可能。单节点图没有边，`checkAcyclic` 必然通过，但构造定义和编译 `ExecutionPlan` 时还有节点字段校验、输入映射校验与 `checkReference` 等独立检查项。

对比下面两个用例的输入差异就能看清：

- [未声明写风险的测试](../../../../holdfast-core/src/test/java/io/github/ggbnffj/holdfast/internal/runtime/DagOrchestrationTest.java#L422-L431)（`shouldRejectAWriteToolNodeThatIsNotDeclaredAsWrite`）：唯一的 `TOOL` 节点 `reference = "write"` 在宿主中**存在且属于写工具**，失败原因是 `node.write()` 为 `false`，触发 `NODE_WRITE_UNDECLARED`（消息含「写节点」）。
- [引用不存在的编译测试](../../../../holdfast-core/src/test/java/io/github/ggbnffj/holdfast/internal/orchestration/ExecutionPlanCompilerTest.java#L66-L84)（`shouldRejectUnknownReferences`）：引用名字在对应的 `DefinitionReferences` 集合中**根本不存在**。该测试分别构造了模型渠道未登记（`references` 的模型渠道集合为空，断言消息含「模型渠道」）、工具未登记（工具集合为空，消息含「工具」）和 DAG 中 `RULE` 节点谓词未登记（`PREDICATE` 不在谓词集合里，消息含「谓词」）三种输入，覆盖的是引用缺失类错误。

前者解决「工具存在，但风险标注说假话」，后者解决「引用的对象根本没登记」。两者的输入条件、触发分支和异常消息都不同，因此单节点无环图既可能触发前者，也可能触发后者，具体取决于错在风险标记还是错在引用名。

</details>


## 口述总结

这篇讲一张没有环的 DAG 为什么还是可能在运行前被拒绝。校验分三层：图本身的结构规则、计划指向的工具或模型引用在宿主里存不存在、以及业务语义是否自洽。拓扑无环、节点名都在，不代表输入映射和依赖边对得上，比如某节点要的输入没人给它连线就会拦。写工具节点还有自己的风险声明校验，不能因为只配了一个写节点就觉得规则不触发。请求级临时传进来的覆盖计划也在受理阶段校验，不合格直接拒，不会先收下来运行时降级跑。

---

[← 阶段门槛](02-阶段门槛与裁决.md)　·　[返回目录](../README.md)　·　[DAG 依赖调度 →](04-DAG依赖调度.md)

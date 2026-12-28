# ReAct 主循环：多轮模型请求的触发条件与输入构造

用户问「读一下备注 17，告诉我周几回访」，模型第一次看到这句话时并不知道备注 17 是否存在、内容是什么。如果模型直接答「周五」，这个日期没有任何数据来源。合理的第一次模型响应是发起工具调用「查询备注 17」，由程序执行后把结果写进条目流，再调用一次模型让它基于结果组织回答。

这就是最小的一次 ReAct 循环：**选择动作 → 获取工具结果 → 决定下一步**。一次用户发送只创建一条运行，但运行内可以有多个回合，模型自然会收到多次请求。

```mermaid
flowchart TD
  Q["用户问周几回访"] --> A["装配本轮输入"]
  A --> M["问一次模型"]
  M --> D{"这轮要求调用工具吗？"}
  D -->|是| T["执行允许的调用，记下结果"]
  T -->|还可以继续| A
  D -->|否，且无插话| E["收好最后的答复"]
```

## 为什么第二次模型请求必须带上新信息

如果第二次请求只把原始问题原封不动再发一遍、不带工具结果，模型能依赖的还是同一份未知信息，只能换个措辞继续猜，不可能知道原本没见过的业务数据。因此第二次请求的输入里必须多出新产生的材料：助手的工具调用请求和对应的工具结果。

另一个看似省事的做法是程序查到备注 17 后直接返回给前端，不再调第二次模型。但工具返回的整条备注可能还包含联系人、时间和其他说明，而用户只要「周几回访」。**查到数据和根据数据归纳出答案，是两个不同的动作**：简单的结构化查询可以由程序直接格式化，这里需要第二次模型调用，是因为还有解释和提取工作要做。

> [回合](../../../../agent-runtime/CONTEXT.md#L39-L40)：运行内的一次模型响应，加上它触发的全部工具调用与结果。
>
> [步骤（Step）](../../../../agent-runtime/CONTEXT.md#L42-L43)：回合内的一次工具调用与结果。

## ReAct 循环写在哪一层

`ReActStrategy.run` 本身只执行一轮模型调用，循环并不在策略类里。看它的方法体：

[ReActStrategy.run · 单次策略执行只做一轮](../../../../holdfast-core/src/main/java/io/github/ggbnffj/holdfast/internal/orchestration/ReActStrategy.java#L49-L54)

```java
ModelRequest request = assembler.assemble(definition, sessionId, entries, tools, null);
TurnResult result = BlockingModelCall.call(model, request, observer);
if (result instanceof TurnResult.Replied replied) {
    assembler.anchor(assembler.estimateChars(request), replied.usage());
}
return result;
```

`assemble` 组装输入，`BlockingModelCall.call` 调一次模型；后面的 `anchor` 只是用实际用量 `replied.usage()` 校准后续的字符规模估算，**不会再请求一次模型**。在 `ReActStrategy` 里搜 `while` 找不到循环。

循环在调用方 `RunAttempt` 里：[RunAttempt.loop](../../../../holdfast-core/src/main/java/io/github/ggbnffj/holdfast/internal/runtime/RunAttempt.java#L3554-L3578) 把当前条目交给策略跑一轮，[带工具的分支](../../../../holdfast-core/src/main/java/io/github/ggbnffj/holdfast/internal/runtime/RunAttempt.java#L3502-L3513) 记录助手回复并处理工具；通过回合末检查后回到循环开头重新装配输入。此时条目流里多了一对「查什么、查到了什么」，而不是把原问题重发一遍。

没有工具请求时走普通回复分支：

[RunAttempt · 模型响应不含工具调用的分支](../../../../holdfast-core/src/main/java/io/github/ggbnffj/holdfast/internal/runtime/RunAttempt.java#L3629-L3636)

```java
overflowRetried = false;
if (replied.toolCalls().isEmpty()) {
    Run next = reply(run, state, holder, turnNo, replied, rejectedWrite, budget);
    if (next == null) {
        return;
    }
    run = next;
    turnNo++;
```

`replied.toolCalls().isEmpty()` 只表示本轮不需要执行新工具动作，和模型说了多少话无关。代码把回复交给 `reply`：返回 `null` 时外层循环直接 `return` 结束；如果本轮还收到用户插话，`reply` 会返回继续推进的 `next`，`turnNo` 加一并继续循环。所以判断循环是否继续，不能只搜模型正文里有没有「完成」二字。

有工具请求时走下面的分支：

[RunAttempt · 模型响应包含工具调用的分支](../../../../holdfast-core/src/main/java/io/github/ggbnffj/holdfast/internal/runtime/RunAttempt.java#L3645-L3654)

```java
ToolTurn toolTurn = assistantWithCalls(run, state, holder, turnNo, replied, definition);
if (toolTurn == null) {
    return;
}
run = toolTurn.run();
ToolRound round = callTools(toolTurn, definition, holder, state, turnNo,
        replied.finishReason() == FinishReason.LENGTH);
if (!round.completed()) {
    return;
}
```

顺序是先由 `assistantWithCalls` 落库助手回复及工具调用，再交给 `callTools` 执行。不让模型适配器在收到流式片段时直接调工具，是因为片段到达时参数未必完整、无法确认回复是否结束，而且运行层还没来得及做写前记录。截断标记 `replied.finishReason() == FinishReason.LENGTH` 继续传给 `callTools`；若 `!round.completed()`（工具轮未完成），循环同样退出。

```mermaid
sequenceDiagram
  participant M as 模型
  participant K as 循环
  participant T as 工具
  M-->>K: c1 要查备注
  K->>T: 在允许的前提下查询
  T-->>K: 返回正文
  K->>M: 用户原话加上 c1 及结果
  M-->>K: 面向用户的答复
```

## 测试里的回合数与工具次数

测试用假模型预置两次响应，就能稳定复现「先调工具、再回答」的两回合过程：

[AbstractToolLoopContract · 用 echo 工具预置两轮响应](../../../../holdfast-core/src/test/java/io/github/ggbnffj/holdfast/internal/runtime/AbstractToolLoopContract.java#L162-L163)

```java
model.willCallTools(List.of(call("c1", "echo", ARGUMENTS)), FIRST_USAGE);
model.willReply(ANSWER, SECOND_USAGE);
```

`willCallTools` 和 `willReply` 只是把两份预设返回值放进队列，不代表模型已经被调用了两次。真正跑完后，[条目顺序](../../../../holdfast-core/src/test/java/io/github/ggbnffj/holdfast/internal/runtime/AbstractToolLoopContract.java#L173-L186) 是：用户消息 → 助手消息（带 `c1` 工具调用）→ 工具结果 → 助手消息（最终回复）。这里 **1 次用户发送、1 条运行、2 个回合、1 次工具调用**同时成立：回合按模型响应计，工具调用只是其中一个回合里的动作。

## 工具未实际执行时，循环还会进入下一回合吗

容易把循环记成「模型调了两次，中间就一定查过一次库」。并不总是如此：假设模型输出了工具名和调用编号，但流式输出因长度限制提前结束（`FinishReason.LENGTH`）。即使已输出的一截看起来像完整参数，程序也不能替模型补全并执行。

下面代码把截断标记传进工具轮，并在轮末记录重复调用：

[RunAttempt · 工具分支携带截断标记与重复检测](../../../../holdfast-core/src/main/java/io/github/ggbnffj/holdfast/internal/runtime/RunAttempt.java#L3649-L3656)

```java
run = toolTurn.run();
ToolRound round = callTools(toolTurn, definition, holder, state, turnNo,
        replied.finishReason() == FinishReason.LENGTH);
if (!round.completed()) {
    return;
}
rejectedWrite = round.rejectedWrite();
boolean repeatedCall = budget.recordToolTurn(toolTurn.calls(), round.anySucceeded());
```

`callTools` 最后一个参数就是结束原因是否为 `LENGTH`。在 [ToolCatalog 准备调用的入口](../../../../holdfast-core/src/main/java/io/github/ggbnffj/holdfast/internal/governance/ToolCatalog.java#L308-L317)，截断会直接产生拒绝执行的结果。注意两种「工具结果」：真正访问备注表读到的正文是一种；告诉模型「请求被截断、没有执行」的失败结果也是一种。两者都能给下一轮带去新信息。

下面的断言展示了同一条运行里「工具失败、运行完成」并存的情况：

[AbstractToolLoopContract · 截断未执行工具但最终完成运行](../../../../holdfast-core/src/test/java/io/github/ggbnffj/holdfast/internal/runtime/AbstractToolLoopContract.java#L360-L366)

```java
assertThat(outcome.status()).isEqualTo(RunStatus.COMPLETED);
assertThat(session.entries(FROM_START).get(3).payload()).isEqualTo(
        new EntryPayload.AssistantMessage("", FIRST_USAGE, FinishReason.LENGTH));
EntryPayload.ToolResult result = toolResult(session, 0);
assertThat(result.status()).isEqualTo(ToolStatus.FAILED);
assertThat(result.content()).contains("截断");
assertThat(fakeTools.calls()).isZero();
```

从下往上读：`fakeTools.calls()` 为 `0`，假工具没执行；对应工具结果状态是 `FAILED`、内容含「截断」；索引 3 的条目是 `FinishReason.LENGTH` 的助手消息。运行最终却是 `COMPLETED`，是因为[预设的下一轮响应](../../../../holdfast-core/src/test/java/io/github/ggbnffj/holdfast/internal/runtime/AbstractToolLoopContract.java#L352-L358)给出了最终文字回复——模型收到失败结果后有机会解释为什么做不到。用例验证的是内核如何推进流程，不代表所有真实模型都会给出恰当解释。

<details>
<summary>只看模型调用次数，能证明第二次回答依据了查到的备注吗？</summary>

不能，只看次数还差「第二次输入确实包含工具结果」这一环。完整核对顺序是：先确认业务方法收到正确编号（如 `17`），再确认它实际返回的内容，最后在第二次模型请求的 `messages()` 里找到对应的调用编号 `c1` 和返回文字。更强的验证是跑两次实验，只改工具返回的标记内容，看第二次请求是否随之变化；如果请求内容完全看不出差异，多调一次模型也只是再猜一遍。下面直接检查第二次请求的完整消息列表。

</details>

## 第二次模型请求里到底有哪几条消息

把备注查询换成测试里的 `echo` 回声工具，第二次请求的 `messages()` 包含 3 条消息。工具清单（工具描述与参数结构）单独传给 `ModelRequest`，不计入 `messages()`。断言如下：

[AbstractToolLoopContract · shouldCallAReadOnlyToolAndFinish](../../../../holdfast-core/src/test/java/io/github/ggbnffj/holdfast/internal/runtime/AbstractToolLoopContract.java#L205-L208)

```java
assertThat(second.messages()).containsExactly(
        ModelMessage.user(ModelInputAssembler.withUserSource(QUESTION)),
        ModelMessage.assistant("", List.of(call("c1", "echo", ARGUMENTS))),
        ModelMessage.toolResult("c1", ModelInputAssembler.withToolSource("echo", "c1", "echo:你好")));
```

第一条是用户提问 `QUESTION`（经 `withUserSource` 包装来源）；第二条是助手消息，正文虽然是空字符串 `""`，但挂着工具调用 `c1`；第三条是工具结果 `toolResult("c1", ...)`，带着同一个调用编号 `c1` 和正文 `"echo:你好"`。

第二条正文为空，不代表消息多余：如果把空正文的助手消息过滤掉，第三条 `toolResult` 就失去了所回答的那次工具调用。外层一共问了模型 2 次，和第二次请求里有 3 条对话消息并不冲突。

```bash
mvn -pl holdfast-core "-Dtest=InMemoryToolLoopTest#shouldCallAReadOnlyToolAndFinish" test
```

<details>
<summary>工具执行报错后，还会发起第二次模型调用吗？</summary>

会。看 [工具抛异常的实验](../../../../holdfast-core/src/test/java/io/github/ggbnffj/holdfast/internal/runtime/AbstractToolLoopContract.java#L229-L244)：内核能把异常作为失败状态的工具结果交回去，模型还有机会在下一回合解释查不到的原因。能解释失败不代表工具已成功；若预算耗尽或被取消，外层循环仍可停止。

排查重复计费或重复调用时，先比较两次模型请求的输入：多了一对「工具调用 + 工具结果」就是新的推理回合；如果输入完全没变，再沿重试路径查，不要只数请求条数。

</details>

## 两次工具调用一定只需要两次模型请求吗

不一定，有依赖关系的两次工具调用通常需要三次模型请求。把问题改成「分别读备注 17 和备注 18，再比较约定的日期」：模型第 1 轮只提出读 17（`c1`），拿到结果 1 才发现指向 18，第 2 轮才提出读 18（`c2`）。

关键在于时序：**第二次模型调用结束时，模型产出的只是调用 `c2` 的请求，而不是比较结论。** `c2` 在第二次模型调用结束后才执行，结果 2 只有放进第三次模型请求里，模型才能写出比较文字。若业务固定规定「带工具的问题都只再问一遍（共两次调用）」，第二次响应仍是工具提议时就会漏掉最后的归纳。

```mermaid
flowchart LR
  A["模型第一次请求 c1"] --> B["取回结果一"] --> C["模型第二次请求 c2"] --> D["取回结果二"] --> E["仍需第 3 次模型调用来比较"]
```

**先判断：** 两件工具工作只预留两次模型调用，在第二次模型调用刚结束的一刻，能拿到模型基于结果 2 写出的比较结论吗？下面这段断言把「两次工具调用」直接等同于「两次模型请求」：

```java
// 教学反例：下面是待检验的猜想，不是项目断言
assertThat(model.requests()).hasSize(2);
```

上面这段断言是故意写错的猜想，不会放进工程编译。运行下方的原测试用例，或查看[原测试对应位置](../../../../holdfast-core/src/test/java/io/github/ggbnffj/holdfast/internal/runtime/AbstractToolLoopContract.java#L481-L505)（约第 505 行）的真实断言，对比 `model.requests()` 的实际大小（原测试不包含这段反例）。

```bash
mvn -pl holdfast-core "-Dtest=InMemoryToolLoopTest#shouldRunAnotherTurnAfterToolResults" test
```

<details>
<summary>核对结果：两次工具调用一定对应三次模型请求吗？</summary>

[AbstractToolLoopContract · shouldRunAnotherTurnAfterToolResults](../../../../holdfast-core/src/test/java/io/github/ggbnffj/holdfast/internal/runtime/AbstractToolLoopContract.java#L500-L511)

```java
assertThat(entries.get(5).payload()).isEqualTo(new EntryPayload.ToolResult("c1", ToolStatus.SUCCEEDED,
        "echo:你好", false, 0));
assertThat(entries.get(8).payload()).isEqualTo(new EntryPayload.ToolResult("c2", ToolStatus.SUCCEEDED,
        "echo:再见", false, 0));
assertThat(fakeTools.calls()).isEqualTo(2);
assertThat(model.requests()).hasSize(3);
assertThat(model.requests().get(2).messages()).containsExactly(
        ModelMessage.user(ModelInputAssembler.withUserSource(QUESTION)),
        ModelMessage.assistant("", List.of(call("c1", "echo", ARGUMENTS))),
        ModelMessage.toolResult("c1", ModelInputAssembler.withToolSource("echo", "c1", "echo:你好")),
        ModelMessage.assistant("", List.of(call("c2", "echo", SECOND_ARGUMENTS))),
        ModelMessage.toolResult("c2", ModelInputAssembler.withToolSource("echo", "c2", "echo:再见")));
```

`fakeTools.calls()` 是 `2`，`model.requests()` 是 `3`。第二个动作由第 2 次模型输出才决定，执行它时第 2 次请求已经结束，所以要让模型基于结果 2 产出文字，必须把材料带进第 3 次请求。看 `get(2)` 的消息清单：用户原话、助手调用 `c1`、结果 1、助手调用 `c2`、结果 2，共 5 条。结果 2 没有被当成用户新发的话，而是以 `toolResult` 身份挂在 `c2` 下。

**为什么不用递归在工具回调里直接调模型？** 递归当然也能写出答案，但要在每次决定下一步前统一检查预算、取消和插话，就得把这些判断全塞进回调。[回合尾部的统一检查点](../../../../holdfast-core/src/main/java/io/github/ggbnffj/holdfast/internal/runtime/RunAttempt.java#L3668-L3679)集中提供了这一个选择点，原运行在这里决定继续还是停下——这比数调用栈里嵌套了几次 `run` 更能说明谁在推进循环。

**两次工具调用也不必然对应三次模型请求。** [同一份回复带两个动作](../../../../holdfast-core/src/test/java/io/github/ggbnffj/holdfast/internal/runtime/AbstractToolLoopContract.java#L451-L477)把 `c1` 和 `c2` 放在同一轮提出：若两项彼此独立，第 1 轮就能同时决定要查什么，第 2 轮就有机会拿到两份结果；若后一次依赖前一次的输出，就不能靠合并成一批来省掉这一轮。

所以真正要数的是「还有多少次决策依赖尚未拿到的材料」。看到性能报表上模型请求很多，先分清耗时花在必要的信息往返还是重复决策上，再谈优化。

</details>

## 第一轮直接给出答案且无插话时，还会再调一次模型确认吗

<details>
<summary>展开核对：普通最终回复路径的终止条件</summary>

不需要，这条普通路径不会为「确认一下」再多调一次模型。看 [reply 的末尾](../../../../holdfast-core/src/main/java/io/github/ggbnffj/holdfast/internal/runtime/RunAttempt.java#L3856-L3861)：只有还有插话输入时才把运行交回去继续，否则返回结束。注意「模型结束回答」只表示模型没有再提工具动作，仍不等于「业务验收成功」。

</details>


## 口述总结

这篇解释用户只问一次，为什么模型收到多次请求。因为在 ReAct 循环里，第一轮模型提议调工具，内核执行完拿到结果后，必须把工具调用和工具结果按运行与回合装进下一次模型输入，再问一次，模型才有材料写总结。所以第二轮请求里一定多了工具调用和结果消息。回合数不等于工具次数，一次回复可以提出多个工具调用，只算一个回合。如果第一轮模型直接给了最终答案、也没有待处理插话，循环当场结束，不会再多问一次确认。

---

[← 模型渠道限流](../02-受理与并发/06-模型渠道限流.md)　·　[返回目录](../README.md)　·　[回合预算 →](02-回合预算管理.md)

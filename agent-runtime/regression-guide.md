# 回归套件指南

> 对应 holdfast 二期 ticket 13 与 Spec 实现决策 66–67、141–149。回归套件是「可执行的行为规约」：
> 从门面驱动一次运行，断言最终条目序列、结束原因与用量，不做快照比对，也不依赖真实模型、真实写工具或真实时延。

## 1. 套件在哪里

| 内容 | 位置 |
| --- | --- |
| 六类二期回归场景与 MUSE 案例执行 | `holdfast-core/src/test/java/io/github/ggbnffj/holdfast/regression/Phase2RegressionSuiteTest.java` |
| MUSE 脱敏失败案例 | `holdfast-core/src/test/resources/holdfast/regression/muse-cases.json` |
| 场景到测试的映射 | `agent-runtime/scenario-coverage.md`，由 `ScenarioCoverageTest` 守护 |
| 回归报告归档 | 测试进程的 `target/holdfast-regression/<case>.json` |

套件整体带 `slow` 标签。常规模块测试不运行它；CI 的 Slow tests 作业（push/PR 触发）用 `-Pslow` 单独运行。

## 2. 六类回归场景

| 类别 | 测试方法 | 断言什么 |
| --- | --- | --- |
| 正常问答 | `shouldAnswerNormallyWithDeterministicScript` | 条目序列、完成状态、结束原因、用量与最终文本 |
| 分支失败 | `shouldIsolateABranchFailureInTheSameToolBatch` | 同批工具一个成功一个失败；失败只影响对应调用 |
| DAG 分支失败 | `shouldIsolateADagBranchFailureAndCloseTheAggregate` | 两个只读节点一个失败一个成功；汇总规则节点按规则收尾，运行完成 |
| 工具迟到 | `shouldDiscardALateToolResultAfterCancellation` | 取消后迟到结果丢弃，调用仍补写已取消的配对结果 |
| 取消后发起新请求 | `shouldStartANewRequestAfterCancelAndKeepEntryOrder` | 新运行排队，旧运行收尾后才开始，条目不交错 |
| 执行权失效 | `shouldStopAtTheSafePointWhenTheCommitIsFenced` | 过闸提交被拒后停在安全点，不再提交，不释放别人的执行权 |
| 检查点恢复 | `shouldResumeFromCheckpointAfterTakeover` | 租约过期后接管续跑，写一次续跑条目，不重复开场 |

「分支失败」同时覆盖两层隔离语义：同一 assistant 批内一个工具失败不影响同批其他工具；
以及 DAG 中一个只读节点失败只影响该分支，汇总规则节点仍按规则收尾。DAG 分支失败的来源用例是
`DagOrchestrationTest#shouldIsolateABranchFailureAndLetTheAggregateDecide`，套件里用同一场景固化下来。

## 3. 运行方式

默认套件（不含慢测试）：

```powershell
$env:JAVA_HOME='C:\Program Files\Eclipse Adoptium\jdk-21.0.12.8-hotspot'
& 'C:\Users\刘烁\.m2\wrapper\dists\apache-maven-3.9.12-bin\5nmfsn99br87k5d4ajlekdq10k\apache-maven-3.9.12\bin\mvn.cmd' -pl holdfast-core -am test
```

只跑回归套件：

```powershell
& 'C:\Users\刘烁\.m2\wrapper\dists\apache-maven-3.9.12-bin\5nmfsn99br87k5d4ajlekdq10k\apache-maven-3.9.12\bin\mvn.cmd' -pl holdfast-core -am -Pslow "-Dtest=Phase2RegressionSuiteTest" test
```

`-Dtest` 的值含点或等号时用引号包住，避免 PowerShell 把参数拆开。JDK 17 与 JDK 21 都必须保持可编译、可运行。

## 4. 种子与复现

每个用例的脚本由固定种子派生：

```text
caseSeed = baseSeed + 用例序号
baseSeed = -Dholdfast.regression.seed 指定的值，默认 20261209
```

失败消息形如：

```text
回归用例失败，seed=20261210，case=late-tool
```

复现步骤：

1. 记下失败信息里的 `seed` 与 `case`。
2. 用 `-Dholdfast.regression.seed=<seed 减去用例序号>` 重跑整个套件；或者直接对失败方法重跑，`case` 与序号固定。
3. 失败现场已归档到 `target/holdfast-regression/<case>.json`，包含通过/失败、结束原因、用量、条目差异、
   配置哈希与技能哈希。

MUSE 案例的脚本来自脱敏材料而不是种子派生，但报告与失败消息仍然带种子和案例标识，便于把报告与运行记录对齐。

## 5. 如何新增一个回归用例

1. 在 `Phase2RegressionSuiteTest` 里新增一个 `@Test` 方法，选择一个未被占用的用例序号。
2. 用 `runCase(序号, "用例标识", seed -> { ... })` 包住用例主体。主体里只装配测试替身：
   虚拟时钟 `VirtualClock`、内存存储 `InMemoryExecutionStore`、脚本化模型 `ScriptedFakeModel`、
   假工具 `FakeTools` 或本文件里的最小假工具。
3. 从门面驱动：`kernel.open(...)` 后 `session.send(...)`，或 `kernel.start(...)`。
4. 断言条目类型序列（`EntrySequences` 或本文件的 `differences`）、终态、结束原因、用量与工具结果；
   需要时断言工具真实执行次数，证明写工具没有被执行。
5. 在 `agent-runtime/scenario-coverage.md` 的「二期回归套件」表里登记场景与测试引用；
   如果是新的一类，还要在 `ScenarioCoverageTest` 的 `PHASE_TWO_REGRESSION` 里加一行。
6. 用 `-Pslow "-Dtest=Phase2RegressionSuiteTest"` 跑一遍，再跑默认套件确认没有破坏常规测试。

约束：

- 不访问真实模型，不执行真实写工具，不用 `Thread.sleep` 构造时序。需要并发时机时用闭锁、手动执行器或虚拟时钟。
- 用例必须确定：同类输入、同一 seed 必然得到同一脚本与同一条目序列。
- 失败要带现场：让 `runCase` 统一归档报告并抛带 seed 与 case 的断言错误，不在用例里吞异常。

## 6. 从线上失败生成用例

线上失败转回归用例走四步：运行尝试记录 → 一键回放 → 固化用例 → CI。

1. **取回运行尝试记录**：失败 Run 的 `agent_run_attempt` 里有每次模型尝试的序号、模型、错误类别、用量、
   配置哈希与技能哈希；条目流里有工具调用、工具结果、审批与恢复事实。两者合起来就是回放材料。
2. **一键回放**：对已结束的失败 Run 调用 `OperationsClient.replay(runId, ReplayMode.FULL, scopeRef, key)`。
   全量回放使用录制的模型输出与工具结果，写工具永不真实执行，原会话只读。回放报告给出条目差异、
   结束原因、用量与工具调用对比。
3. **固化用例**：把回放报告与需要守住的行为写成断言。场景型失败直接新增 `runCase`；来自 MUSE 的脱敏失败
   按第 7 节的 JSON 结构新增一条案例，保留来源说明与期望结束原因、条目特征。
4. **进 CI**：把新用例放进 `Phase2RegressionSuiteTest`，CI 的 Slow tests 作业（push/PR 触发）用 `-Pslow` 运行；报告归档到
   `target/holdfast-regression`。失败时按第 4 节用种子复现。

固化时只保留业务上必要的事实，不把原始隐私文本写进测试资源；MUSE 案例必须脱敏。

## 7. MUSE 案例文件格式

`muse-cases.json` 的根是一个对象：

```json
{
  "version": 1,
  "cases": [
    {
      "id": "muse-write-approval-rejected",
      "source": "脱敏来源说明",
      "input": "用户输入",
      "tools": ["echo", "write"],
      "steps": [
        {
          "type": "tool_calls",
          "calls": [{"callId": "w1", "toolName": "write", "arguments": "{\"text\":\"笔记\"}"}],
          "inputTokens": 4,
          "outputTokens": 2
        },
        {"type": "reply", "text": "最终回答", "inputTokens": 3, "outputTokens": 2}
      ],
      "approval": {
        "callId": "w1",
        "decision": "REJECTED",
        "approverRef": "alice",
        "reason": "审批理由"
      },
      "expected": {
        "status": "FAILED",
        "finishCause": "REJECTED",
        "entryTypes": ["SESSION_CREATED", "RUN_STARTED", "MESSAGE_USER", "RUN_FINISHED"],
        "toolResults": [{"callId": "w1", "status": "REJECTED"}],
        "toolInvocations": 1
      },
      "replay": true
    }
  ]
}
```

字段说明：

| 字段 | 必填 | 说明 |
| --- | --- | --- |
| `id` | 是 | 案例唯一标识，失败消息与报告文件名都使用它 |
| `source` | 是 | 脱敏来源说明，写清楚来自哪类线上或 MUSE 尝试 |
| `input` | 是 | 用户输入 |
| `tools` | 是 | 工具白名单；工具名必须能在测试工具里找到 |
| `steps` | 是 | 脚本化模型步骤：`reply`、`tool_calls`、`truncated_tool_calls`、`fail` |
| `approval` | 否 | 需要人工裁决时给出；`decision` 只能是 `APPROVED` 或 `REJECTED` |
| `expected.status` / `expected.finishCause` | 是 | 期望终态与结束原因 |
| `expected.entryTypes` | 是 | 必须出现的条目类型 |
| `expected.toolResults` | 是 | 必须出现且状态匹配的工具结果 |
| `expected.toolInvocations` | 是 | 真实执行的工具次数；写工具被拒绝或阻断时应为 0 或只算只读调用 |
| `replay` | 否 | 为 true 时对该运行走一遍全量回放并断言条目序列一致 |

## 8. 报告与归档

每个用例结束都写一份 JSON 报告到 `target/holdfast-regression/<case>.json`：

- `passed`：通过或失败
- `status` / `finishCause`：终态与结束原因
- `usage`：运行累计用量
- `entryDifferences`：条目类型或回放条目差异
- `configHash` / `skillHash`：本次运行钉住的配置与技能哈希
- `seed` / `runId`：复现与对账入口

用例在断言之前就把运行事实写入快照；断言失败时用这份快照归档，并追加失败说明，
因此失败报告仍带 `runId`、终态与结束原因、用量、条目差异与配置/技能哈希，不会退回空报告。

报告写入失败不改变用例结论；需要长期保留时由 CI 从 `target` 目录归档。

## 9. 相关文档

- `agent-runtime/scenario-coverage.md`：场景到测试的映射
- `agent-runtime/invariant-coverage.md`：不变量与错误规则到测试的映射
- `agent-runtime/access-guide.md`：宿主接入与回放入口

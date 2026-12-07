# 一期不变量与错误规则的测试映射

> 对应设计 1.5、第 18 章、ADR 0003 与 ticket 32。每条都指向真实存在的测试方法；
> `InvariantCoverageTest` 读取本文件，引用不存在的类或方法时失败。
> 14.4 的一期回归场景与测试的对应关系在 `scenario-coverage.md`，由 `ScenarioCoverageTest` 守护。

## 十条不变量

| 编号 | 不变量 | 测试 | 说明 |
| --- | --- | --- | --- |
| I1 | 条目只追加，不原地修改；压缩用摘要条目表达 | `AbstractExecutionStoreContract#shouldRejectADuplicateSequenceAcrossCommits`、`AbstractExecutionStoreContract#shouldRoundTripASummaryCompactionEntry` | 写入类型只提供追加条目，重复顺序号被整批拒绝；压缩结果以摘要条目追加，旧条目保持原样 |
| I2 | 模型输入与执行事实分离：输入可裁剪，事实不可裁剪 | `ModelInputAssemblerTest#shouldTruncateTheBusinessSnapshotButKeepRequiredPartitionsWhole`、`CompactionTest#shouldCompactBeforeTheNextRequestWhenTheEstimateExceedsTheWindow` | 装配器只裁剪模型输入；压缩后原始用户条目仍在条目流里，模型侧看到的是摘要加近期条目 |
| I3 | 同一会话同一时刻至多一个执行持有者；每次状态提交都校验持有者身份 | `AbstractExecutionStoreContract#shouldGrantExecutionRightToExactlyOneClaimant`、`AbstractExecutionStoreContract#shouldRejectAForeignTokenAndWriteNothing`、`ExecutionRightContentionTest#shouldLetExactlyOneKernelWriteWhenBothClaimTheSameSession`、`RandomizedInterleavingTest#shouldKeepInvariantsAcrossRandomInterleavings` | 获取执行权是条件更新；外来令牌提交写不进任何东西；随机交错里逐次校验提交令牌等于当前持有者 |
| I4 | 被取消的运行不再派发工具、不再输出、不再提交状态；迟到结果丢弃 | `AbstractToolLoopContract#shouldStopACancelledRunAndPairTheInterruptedToolCall`、`CancellationProtocolTest#shouldRecordTheThreeMomentsAndKeepThePermitForALeftoverTool` | 取消后在安全点停止派发并给工具调用补配对结果；不响应中断的工具记为遗留并继续占许可，迟到结果不再写入 |
| I5 | 写工具默认需要人工确认；被中断的工具调用在条目流中必须有配对结果 | `ToolCatalogTest#shouldRejectWriteToolsThatNeedApproval`、`AbstractToolLoopContract#shouldRejectWriteToolsByDefault`、`AbstractToolLoopContract#shouldPairMultipleToolCallsAndTheirResults`、`StorageErrorTest#shouldPairAnOpenToolCallWhenAStorageCommitFails` | 一期没有确认机制，未声明免确认的写工具在派发时拒绝；正常、取消与存储失败三条路径都保证调用与结果配对 |
| I6 | 外部副作用不承诺回滚：幂等、去重、补偿由工具实现方承担 | `AbstractToolLoopContract#shouldPassCallerIdentityAndIdempotencyKeyToTheTool`、`LedgerRecoveryTest#shouldRerunAReplaySafeWriteWithTheSameIdempotencyKey`、`LedgerRecoveryTest#shouldStopForManualWhenAnUnreplayableWriteWasInFlight` | 内核只提供稳定的幂等键与台账裁决；可重放写用同一键重跑，不可重放写结果未知时停下交人工，内核不回滚外部副作用 |
| I7 | 工具以调用者身份执行，权限由宿主裁定 | `AbstractToolLoopContract#shouldPassCallerIdentityAndIdempotencyKeyToTheTool`、`ToolCatalogTest#shouldPassTheCallContextToTheTool`、`ToolCatalogTest#shouldRejectWhenThePermissionPolicyDenies` | 调用者身份从运行显式传给工具，不从线程上下文取；宿主权限策略拒绝时工具不执行，原因回传模型 |
| I8 | 结构校验不替代业务正确性与权限判断 | `ToolCatalogTest#shouldValidateArgumentsBeforeAskingThePermissionPolicy`、`ToolCatalogTest#shouldRejectWhenThePermissionPolicyDenies`、`FacadeContractsTest#aRunSpecShouldNeedAgentCallerAndInput` | 参数结构校验与权限裁定是两道独立检查；结构合法的调用仍可能被宿主拒绝，流程规格只做结构校验 |
| I9 | 遥测只记元数据；回放材料取自条目 | `TelemetryEventTest#eventsShouldNotCarryTextOrSecrets`、`LoggingTelemetryListenerTest#shouldDescribeEventsWithMetadataOnly` | 遥测事件类型里没有对话正文与密钥，日志监听器只描述标识、计数与耗时；回放本身属二期，一期只保证事实都留在条目流里 |
| I10 | 高级能力默认关闭或可降级 | `HoldfastAutoConfigurationTest#safeDefaultsShouldStayOff`、`WebEndpointsDisabledTest#shouldNotRegisterAnyEndpointWhenDisabled`、`RunExecutorTest#shouldRefuseVirtualModeOnJdk17`、`SchemaVersionTest#shouldRefuseStartupWhenTheSchemaIsMissing` | 虚拟线程、内置端点与表结构自动升级默认关闭；未显式开启或当前 JDK 不支持时明确失败，不影响基础能力 |

## 错误影响范围的三条规则

| 编号 | 规则 | 测试 | 说明 |
| --- | --- | --- | --- |
| R1 | 存储错误致命：命中它的运行立即停手并释放执行权，内核不重试；提交结果未知按存储失败处理；瞬时错误的重试在适配器且有上限 | `StorageErrorTest#shouldFinishWithStorageFailedWhenACommitFailsAfterItLanded`、`StorageErrorTest#shouldNotWriteTheAnswerWhenTheCommitDidNotLand`、`StorageErrorTest#shouldRecoverThroughTakeoverAfterTheStorageComesBack`、`JdbcTransientErrorTest#shouldGiveUpAfterBoundedRetriesWhenThePoolStaysExhausted`、`JdbcTransientErrorTest#shouldNotRetryANonTransientError` | 提交后断连不得继续写；恢复统一走接管；适配器只对连接获取做有限重试，非瞬时错误立即升级 |
| R2 | 非法的读只失败那次调用 | `AbstractExecutionStoreContract#shouldReturnEmptyForAnUnreadableRunIdWithoutFailingOtherReads`、`WebEndpointsTest#shouldReportAMissingSessionOrRunAsNotFound` | 非法运行标识的读返回空，后续合法读照常；接口层把不存在的会话或运行映射为 404，不污染其他请求 |
| R3 | 业务代码只失败自己的单元：工具异常变成错误结果，宿主策略异常按拒绝处理，提交回调异常整笔回滚，监听器异常上报而其余照跑 | `AbstractToolLoopContract#shouldReturnAFailedResultWhenTheToolThrows`、`ToolCatalogTest#shouldTreatAPolicyFailureAsDenial`、`AdmissionTest#shouldDenyAdmissionWhenThePermissionPolicyRejects`、`AbstractExecutionStoreContract#shouldRollBackTheWholeBatchWhenOneWriteIsInvalid`、`TelemetryDispatcherTest#shouldDeliverEventsAndKeepGoingAfterAListenerFails` | 工具抛异常只让本次调用失败并回传模型；宿主权限策略抛异常按拒绝处理；一次提交里有非法写入时整批作废；一个遥测监听器抛异常不影响其他监听器 |

## 14.4 回归场景

一期回归场景与测试的对应关系维护在 `scenario-coverage.md`。`ScenarioCoverageTest` 校验一期场景齐全，且每个
`Class#method` 引用都能在测试源码里找到。本表与场景表合起来就是设计第 18 章要求的完整测试映射。

## 审计结论

- 十条不变量与三条错误规则均已有测试，未发现需要补测的缺口。
- I6 的「不承诺回滚」是接口契约的边界，无法用内核测试证明否定命题；这里用幂等键稳定性与台账恢复裁决来覆盖可验证的部分。
- I1 的「不原地修改」由端口类型保证：`ExecutionStore.Write` 只允许追加条目，没有更新或删除条目的写入类型；契约测试再守住重复顺序号被拒绝。
- I9 的「回放材料取自条目」属于二期回放能力；一期验证遥测不含正文与密钥、事实保留在条目流，回放材料随二期实现补齐。

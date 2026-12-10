# 一期回归场景与测试映射

> 对应设计 14.4、11.6 与 ticket 28、31。只在前面各票里还没有测试的场景才新增测试；其余场景在这里登记既有测试。
> 故障注入全部发生在端口或测试替身层，不依赖混沌工具。十条不变量与错误影响范围三条规则的映射见 `invariant-coverage.md`。

## 故障注入手段

| 手段 | 位置 | 用途 |
| --- | --- | --- |
| `FaultyExecutionStore` | `holdfast-core` 测试替身 | 在指定次数的提交前或提交后断连，验证结果未知与存储失败姿态 |
| `FenceRejectingStore` | `holdfast-core` 测试替身 | 让旧持有者的提交过闸失败，验证回滚与自停 |
| `FaultyDataSource` | `holdfast-store-jdbc` 测试替身 | 注入取连接失败，验证瞬时错误重试与连接池耗尽 |
| `VirtualClock` | `holdfast-core` 测试替身 | 拨动单调时钟与墙上时钟，验证租约过期、超时与巡检 |
| `ScriptedFakeModel` / `ControlledModel` | `holdfast-core` 测试替身 | 按脚本注入流式中断、截断、限流与上下文溢出 |
| `FakeTools` | `holdfast-core` 测试替身 | 注入迟到、不响应中断、慢返回与失败 |
| 空实时事件流 | `WebSseTest` | 模拟广播丢失，只靠轮询兜底 |
| 子进程夹具 | `KillProcessTakeoverTest` / `TakeoverChildMain` | 真实杀掉持有进程，验证租约过期后的接管；标记为 slow |

带 slow 标签的用例默认不进常规套件；CI 的 Slow tests 任务用 `-Pslow` 单独运行它们。

## 场景对应

| 场景 | 测试 | 说明 |
| --- | --- | --- |
| 正常多轮问答 | `InMemoryToolLoopTest`、`StreamingRunTest`、`BusyPolicyTest#shouldQueueFollowUpAsANewRunInsteadOfMergingIntoTheCurrentOne` | 基本工具循环、流式输出与同会话后续运行 |
| 取消后立即发新请求 | `AdmissionTest#shouldNotInterleaveWhenANewMessageIsSentRightAfterCancel` | 新请求排队，旧运行收尾后才开始，条目不交错 |
| 取消时工具不响应中断 | `CancellationProtocolTest#shouldRecordTheThreeMomentsAndKeepThePermitForALeftoverTool` | 宽限后记为遗留，仍占许可，终态照常写入 |
| 工具迟到 | `AbstractToolLoopContract#shouldStopACancelledRunAndPairTheInterruptedToolCall` | 取消后迟到的结果被丢弃，配对结果写为已取消 |
| 旧持有者晚到 | `AbstractOneTurnRunContract#shouldStopAtTheSafePointWhenAFencedCommitIsRejected` | 过闸影响行数为零，回滚并自停 |
| 双实例抢占同一会话 | `ExecutionRightContentionTest#shouldLetExactlyOneKernelWriteWhenBothClaimTheSameSession`、`TakeoverTest#shouldLetExactlyOneOfTwoInstancesTakeOver` | 只有一方获得执行权 |
| 杀掉实例 | `KillProcessTakeoverTest#shouldTakeOverAfterTheHoldersProcessIsKilled` | 子进程被杀，另一实例租约过期后接管续跑（slow） |
| 接管时写工具派发中且不可重放 | `LedgerRecoveryTest#shouldStopForManualWhenAnUnreplayableWriteWasInFlight`、`KillProcessTakeoverTest#shouldNotReplayAnUnreplayableWriteWhenTheHolderIsKilled` | 以待对账结束，不重复执行 |
| 接管时模型请求进行中 | `TakeoverTest#shouldResumeAnInterruptedModelRequestFromEntriesOnly` | 半截回答写成中止条目，退避后重发 |
| 反复崩溃的运行 | `LedgerRecoveryTest#shouldStopARunThatReachesTheDefaultRestartLimit` | 达到打断上限后以重试超限结束并上报 |
| 优雅停机 | `GracefulShutdownTest#shouldWriteTheRunBackToQueuedAndReleaseTheRightOnShutdown`、`GracefulShutdownTest#shouldHandOverTheRequeuedRunToAnotherInstanceWithinOneSecond` | 写回排队，不计打断，别的实例接手 |
| 提交途中断连 | `StorageErrorTest#shouldFinishWithStorageFailedWhenACommitFailsAfterItLanded`、`StorageErrorTest#shouldNotWriteTheAnswerWhenTheCommitDidNotLand`、`StorageErrorTest#shouldPairAnOpenToolCallWhenAStorageCommitFails` | 结果未知时不得继续写；存储失败收尾要给已落库的工具调用补配对结果 |
| 数据库短暂不可用 | `JdbcTransientErrorTest#shouldRetryConnectionAcquisitionAndSucceed`、`JdbcTransientErrorTest#shouldServeOtherOperationsAfterThePoolRecovers`、`StorageErrorTest#shouldRecoverThroughTakeoverAfterTheStorageComesBack` | 适配器有限重试吸收；超过上限后运行停手，恢复后由另一实例接管 |
| 连接池耗尽 | `JdbcTransientErrorTest#shouldGiveUpAfterBoundedRetriesWhenThePoolStaysExhausted` | 按背压有限重试，不误判为非瞬时错误 |
| 重复受理 | `AdmissionTest#shouldReturnTheSameRunForARepeatedKeyAndContent`、`AdmissionTest#shouldRejectTheSameKeyWithDifferentContent` | 相同幂等键返回同一运行，内容不同报冲突 |
| 繁忙时插话与跟进 | `BusyPolicyTest#shouldSteerIntoTheRunningRunAndInjectTheInterjectionBeforeTheNextCall`、`BusyPolicyTest#shouldQueueFollowUpAsANewRunInsteadOfMergingIntoTheCurrentOne` | 插话在回合末并入，跟进修新运行 |
| 会话队列满 | `AdmissionTest#shouldRejectNewRunsWhenTheSessionQueueIsFull` | 拒绝受理 |
| 广播丢失 | `WebSseTest#shouldPollUntilTheRunFinishes` | 实时事件流为空，靠轮询补发并结束 |
| 慢的流式消费者 | `StreamingRunTest#shouldDropDeltasButKeepPersistentEventsForASlowSubscriber`、`SseOutboundQueueTest#shouldBreakWhenFullOfPersistentEvents` | 只丢增量，持久事件不丢；缓冲挤满时断开并可续传 |
| 模型渠道限流 | `OpenAiChannelGovernanceTest#shouldRetryRateLimitsUsingTheProviderWait`、`OpenAiChannelGovernanceTest#shouldStopAfterRateLimitRetriesAreExhausted`、`ModelCallGovernanceTest#shouldEndWithRateLimitedWhenTheModelReportsChannelThrottling` | 等待有界，超时按渠道限流结束，尊重供应商等待时间 |
| 端点故障 | `OpenAiChannelGovernanceTest#shouldSwitchEndpointAndOpenTheCircuit`、`OpenAiChannelGovernanceTest#shouldSwitchEndpointWhenTheConnectionFails` | 连续失败后熔断，流量走其他端点 |
| 上下文超长 | `CompactionTest#shouldCompactAndRetryOnceWhenTheModelReportsContextOverflow`、`CompactionTest#shouldFailWithoutASecondRetryWhenTheCompactedRequestStillOverflows` | 溢出档压缩后只重试一次 |
| 输出截断且含工具调用 | `OpenAiCompatibleModelEndToEndTest#shouldNotExecuteTruncatedToolCalls` | 整批调用判失败，不执行残缺参数 |
| 压缩触发 | `CompactionTest#shouldCompactBeforeTheNextRequestWhenTheEstimateExceedsTheWindow`、`CompactionPlanTest#shouldCutAtAMessageBoundaryAndKeepToolPairsWhole` | 摘要条目正确生成，工具配对不被拆开 |
| 流式输出经反向代理 | `GatewaySseEndToEndTest#shouldStreamIncrementallyAndResumeThroughTheGateway` | 经真实 Spring Cloud Gateway，SSE 不被缓冲、逐段到达，断线可续传 |
| 写工具未声明免确认 | `ToolCatalogTest#shouldLeaveApprovalToThePolicyAndRequireAPermitForWriteTools`、`ToolCatalogTest#shouldRequireAPermitForApprovalFreeWriteTools`、`ApprovalToolPipelineTest#shouldSuspendThenApproveAndExecuteTheWriteToolOnce` | 派发前询问审批策略，需要确认时挂起运行；批准后只执行一次 |

## 二期审批与对账故障场景

> 对应 Spec 实现决策 40–45、143–145 与 ticket 09。写调用「只执行一次」不只看台账状态，还由可计数假工具
> 断言外部副作用次数；故障注入全部发生在端口装饰器或子进程夹具层。带 slow 标签的用例只在 `-Pslow` 下运行。

| 场景 | 测试 | 说明 |
| --- | --- | --- |
| 审批等待中杀持有者 | `KillProcessTakeoverTest#shouldResumeAnApprovalWaitAfterTheHolderIsKilled`、`ApprovalToolPipelineTest#shouldRebuildTheApprovalWaitOnAnotherInstanceAndExecuteOnce` | 子进程在等待审批时被杀，父进程的实例裁决并唤醒；批准后写工具只执行一次 |
| 审批决策与放行之间崩溃 | `ApprovalToolPipelineTest#shouldExecuteOnceWhenTheHolderDiesBetweenTheApprovalAndTheRelease` | 决策已经落库、实例在放行提交前消失；另一个实例巡检后续跑并只执行一次 |
| 审批决策写入断连 | `ApprovalToolPipelineTest#shouldNotExecuteWhenTheApprovalDecisionDidNotLand`、`ApprovalToolPipelineTest#shouldExecuteOnceWhenTheApprovalDecisionLandedButTheCallerSawADisconnect` | 写入前断连可安全重试；写入后断连按重复决定幂等收口，写调用仍只执行一次 |
| 审批放行提交断连 | `ApprovalToolPipelineTest#shouldRecoverThroughAnotherInstanceWhenTheWakeCommitDidNotLand`、`ApprovalToolPipelineTest#shouldKeepTheLeaseForTakeoverWhenTheRecoveryCommitDidNotLand`、`ApprovalToolPipelineTest#shouldKeepTheLeaseForTakeoverWhenTheFinishingSettlementDidNotLand` | 续跑提交没有落库时停在挂起或恢复中；挂起由下一次唤醒重试，恢复中与收尾中保留租约交给接管路径，均不重复执行，也不泄漏租约或卡死状态 |
| 重复批准与并发批准 | `ApprovalToolPipelineTest#shouldTreatDuplicateApprovalAsIdempotentAndRejectAConflict`、`ApprovalToolPipelineTest#shouldLetOnlyOneOfTwoConcurrentApprovalsWinAndExecuteOnce` | 同一结论幂等、冲突拒绝；并发批准只有一个决定生效 |
| 批准后取消与取消后批准 | `ApprovalToolPipelineTest#shouldNotExecuteAnApprovedToolWhenTheRunIsCancelledFirst`、`ApprovalToolPipelineTest#shouldNotExecuteWhenTheRunIsCancelledBeforeApproval`、`ApprovalToolPipelineTest#shouldReleaseTheTemporaryLeaseWhenTheCancelSettlementDidNotLand` | 取消优先；无论批准在取消前还是取消后，写调用都不执行；取消提交断连时交还临时执行权，重试取消仍不执行 |
| 审批超时与到期唤醒竞争 | `ApprovalToolPipelineTest#shouldDenyOnTimeoutByDefaultAndContinue`、`ApprovalToolPipelineTest#shouldNotExecuteWhenTheTimeoutWinsOverALateApproval` | 超时拒绝并继续；超时收口之后迟到的批准按冲突拒绝，只有一个结果且不执行 |
| 对账裁决与后继运行之间崩溃 | `ReconciliationSuccessorTest#shouldResumeTheSuccessorOnceWhenItCrashedBeforeItsOpeningCommit`、`ReconciliationSuccessorTest#shouldNotReExecuteARetryThatWasInFlightWhenTheSuccessorCrashed`、`KillProcessTakeoverTest#shouldNotReexecuteAReconciledCallWhenTheSuccessorStartsOnANewInstance` | 裁决先落库再建后继运行；崩溃在两步之间由重复裁决补建，在途重试按待对账收口；真实被杀进程的写调用在裁决后由新实例启动后继运行，不重复执行 |
| 对账成功、失败与重试 | `ReconciliationSuccessorTest#shouldInjectASuccessfulConclusionWithoutExecutingTheOriginalCall`、`ReconciliationSuccessorTest#shouldInjectAFailedConclusionWithoutExecutingTheOriginalCall`、`ReconciliationSuccessorTest#shouldRetryWithTheOriginalIdempotencyKeyAfterApproval` | 成功与失败只注入人工结论；重试沿用原幂等键并重新过审批；原运行不被改写 |
| 审批随机交错 | `ApprovalInterleavingTest#shouldKeepApprovalInvariantsAcrossRandomInterleavings`、`ApprovalInterleavingSlowTest#shouldKeepApprovalInvariantsUnderLongerInterleavings` | 随机批准、拒绝、取消、拨钟、实例切换与接管；断言条目等于提交重放、序号连续、调用成对、写调用不被执行两次 |

## 二期回归套件

> 对应 Spec 实现决策 66–67、141–149 与 ticket 13。回归套件用门面驱动，模型、工具、时钟与存储全部是测试替身；
> 整个套件带 slow 标签，常规套件不跑，CI 的 Slow tests 作业（push/PR 触发）用 `-Pslow` 单独运行。失败信息带种子与用例标识，
> 用同一个 `-Dholdfast.regression.seed` 重跑即可复现。MUSE 脱敏案例放在
> `holdfast-core/src/test/resources/holdfast/regression/muse-cases.json`，新增与线上失败转用例的路径见
> `regression-guide.md`。

| 场景 | 测试 | 说明 |
| --- | --- | --- |
| 二期回归：正常问答 | `Phase2RegressionSuiteTest#shouldAnswerNormallyWithDeterministicScript` | 脚本化模型一次回复，断言条目序列、结束原因与用量；脚本由固定种子派生 |
| 二期回归：分支失败 | `Phase2RegressionSuiteTest#shouldIsolateABranchFailureInTheSameToolBatch` | 同批工具一个成功、一个失败；失败只影响对应调用，成功结果与运行收尾不受影响 |
| 二期回归：DAG 分支失败 | `Phase2RegressionSuiteTest#shouldIsolateADagBranchFailureAndCloseTheAggregate`（来源：`DagOrchestrationTest#shouldIsolateABranchFailureAndLetTheAggregateDecide`） | DAG 两分支一个工具节点失败、一个成功；汇总规则节点按规则收尾，运行正常完成 |
| 二期回归：工具迟到 | `Phase2RegressionSuiteTest#shouldDiscardALateToolResultAfterCancellation` | 取消时工具线程被中断并返回迟到结果；迟到结果丢弃，调用补写已取消的配对结果 |
| 二期回归：取消后发起新请求 | `Phase2RegressionSuiteTest#shouldStartANewRequestAfterCancelAndKeepEntryOrder` | 取消后立即发新请求；新运行排队，旧运行收尾后才开始，两个运行的条目不交错 |
| 二期回归：执行权失效 | `Phase2RegressionSuiteTest#shouldStopAtTheSafePointWhenTheCommitIsFenced` | 过闸提交被拒代表旧持有者失去执行权；停在安全点，不再写入，也不释放别人的执行权 |
| 二期回归：检查点恢复 | `Phase2RegressionSuiteTest#shouldResumeFromCheckpointAfterTakeover` | 租约过期后由另一个实例接管，从条目重建并续跑，不重复开场、不计被打断 |
| 二期回归：MUSE 脱敏案例 | `Phase2RegressionSuiteTest#shouldRunMuseCasesAndReplayInFullMode` | 加载并运行至少三条脱敏失败案例，至少一条走全量回放并断言条目序列一致 |

## 部署约定

设计 11.6 的入口侧网关约定，逐项落到测试或上线检查：

| 约定 | 检查 | 说明 |
| --- | --- | --- |
| SSE 路由关闭代理缓冲 | `GatewaySseEndToEndTest#shouldStreamIncrementallyAndResumeThroughTheGateway` | 经真实 Spring Cloud Gateway，第一段文本在模型收尾之前到达，并透传 `X-Accel-Buffering: no` |
| 空闲超时大于首字超时并留余量 | `GatewaySseEndToEndTest#shouldConfigureTheGatewayWithoutRetriesAndWithEnoughIdleRoom` | 断言网关的 response-timeout 大于模型首字超时加余量 |
| 网关不对受理接口自动重试 | 同上，路由上没有 Retry 过滤器；端到端用例另以相同幂等键重复提交，返回同一运行 | 重试只由幂等键保护 |
| 调用者身份透传 | `GatewaySseEndToEndTest#shouldStreamIncrementallyAndResumeThroughTheGateway` | 网关照原样透传 `X-Caller`，后端会话的 callerRef 等于请求头里的调用者 |

## 二期与三期

审批挂起与恢复、配额耗尽、DAG 分支失败属于二期；并行与提前派发、实验分流属于三期，不在本表。

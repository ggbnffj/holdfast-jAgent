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
| I5 | 写工具默认需要人工确认；被中断的工具调用在条目流中必须有配对结果 | `ToolCatalogTest#shouldLeaveApprovalToThePolicyAndRequireAPermitForWriteTools`、`ApprovalToolPipelineTest#shouldSuspendThenApproveAndExecuteTheWriteToolOnce`、`AbstractToolLoopContract#shouldSuspendAWriteToolUntilApprovedAndThenExecuteItOnce`、`AbstractToolLoopContract#shouldPairMultipleToolCallsAndTheirResults`、`StorageErrorTest#shouldPairAnOpenToolCallWhenAStorageCommitFails` | 未声明免确认的写工具在派发前挂起等审批，批准后只执行一次，拒绝与超时不执行；正常、取消、审批等待与存储失败各条路径都保证调用与结果配对 |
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

## 二期新增不变量

> 二期 M1 的审批、对账与挂起把一期「写工具默认拒绝」扩展成「人工确认后只执行一次」。下表只登记二期新增的
> 可验证不变量；一期十条不变量与三条错误规则原样保留。场景到测试的对应关系见 `scenario-coverage.md` 的二期一节。

| 编号 | 不变量 | 测试 | 说明 |
| --- | --- | --- | --- |
| I11 | 审批决策至多生效一次；批准后的写调用在崩溃、接管、重复或并发批准、取消与超时下最多执行一次，拒绝、超时与取消执行零次 | `ApprovalToolPipelineTest#shouldSuspendThenApproveAndExecuteTheWriteToolOnce`、`ApprovalToolPipelineTest#shouldLetOnlyOneOfTwoConcurrentApprovalsWinAndExecuteOnce`、`ApprovalToolPipelineTest#shouldTreatDuplicateApprovalAsIdempotentAndRejectAConflict`、`ApprovalToolPipelineTest#shouldNotExecuteAnApprovedToolWhenTheRunIsCancelledFirst`、`ApprovalToolPipelineTest#shouldNotExecuteWhenTheRunIsCancelledBeforeApproval`、`ApprovalToolPipelineTest#shouldReleaseTheTemporaryLeaseWhenTheCancelSettlementDidNotLand`、`ApprovalToolPipelineTest#shouldNotExecuteWhenTheTimeoutWinsOverALateApproval`、`ApprovalToolPipelineTest#shouldNotExecuteWhenTheApprovalDecisionDidNotLand`、`ApprovalToolPipelineTest#shouldExecuteOnceWhenTheApprovalDecisionLandedButTheCallerSawADisconnect`、`ApprovalToolPipelineTest#shouldExecuteOnceWhenTheHolderDiesBetweenTheApprovalAndTheRelease`、`ApprovalToolPipelineTest#shouldRecoverThroughAnotherInstanceWhenTheWakeCommitDidNotLand`、`ApprovalToolPipelineTest#shouldKeepTheLeaseForTakeoverWhenTheRecoveryCommitDidNotLand`、`KillProcessTakeoverTest#shouldResumeAnApprovalWaitAfterTheHolderIsKilled` | 审批行只能从待确认流转一次；重复或并发批准只有一次生效，冲突按冲突拒绝；批准不等于执行，放行仍要过闸与提交；等待期间杀实例由另一实例唤醒续跑；可计数假工具证明外部副作用次数 |
| I12 | 对账裁决至多一次、冲突拒绝；后继运行承接恢复游标，崩溃或接管后不重复执行已裁决调用；原运行条目与台账不改写 | `ReconciliationSuccessorTest#shouldInjectASuccessfulConclusionWithoutExecutingTheOriginalCall`、`ReconciliationSuccessorTest#shouldInjectAFailedConclusionWithoutExecutingTheOriginalCall`、`ReconciliationSuccessorTest#shouldRetryWithTheOriginalIdempotencyKeyAfterApproval`、`ReconciliationSuccessorTest#shouldResumeTheSuccessorOnceWhenItCrashedBeforeItsOpeningCommit`、`ReconciliationSuccessorTest#shouldNotReExecuteARetryThatWasInFlightWhenTheSuccessorCrashed`、`ReconciliationServiceTest#concurrentDecisionsShouldPersistOnceAndAdmitOneSuccessor`、`KillProcessTakeoverTest#shouldNotReexecuteAReconciledCallWhenTheSuccessorStartsOnANewInstance` | 成功与失败只把人工结论注入后继运行；重试沿用原调用幂等键并重新过审批；裁决先落库再建后继运行，崩溃在两步之间由重复裁决补建；真实被杀进程的不可重放写调用在裁决后由新实例启动后继运行，不重复执行；原运行保持失败终态，条目与台账只追加 |
| I13 | 审批等待中的运行不持执行权、不占线程；实例崩溃或唤醒提交失败后由另一实例重建等待，唤醒不产生重复条目 | `ApprovalToolPipelineTest#shouldRebuildTheApprovalWaitOnAnotherInstanceAndExecuteOnce`、`ApprovalToolPipelineTest#shouldResumeAnApprovedWaitEvenWhenTheWakeSignalWasLost`、`ApprovalToolPipelineTest#shouldKeepTheLeaseForTakeoverWhenTheRecoveryCommitDidNotLand`、`ApprovalToolPipelineTest#shouldKeepTheLeaseForTakeoverWhenTheFinishingSettlementDidNotLand`、`SuspensionWakeTest#shouldWakeOnASignalAndResumeFromEntries`、`SuspensionWakeTest#shouldLetExactlyOneOfTwoInstancesWakeTheRun`、`SuspensionWakeTest#shouldNotHoldAConcurrencyPermitWhileWaiting`、`SuspensionWakeTest#shouldEmitTheSuspendedEventAndTelemetryWhenTheRunSitsDown`、`ApprovalInterleavingTest#shouldKeepApprovalInvariantsAcrossRandomInterleavings` | 挂起时同一次提交写入等待与释放执行权；唤醒从检查点与条目重建，只留下一次续跑与一次审批决定；等待不计被打断、不占并发许可；存储错误后按状态决定交还或保留租约，不留给过期接管造成死锁；随机交错里两个实例的条目等于提交重放 |

## M2 编排与运维不变量

> 下表登记 M2 编排层与运维能力新增的可验证不变量；引用测试同样由 `InvariantCoverageTest` 校验存在。
> 回放、并行、配额与 Redis 的边界都在这些用例里固化。

| 编号 | 不变量 | 测试 | 说明 |
| --- | --- | --- | --- |
| I14 | DAG 写节点串行执行，同一写节点最多执行一次；审批挂起不改变节点顺序 | `DagOrchestrationTest#shouldSerializeWriteNodes`、`DagOrchestrationTest#shouldSuspendTheWholeRunForEachWriteApproval` | 写节点按依赖边串行派发；每个写节点挂起等待自己的审批，批准后只执行一次 |
| I15 | 已完成的 DAG 节点在接管、恢复与检查点续跑后不重复执行 | `DagOrchestrationTest#shouldTakeOverAndSkipCompletedNodes`、`DagOrchestrationTest#shouldRecoverAModeratelyLongDagBySkippingCompletedNodes`、`DagOrchestrationTest#shouldRebuildTheCheckpointFromNodeEntries` | 节点进度以条目为事实源，检查点只是游标；恢复只续跑未完成节点 |
| I16 | 回放不执行写工具，写副作用次数不变 | `ReplayEngineTest#shouldReplayARecordedWriteWithoutExecutingIt`、`ReplayEngineTest#shouldBlockWriteToolsInReadOnlyLiveReplay` | 全量回放使用录制结果；只读实跑阻断写工具，外部副作用保持零新增 |
| I17 | 并行只读工具的结果按 sourceIndex 配对，取消与超时不影响其余调用 | `ParallelReadOnlyToolsTest#shouldRunReadOnlyToolsInParallelAndAssembleResultsBySourceOrder`、`ParallelReadOnlyToolsTest#shouldFailOnlyTheTimedOutCallAndAssembleTheRestBySourceIndex` | 完成顺序与结果顺序解耦，按原始调用下标配对；单个失败或超时只影响该调用 |
| I18 | 配额存储不可用时 fail-closed；配额超限时不写任何运行行，调度失败释放预占 | `QuotaAdmissionTest#shouldFailClosedWhenQuotaStoreIsUnavailable`、`QuotaAdmissionTest#shouldReleaseQuotaAndDiscardTheRunWhenSchedulingFails`、`QuotaAdmissionTest#shouldNotWriteAnyRunWhenQuotaIsExceeded`、`QuotaAdmissionTest#shouldReserveQuotaBeforeWritingTheRun` | 预占在受理写库前进行，写库后把临时凭据绑定到运行标识；失败路径不留下可被巡检调度的孤儿运行 |
| I19 | Redis 只做跨实例唤醒，不影响正确性；发布失败与重复信号可降级 | `RedisEventBroadcastTest#shouldPublishOnlyTheSessionIdAndSequence`、`RedisEventBroadcastTest#shouldWakeAnotherInstanceAcrossTheSharedHub`、`RedisEventBroadcastTest#shouldCountDegradationWhenPublishingFails` | 广播只带会话标识与顺序号，数据库仍是唯一事实源；跨实例唤醒、重复/乱序与发布失败都不改变条目事实 |

## 1.0 配额恢复不变量

> holdfast 1.0 的 ticket 02 把临时预占与运行之间的关系做成可跨实例核对的持久事实，ticket 03 补上受理后补绑与调度保护。
> 下表登记它们新增的可验证不变量；引用的测试同样由 `InvariantCoverageTest` 校验存在。终态补结（ticket 04）另行登记。

| 编号 | 不变量 | 测试 | 说明 |
| --- | --- | --- | --- |
| I20 | 没有运行的临时预占在 T 后获得核对资格、S 内被扫描，确认无运行后次数、估算 token 与并发名额一起按原作用域与原周期退还，至多退一次；已形成运行、无法判断或存储异常都不误退 | `QuotaExpiryRecoveryTest#shouldReturnRunsTokensAndConcurrencyWithinTPlusSForAnOrphanReservation`、`QuotaExpiryRecoveryTest#shouldRefundOnlyTheOriginalScopeAndPeriodAcrossPeriodBoundary`、`QuotaExpiryRecoveryTest#shouldGateTheExpiryScanByTheScanInterval`、`QuotaExpiryRecoveryTest#shouldDrainABacklogOfExpiredReservationsInBoundedBatches`、`QuotaExpiryRecoveryTest#shouldRefundExactlyOnceWhenTwoScannersRace`、`QuotaExpiryRecoveryTest#shouldNotReclaimAReservationThatAlreadyHasARunEvenWithoutRequestId`、`QuotaExpiryRecoveryTest#shouldNotReclaimBoundRunsAcrossTWhileQueued`、`QuotaExpiryRecoveryTest#shouldNotReclaimARunWaitingForApprovalAcrossT`、`QuotaExpiryRecoveryTest#shouldKeepTheLeaseWhenTheExecutionStoreCannotAnswerTheAssociation`、`QuotaExpiryRecoveryTest#shouldRetryFailedItemsWithoutBlockingOthersAndKeepUndeterminedOnes`、`AbstractQuotaStoreContract#shouldRefundAtMostOnceWhenTwoScannersReleaseTheSameExpiredLease`、`AbstractQuotaStoreContract#shouldNeverTreatALeaseWithoutAnExpiryAsExpired` | 过期只赋予核对资格：扫描器先在运行存储按持久关联查运行，查不到才在配额存储做条件释放；T 与 S 独立于历史保留期，扫描按批有界；内存、MySQL 与 PostgreSQL 跑同一套存储契约 |
| I21 | 已失效的临时凭据不得使运行获得派发资格：回收赢了之后迟到的受理在失败关闭与显式放行下都以配额不可用拒绝、不写幽灵运行、模型与工具零调用；等待绑定的运行不参与调度、巡检与接管 | `QuotaExpiryRecoveryTest#shouldRefundOnceAndNeverDispatchWhenReclaimWinsAgainstALateAdmission`、`QuotaExpiryRecoveryTest#shouldRejectALateAdmissionUnderFailOpenWhenTheReservationWasAlreadyRefunded`、`QuotaExpiryRecoveryTest#shouldKeepAValidBindingWhenALateAdmissionRacesWithReclaim`、`AbstractQuotaStoreContract#shouldRefuseToBindAReservationThatWasAlreadyRefundedAsExpired`、`AbstractQuotaStoreContract#shouldEndUpWithEitherAValidBindingOrASingleRefundWhenTheyRace` | 绑定与条件释放在存储侧互斥，并发时只可能有效绑定或一次退还；凭据失效用返回值与存储故障区分开，显式放行只针对存储故障（`QuotaAdmissionTest#shouldFailOpenAndRunWithoutQuotaWhenTheStoreFailsWhileBinding`） |
| I22 | 配额启用而存储不具备配额恢复能力时明确报告差距：受理在写库前以配额不可用拒绝并说明原因，不退回到旧行为；配额关闭时旧存储照常工作，旧适配器不用改源码 | `QuotaExpiryRecoveryTest#shouldRejectAdmissionsWhenTheExecutionStoreCannotConfirmQuotaBinding`、`QuotaExpiryRecoveryTest#shouldRejectAdmissionsWhenTheQuotaStoreCannotTrackTemporaryExpiry`、`QuotaExpiryRecoveryTest#shouldLeaveTheLegacyBehaviourUntouchedWhenQuotaIsDisabled`、`QuotaExpiryRecoveryTest#shouldKeepOldAdaptersLoadableThroughAdditiveDefaults` | 能力探测是两个存储端口上加法式的默认方法，默认不具备；新方法也是默认方法，旧适配器无需新增必填方法 |
| I23 | 已受理但绑定未确认的运行在三个断点都能恢复：受理提交后绑定前、绑定应答丢失、绑定后调度前；同键返回原运行，异内容冲突，无键不猜测关联；正常调度、巡检、接管、重复受理均不绕过绑定，模型与工具边界零提前派发；跨进程中断也成立 | `QuotaBindingRecoveryTest#shouldRecoverARunAdmittedBeforeTheBindingWasSent`、`QuotaBindingRecoveryTest#shouldRecoverWhenTheBindingResponseWasLost`、`QuotaBindingRecoveryTest#shouldScheduleABoundRunThatWasNotDispatched`、`QuotaBindingRecoveryTest#shouldReturnTheOriginalRunForDuplicatesAndConflictWithoutGuessingAssociations`、`QuotaBindingRecoveryTest#shouldNotDispatchBeforeBindingFromAnyPath`、`QuotaBindingRecoveryTest#shouldRecoverOnceWhenTwoInstancesScanTheSamePendingRun`、`QuotaBindingRecoveryTest#shouldNotInterfereWithAnApprovalWriteWhenRecoveringAPendingRun`、`QuotaRecoveryCrashTest#shouldRecoverAcrossProcessesAfterTheChildDiesBetweenAdmissionAndBinding`、`AbstractExecutionStoreContract#shouldListPendingQuotaBindingsInOrderAndBoundThemForScheduling` | 恢复巡检按等待绑定态分页扫描，用运行行上持久保存的临时凭据补绑并确认绑定态后才调度；重复扫描幂等，只派发一次 |
| I24 | 无法建立合法绑定且确未执行的运行安全收口，不重复预占、不重复写业务、不冒险退还：凭据已失效时进入配额绑定失败或已取消并清掉等待绑定；终态未绑定运行按释放语义至多退一次；取消、迟到原实例与双实例重试并发时只留下一次有效结果；存储异常或证据矛盾保留待核对并记低基数诊断 | `QuotaBindingRecoveryTest#shouldSafelyExitAnUnboundRunWhoseReservationIsGone`、`QuotaBindingRecoveryTest#shouldRefundATerminalUnboundRunExactlyOnce`、`QuotaBindingRecoveryTest#shouldRefundOnceWhenCancelRacesRecovery`、`QuotaBindingRecoveryTest#shouldRefundOnceAndRejectWhenTheOriginalAdmissionLosesItsBindingResponse`、`QuotaBindingRecoveryTest#shouldAcceptOnceWhenRecoveryBoundTheRunBeforeTheLateOriginalFailed`、`QuotaBindingRecoveryTest#shouldKeepPendingForReconciliationWhenTheQuotaStoreCannotBind`、`QuotaBindingRecoveryTest#shouldKeepNormalSchedulingWorkingWhenThePendingScanFails`、`AbstractExecutionStoreContract#shouldCloseAnUnboundRunOnlyWhenItNeverStarted`、`AbstractExecutionStoreContract#shouldCloseAnUnboundRunAsCancelledWhenCancelWasRequested` | 绑定、退还与安全收口都是存储侧的条件变更；未知结果不冒险退还，保留待核对等下一轮重试；诊断只记低基数信息，不打印正文或凭据 |

## 14.4 回归场景

一期回归场景与测试的对应关系维护在 `scenario-coverage.md`。`ScenarioCoverageTest` 校验一期场景齐全，且每个
`Class#method` 引用都能在测试源码里找到。本表与场景表合起来就是设计第 18 章要求的完整测试映射。

## 审计结论

- 十条不变量与三条错误规则均已有测试，未发现需要补测的缺口。
- I6 的「不承诺回滚」是接口契约的边界，无法用内核测试证明否定命题；这里用幂等键稳定性与台账恢复裁决来覆盖可验证的部分。
- I1 的「不原地修改」由端口类型保证：`ExecutionStore.Write` 只允许追加条目，没有更新或删除条目的写入类型；契约测试再守住重复顺序号被拒绝。
- I9 的「回放材料取自条目」属于二期回放能力；一期验证遥测不含正文与密钥、事实保留在条目流，回放材料随二期实现补齐。

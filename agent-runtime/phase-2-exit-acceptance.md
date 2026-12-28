# 二期出口验收记录：编排层与生产闭环

> 对应 ticket 30。本文用可重复命令与测试结果验证二期四条出口标准，归档到仓库；
> 证据日志在 `.scratch/`（不随发布制品提供），命令与断言在本文件可复现。

## 1. 出口标准与证据

### 1.1 写工具经人工确认后只执行一次

| 场景 | 证据 |
| --- | --- |
| 审批等待中杀持有者、接管后重建审批等待 | `ApprovalInterleavingSlowTest`（slow）、`ApprovalInterleavingTest` |
| 重复审批、冲突审批、审批后取消、超时 | `ApprovalToolPipelineTest`、`ApprovalServiceTest` |
| 台账与外部副作用两层断言 | `ApprovalToolPipelineTest` 断言工具调用次数与台账状态；MUSE 样板断言 `muse_note` 只写一行 |
| 真实宿主 | `MusePilotIntegrationTest.shouldApproveWriteOnceAndReplayWithoutExecutingItAgain` |

结论：批准后的写调用在等待、重复批准、取消、超时与接管下最多执行一次；拒绝/超时不执行。

### 1.2 线上失败可一键回放

| 场景 | 证据 |
| --- | --- |
| 全量/半量/只读实跑 | `ReplayEngineTest` 三种模式与写工具阻断 |
| 一键入口、报告、幂等、权限 | `ReplayOperationsTest`、`WebOperationsEndpointsTest` 回放用例 |
| 候选配置对比与 JSONL 导出 | `ReplayOperationsTest.shouldCompareTwoRunsWithTheSameInputAndExportVersionedJsonl` |
| 失败运行 Task 级回放 | `MusePilotIntegrationTest.shouldReplayAFailedRunFromTheTaskFacade` |
| 原会话不变、写工具不执行 | `ReplayEngineTest`、MUSE 样板 `muse_note` 计数保持 1 |

结论：一键回放使用隔离临时会话，写工具永不真实执行；报告含条目差异、结束原因、用量、工具调用与哈希匹配。

### 1.3 Chained 与 DAG 可运行、可取消、可接管、可从检查点续跑

| 场景 | 证据 |
| --- | --- |
| Chained 四转移、门槛修复、阶段条目、检查点、取消/接管/挂起 | `ChainedOrchestrationTest`（20 用例） |
| DAG 线性、diamond、只读并行、汇总、失败隔离、节点条目、检查点、取消/接管/写审批 | `DagOrchestrationTest`（29 用例） |
| 非法定义（环、缺依赖、CODE、未知工具/谓词） | `OrchestrationAdmissionTest`、`DagOrchestrationTest` |
| 回归清单与一期 25 场景 | `Phase2RegressionSuiteTest`（slow，11 用例）与 `ScenarioCoverageTest` |

结论：阶段与节点进度以条目为事实源，检查点只是游标；已完成阶段/节点在恢复后不重复执行，写节点不重复执行。

### 1.4 MUSE 真实写场景闭环

`MusePilotIntegrationTest` 在 Spring Boot 3.2.5 + Nacos 2.5.3 + MySQL 9.1 + Spring Cloud Gateway + Sa-Token 上
14 个用例通过，覆盖：Nacos 配置、Druid/MyBatis-Plus 表前缀、宿主事务隔离、网关 SSE 不缓冲、内核先于网关超时、
读 → 审批 → 写一次 → 审计 → 回放、DAG 写节点审批与节点条目、失败运行 Task 级回放；本轮另补宿主审批入口与
审批人校验（匿名 401、无审批角色 403）、拒绝与超时、等待审批时取消、DAG 恢复不重跑已完成节点、DAG 全量回放、
写后失败的失败回放，以及 `tenant-b` 的审批与待对账负向用例。1.0 ticket 12 将样板扩为 16 个用例并新增
跨作用域零读写与 SSE 游标续传证据，见 [`muse-and-staging-acceptance.md`](muse-and-staging-acceptance.md)。

## 2. 可重复命令

### 2.1 双 JDK 全量验证（含 MySQL）

数据库账号、密码与地址按你的环境替换；下面是本机实测的一组参数（MySQL 端口 33306、PostgreSQL 端口 5433）：

```powershell
# JDK 21（MySQL + PostgreSQL）
$env:JAVA_HOME='C:\Program Files\Eclipse Adoptium\jdk-21.0.12.8-hotspot'
mvn verify "-Dholdfast.test.mysql.url=jdbc:mysql://127.0.0.1:33306/holdfast?useSSL=false" `
  -Dholdfast.test.mysql.user=root "-Dholdfast.test.mysql.password=" `
  "-Dholdfast.test.postgresql.url=jdbc:postgresql://127.0.0.1:5433/holdfast" `
  -Dholdfast.test.postgresql.user=holdfast -Dholdfast.test.postgresql.password=holdfast

# JDK 17（MySQL；PostgreSQL 契约已在 JDK 21 上跑通）
$env:JAVA_HOME='D:\dev\jdks\temurin-17.0.21.1+2\jdk-17.0.21.1+2'
mvn verify "-Dholdfast.test.mysql.url=jdbc:mysql://127.0.0.1:33306/holdfast?useSSL=false" `
  -Dholdfast.test.mysql.user=root "-Dholdfast.test.mysql.password="
```

本轮最终结果（2026-12-10 重跑）：

- JDK 21（MySQL 9.1 + PostgreSQL 16.9）：`BUILD SUCCESS`，core 683（跳过 2）、store-jdbc 280（0 skipped）、
  model-openai 47、metrics 6、starter 39、store-redis 10、web 70，全部 0 失败。
- JDK 17（MySQL）：`BUILD SUCCESS`，core 683（跳过 3）、store-jdbc 280（125 skipped，PostgreSQL 未配置；
  PostgreSQL 契约已在 JDK 21 上跑通）、model-openai 47、metrics 6、starter 39、store-redis 10、web 70，
  全部 0 失败。
- 跳过的都是跨 JDK 条件用例：JDK 21 跳过“在 17 上拒绝虚拟线程模式”，JDK 17 跳过“在 21 上启用虚拟线程”。
  同一行为在对应 JDK 上由另一条用例覆盖，不是未验证的缺口。
- 证据日志：`.scratch/final-review2-verify-jdk21.log`、`.scratch/final-review2-verify-jdk17.log`。

### 2.2 慢测试 / 回归套件

```powershell
$env:JAVA_HOME='C:\Program Files\Eclipse Adoptium\jdk-21.0.12.8-hotspot'
mvn -B -Pslow verify "-Dholdfast.test.mysql.url=jdbc:mysql://127.0.0.1:33306/holdfast?useSSL=false" `
  -Dholdfast.test.mysql.user=root "-Dholdfast.test.mysql.password="
```

结果：`BUILD SUCCESS`。core 慢测试 13 个通过，包含 `ApprovalInterleavingSlowTest`（审批等待杀实例）、
`RandomizedInterleavingSlowTest` 与 `Phase2RegressionSuiteTest` 11 个；store-jdbc `KillProcessTakeoverTest`
4 个通过。回归报告写到 `holdfast-core/target/holdfast-regression/`，失败消息带 seed 与 case id。

### 2.3 MUSE 样板

```powershell
mvn -B -DskipTests install
mvn -B -f samples/muse-host/pom.xml test `
  "-Dholdfast.test.mysql.url=jdbc:mysql://127.0.0.1:33306/holdfast?useSSL=false" `
  -Dholdfast.test.mysql.user=root "-Dholdfast.test.mysql.password=" `
  -Dmuse.nacos.server-addr=127.0.0.1:8848
```

结果：14 用例通过（本地 Nacos 2.5.3 + MySQL 9.1）。

## 3. 二期公开面与配置增量

- 公开类型：Task 门面、审批/回放/候选对比、`ReplayReportStore`、RoutedRunSpec、routing 包、skill 包、
  DagPredicateInput、QuotaPolicy/QuotaStore、BlobStore、EventBroadcast、TraceContext/TraceContextSource、TelemetrySink。
- 条目：`approval.*`、`reconciliation.decided`、`stage.*`、`node.*`、`skill.*`、`route.decided`。
- 配置：approval、replay、dag、tools.parallel-read-only-limit、quota、redis、tracing、sink、blob、skills。
- 清单以 `holdfast-core/src/test/resources/holdfast/public-surface.txt` 为准，对照测试覆盖配置键、端点、条目与公开类。
- 本轮新增公开面：`ReplayReportStore` 已登记；`QuotaStore.bind` 是已登记类型的新方法；
  `AgentDefinition.parallelism`、`ConfigSnapshot` 的 `parallelism`/`chainedPlan`/`dagPlan` 组件、
  `ExecutionStore.discardQueued` 默认方法按类型粒度登记；`holdfast.dag.parallelism` 已在清单中。

## 4. 已知限制与 1.0 决策建议

已补齐：配置快照已持久化 Chained/DAG 定义正文，跨实例接管测试通过；大对象默认上限已改为严格大于转存阈值；
Redis 跨实例唤醒、降级与 SSE 唤醒测试，以及 TelemetrySink 的元数据与失败隔离测试均已补上。

1. 配额预占已前移到受理写库之前：先用临时凭据原子预占运行次数、估算 token 与并发名额，写库成功后绑定到
   runId；超限时不写任何运行行，重复受理、队列已满、幂等冲突、调度失败都释放预占。配额存储与执行存储仍是
   两个库，先 reserve 后 admit 不在同一事务。1.0 已把临时预占的有效期 T（默认 120 秒）与扫描间隔 S（默认 30 秒）
   独立出来：过期只赋予核对资格，确认没有运行后才按原作用域原周期条件退还；已受理未绑定按持久关联补绑后才调度，
   无法绑定且从未执行时安全收口；终态提交后按运行事实补结一次。历史保留期只用于清理旧数据，不再作为预占超时。
2. 报告与幂等键已外置到 `ReplayReportStore`；同一 key 并发跨实例仍可能各执行一次，`save` 按 key 返回赢家；
   预检失败无回放运行标识，不持久化。
3. 密钥池已接入为可选的同渠道多凭据故障切换（1.0 候选增强）：默认关闭，显式开启且渠道有多个凭据时在首个增量前按错误类别有限切换，单凭据与关闭时保持既有行为；不做凭据托管。
4. Redis 只做 SSE 唤醒，指标仍是适配器计数器；不影响正确性。
5. 候选配置对比只汇总已结束运行的事实，不自动发布；A/B 指标聚合留给实验平台。

**建议**：M1 与 M2 的四条出口标准在本仓库以可重复测试通过，可以进入 1.0 候选；
1.0 发布前复核第 1 项的跨库崩溃窗口与租约清理，并把第 2–5 项写入发布说明。

## 5. 明确不做（二期边界）

- Dynamic Workflow（模型生成执行计划并校验/修复）。
- ReAct 回合内除只读同批并行之外的通用并行与 Eager 预取。
- Sandbox（代码/文件/脚本执行）、DAG 代码节点。
- A2A 跨 Agent 协作、长期记忆、条目树/fork、后台压缩。
- 跨会话 Task、内核内置租户模型/审批 UI、多模型协议、多模态、WebFlux 端点。
- 训练闭环与全量遥测数仓；二期只保证回放材料与 JSONL 导出格式稳定。
- 凭据托管服务或独立模型网关；多凭据故障切换保持可选、默认关闭，不默认装配。
- PostgreSQL 为实验性兼容；本地验收以 MySQL 9.1 跑通，PostgreSQL 契约在 CI 矩阵运行。

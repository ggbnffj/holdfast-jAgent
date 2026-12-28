# holdfast 1.0 发布判定报告

> 对应 ticket 13（公开面、BOM 与 1.0 发布判定）。本报告对**同一候选制品**汇总并复核 G1–G5 与 T1–T10 的证据，
> 给出 Go 或 No-Go 结论。判定不等于发版：真正发版、改版本号、发布制品、打标签、推送远端或接入生产均需另行审批。

## 1. 结论摘要

| 项 | 状态 | 说明 |
| --- | --- | --- |
| 候选制品 | 已固定 | 提交 `ea11b6a8d5aed8489281ebb39c121d8058480d21`（分支 `feature/holdfast-1.0`，含 01–12 全部票据），版本 `0.1.0-SNAPSHOT` |
| 独立 BOM 消费 | 通过 | 仓库外最小宿主只导入 `holdfast-bom`、声明无版本 holdfast 依赖，离线从本地仓库解析、编译并运行 |
| 旧二进制直接运行 / 旧源码重编 | 通过 | `verify-compat.ps1` 在候选制品上两条路径均输出 `COMPAT CLIENT OK` |
| 公开面差异登记 | 通过 | 基线只读，增量全部为加法；无破坏性变化 |
| 复跑矩阵 | 见第 4 节 | JDK 17、JDK 21、虚拟线程、MySQL/PostgreSQL 契约、慢测、回归、基准与 T8a 复验结果逐项记录 |
| T8a MUSE 隔离样板 | 通过 | 原证据 `156626cad` 16/16；最终候选 `ea11b6a8d` 复验结果见第 4.6 节 |
| T8b 真实业务宿主预发 | **未跑** | 没有已授权的真实业务宿主预发环境、实际依赖/鉴权/事务配置与宿主负责人确认 |
| **最终判定** | **No-Go** | **仅因 T8b 未跑**；其余 P0 项均有候选上的真实证据。T8a 通过不代替 T8b，未跑不是不适用 |

**Go 的前置条件**：补齐与 T8a 同一候选指纹的独立 T8b 预发证据并通过
[`muse-and-staging-acceptance.md`](muse-and-staging-acceptance.md) 第 5 节验收表，且本报告未决风险经发布负责人确认；
在此之前不得建议 Go。真正发版另行审批。

## 2. 候选指纹与环境

### 2.1 候选提交与制品指纹

候选在验证前固定，ticket 13 只新增报告与文档，不改生产代码；全部证据指向同一提交与制品：

- 提交：`ea11b6a8d5aed8489281ebb39c121d8058480d21`（`feature/holdfast-1.0`，含已合并的 01–12）
- 版本：`0.1.0-SNAPSHOT`
- 制品生成：JDK 21，`mvn -o install -DskipTests`（日志 `t13-install.log`）

> 环境适配说明（测试代码，不影响生产制品）：本机 `holdfast-web` 的 `GatewaySseEndToEndTest` 启动真实网关子进程
> 需要约 60–90 秒（慢磁盘/类加载），原 30 秒就绪等待在本机必然超时；本票把该测试的就绪等待上限放宽到 120 秒
> （`START_TIMEOUT`），功能断言、超时语义与业务计数均未改动。此改动只在 `holdfast-web` 测试源码，8 个生产 jar 的
> SHA-256 与 `ea11b6a8d` 完全一致（第 2.1 表）；受影响场景（`holdfast-web` 全部测试与全量 verify）已在最终树上复跑。

| 制品 | SHA-256 |
| --- | --- |
| `holdfast` 父 POM | `dec0241320abb5cdce7bc2c155ade3d92eb985992c93ca7db4681e04ea408cdc` |
| `holdfast-bom-0.1.0-SNAPSHOT.pom` | `72d6883b2d297381b46d1da819d27bb7fa0de635bd3ee4fdd960c3cdc27d6a96` |
| `holdfast-core-0.1.0-SNAPSHOT.jar` | `70c61b78f6ed9a520a577bee6515e1877b2147e2598f259881b32c5cfa98d31b` |
| `holdfast-spring-boot-starter-0.1.0-SNAPSHOT.jar` | `7da11a8f2a9d3315487f4ed30f56c087a6dcfaf04018bac8d068f39f74dc965e` |
| `holdfast-store-jdbc-0.1.0-SNAPSHOT.jar` | `26e9ea0737d2d446f6386d2866644a778e50c8dc6cf69d2258e26639a8c500f2` |
| `holdfast-store-redis-0.1.0-SNAPSHOT.jar` | `ce06bbb0221e093f7bfcafbc374b3e0230349b80f2182b69765fc25c3852a86f` |
| `holdfast-model-openai-0.1.0-SNAPSHOT.jar` | `7e3ccd17d51a268b1a58158fc6bc69e2ebd1b3d391463b3ffbf2dc296d27edb1` |
| `holdfast-web-0.1.0-SNAPSHOT.jar` | `6243d0b1c9a9b75af4a4d7c18f3168d327db8fd804ba55337140c632eca2c9cc` |
| `holdfast-metrics-0.1.0-SNAPSHOT.jar` | `fbfee0e8e847ab982f0d57bd7dde7038ac2c62b7e354a76768b132872cab239f` |

编译产物指纹（`holdfast-core/target/classes` 与 `holdfast-store-jdbc/target/classes`，按相对路径排序后哈希，算法与
`SoakDriver.artifactFingerprint` 一致）：`813f487c258edcc1b1345d9bee90d0db6c5d6235af843615df4fe7d619d97f77`。

与前置票指纹的关系（D4 候选变更复核）：

- ticket 12 的 T8a 证据跑在 `156626cadd7e80c25a1a788a3780f22890d41de7`；之后合并 ticket 11 带来内核修复
  （`LeaseHeartbeat`/`RunAttempt` 审批挂起竞态）。候选上 `holdfast-core` jar 由 `ed889bbd…` 变为 `70c61b78…`，
  因此 T8a 样板已在最终候选上复验（第 4.6 节）。
- ticket 11 的 T7 长稳证据跑在 `865774aed0c0ac24f2d2d424372ef85d98c12fe2`（与 `cbe0a20fa` 只差报告），
  其 classes 指纹为 `70fccbef844549c7505f55ac63049cecd2b420e70463a2601ccd9468b3b45d3a`。在 t13 工作树复算该算法
  得到候选 `813f487c…`；逐文件比对确认 `holdfast-core/target/classes` 与 t11 完全一致（0 个文件差异），
  `holdfast-store-jdbc/target/classes` 仅 `JdbcSchema.class` 与 `JdbcSchema$Migration.class` 两个编译产物不同，
  来源是 ticket 08 对 `JdbcSchema.java` 的 7 行插入/3 行删除（V10–V12 版本处理）。候选与 `cbe0a20fa` 之间
  没有其他生产代码差异；ticket 11 的内核修复在候选上原样保留。因此 T7 60 分钟长稳证据沿用并在此说明差异，
  本次未重跑 60 分钟长稳（第 4.5 节）。

### 2.2 环境

| 项 | 值 |
| --- | --- |
| 操作系统 | Microsoft Windows 11 家庭版 中文版，10.0.26300，amd64 |
| CPU / 内存 | 16 个逻辑处理器，31.7 GB RAM |
| JDK 17 | Temurin 17.0.21.1+2 |
| JDK 21 | Temurin 21.0.12+8 |
| Maven | Apache Maven 3.9.9，离线 `-o` |
| MySQL | 9.1，隔离库 `holdfast_13`（127.0.0.1:33306，root 空密码） |
| PostgreSQL | 16，隔离库 `holdfast_13`（127.0.0.1:5433，holdfast/holdfast），实验性 |
| 证据日志 | 本地 `.scratch/logs/`（不随提交入库） |

## 3. 独立 BOM 消费与兼容验证

### 3.1 独立最小宿主

在仓库外目录建立最小 Maven 宿主，只导入 `holdfast-bom` 并声明无版本的七个 holdfast 依赖（core、starter、store-jdbc、
store-redis、model-openai、web、metrics），不依赖仓库反应堆，使用 `mvn -B -o -f <宿主>/pom.xml clean package` 从本地仓库
解析与编译，再用 JDK 21 运行。结果：`BOM HOST OK`，各代表类均从本地仓库候选 jar 加载
（日志 `t13-bom-host.log`、`t13-bom-host-run.log`）。

### 3.2 旧二进制直接运行与旧源码重编

使用 01 票冻结的 `compatibility/client` 与 `compatibility/scripts/verify-compat.ps1`，在隔离仓库分别构建基线 `d8e4e7b`
与候选 `ea11b6a8d`，核对基线制品指纹，然后：

1. 用基线 BOM 编译客户端得到旧二进制，直接在候选运行期类路径上运行（不重编），确认加载候选制品且旧二进制哈希不变；
2. 用候选 BOM 重编同一份客户端源码并运行。

两条路径均输出 `COMPAT CLIENT OK`（日志 `t13-compat.log`；本次以 `-SkipV9` 聚焦旧二进制与旧源码两条路径，
V9 样例与升级/回退演练由 08 票证据与本次 `MySqlV9UpgradeTest`/`PostgreSqlV9UpgradeTest` 覆盖）。

### 3.3 公开面差异、默认值与废弃周期

- 冻结基线 `compatibility/baseline/` 只读；`compatibility/baseline/increments/` 登记的差异全部为加法，无删除、改写或
  默认值变更。`CompatibilityContractTest`、`CompatibilityCounterexampleTest`、各模块 `PublicSurfaceTest`、
  `CompatibilityConfigDefaultsTest`、`CompatibilityWebContractTest` 在本次全量中通过。
- 公开面增量：
  - 公开类型：`QuotaBindingState`、`ModelChannelConfig`、`ModelChannelFactory`、`ReplayChannelConfig`、`ReplayConfigSource`；
  - 配置键：`holdfast.models.*.reasoning-effort`、`temperature`、`max-output-tokens`、`api-keys`、`credential-failover`、
    `holdfast.quota.temporary-ttl`、`holdfast.quota.scan-interval`、`holdfast.dag.node-budget-enabled`；
  - 签名增量：`CredentialProvider` 三个默认方法、`QuotaStore`/`ExecutionStore` 多个默认方法、`RunDraft`/`RunRecord`/
    `ConfigSnapshot`/`ReplayReport` 等新组件与保留旧构造、`OperationsClient.replay` 新默认重载等；
  - 端点、条目类型、HTTP 错误、SSE 帧：无新增或改写；错误枚举新增 `QUOTA_BINDING_FAILED`。
- 配置默认值增量：三项生成参数缺省不发送（`(none)`）；`holdfast.models.*.api-keys=[]`；
  `holdfast.models.*.credential-failover=false`；`holdfast.quota.temporary-ttl=PT2M`（120 秒）；
  `holdfast.quota.scan-interval=PT30S`（30 秒）；`holdfast.dag.node-budget-enabled=false`。既有默认值未变。
- 兼容承诺与废弃周期：0.x 不承诺兼容；**1.0 起执行语义化版本，废弃的公开接口至少保留两个次版本**。
  兼容范围：JDK 17 与 21（虚拟线程仅 21 且显式开启）、Spring Boot 3.2.5 到最新 3.x（不含 4）、MySQL 8 为承诺存储、
  PostgreSQL 16 实验性、内置端点只做 Servlet 栈、Redis 只做跨实例 SSE 唤醒。

## 4. 复跑矩阵（同一候选，单跑）

> 以下命令均在 t13 工作树执行，数据库为 `holdfast_13`；日志位于本地 `.scratch/logs/`，不提交入库。

### 4.1 JDK 17 全量 `verify`（MySQL 契约）

- 命令：`bash .scratch/notes/verify.sh /d/.../.scratch/t13 holdfast_13 17 .scratch/logs/t13-final-jdk17.log verify`
- 结果：**BUILD SUCCESS**（9 模块）：core 851 / 0 / 0 / 3（3 项为既有跨 JDK 条件跳过）、store-jdbc 345 / 0 / 0 / 153
  （按既定口径 JDK 17 跳过 PostgreSQL 契约，PG 由 4.2 覆盖）、model-openai 87、metrics 8、web 75、store-redis 11、starter 78。
- 说明：首轮在 `GatewaySseEndToEndTest` 因本机网关子进程启动 >30 秒超时失败；按 2.1 说明放宽测试就绪等待到 120 秒后重跑全绿。

### 4.2 JDK 21 全量 `verify`（MySQL + PostgreSQL 契约）

- 命令：`bash .scratch/notes/verify.sh /d/.../.scratch/t13 holdfast_13 21 .scratch/logs/t13-final-jdk21.log verify`
- 结果：**BUILD SUCCESS**（9 模块，store-jdbc 耗时 49:00）：core 851 / 0 / 0 / 2、store-jdbc 345 / 0 / 0 / 0
  （MySQL 全量与 PostgreSQL 全契约均跑：PG BlobStore 3、ExecutionStore 55、OneTurn 11、Phase2Store 25、QuotaBindingSchema 8、
  QuotaStore 25、ToolLoop 21、SchemaVersion、TransactionIndependence、V9Upgrade 5、PublicSurface 3）、model-openai 87、
  metrics 8、web 75（`GatewaySseEndToEndTest` 23.59s 通过）、store-redis 11、starter 78。
- 环境事件（如实记录）：首轮 JDK 21 全量在 09:0x–14:55 遭遇本机休眠/挂起，导致 `PostgreSqlExecutionStoreContractTest`
  与 `PostgreSqlPhase2StoreContractTest` 的 JDBC 连接 `SocketTimeoutException`（单测 elapsed 19932s / 15803s，非代码缺陷，
  PG 服务本身健康）；该轮终止后在防休眠守护下重跑，本结果为重跑结果。

### 4.3 JDK 21 虚拟线程与平台线程

- 平台线程：4.1/4.2 全量 verify 默认走平台线程模式（`holdfast.executor.mode` 默认 platform），全部通过。
- 虚拟线程定向（JDK 21，`t13-vt.log`）：`ConcurrencyCapTest` 5（1 项既有跨 JDK 条件跳过）、`RunExecutorTest` 7
  （1 项既有跳过）、`HoldfastAutoConfigurationTest` 25（含 `holdfast.executor.mode=virtual` 自动装配用例）、
  `MinimalExampleIntegrationTest` 1；合计 38 运行 / 0 失败 / 0 错误 / 2 既有跳过，BUILD SUCCESS。
- JDK 17 不提供虚拟线程：`RunExecutorTest`/`ConcurrencyCapTest` 的虚拟线程用例在 JDK 17 上按既有条件跳过（4.1 的 skipped）。

### 4.4 慢测、二期回归与基准

- 慢测与回归（JDK 21，`t13-slow.log`，`-Pslow`，显式排除 60 分钟 `SoakMultiInstanceTest`——其 T7 证据见 4.5）：
  core `ApprovalInterleavingSlowTest` 1、`RandomizedInterleavingSlowTest` 1、`Phase2RegressionSuiteTest` 11（合计 13），
  store-jdbc `KillProcessTakeoverTest` 4；共 17 运行 / 0 失败 / 0 错误 / 0 跳过，BUILD SUCCESS。
- 基准（JDK 21，空闲单跑，`t13-bench.log`）：`CapacityBenchmarkTest` 1（0.958s）、`KernelOverheadBenchmarkTest` 1
  （0.072s）、`StoreCommitBenchmarkTest` 1（0.312s），3 / 0 / 0 / 0，BUILD SUCCESS；JDK 17 全量（4.1）中三项基准同样通过。
- 说明：并发构建负载下 `KernelOverheadBenchmarkTest` 曾在 t02/t08/t11 日志中偶发超 500us 预算（环境负载），
  空闲单跑稳定通过，未放宽阈值。

### 4.5 T7 60 分钟长稳复用说明

- T7 证据来自 ticket 11：`SoakMultiInstanceTest` 双实例活跃 3,600,084 ms、种子 `20261227`、速率 1.0/s，报告
  [`soak/soak-report.md`](soak/soak-report.md) 与复跑脚本 [`soak/run-soak.sh`](soak/run-soak.sh)，日志目录
  `.scratch/logs/t11-soak60/`。结果：受理吞吐 0.988/s、终态吞吐 1.089/s、排空 1,601 ms；重复写 0、无主运行 0、
  配额凭据 0、无解释账差 0、越权读取 0；批准写 358 = 业务备注 358 = 非重复尝试 358；越权探测 1,758 次全阻断；
  回放 355 次全成功且无业务写；4 次强杀后 8/8 探针由另一实例接管续跑完成；4 次存储故障与 20 份脱敏现场。
- 候选变更复核（D4 第 4 条）：T7 长稳生产代码与最终候选一致（`865774aed..cbe0a20fa` 仅差报告文档；本票复算
  `holdfast-core/target/classes` 与 t11 逐文件一致，`holdfast-store-jdbc/target/classes` 仅 `JdbcSchema.class` 与
  `JdbcSchema$Migration.class` 因 ticket 08 的版本提示改动而不同，核心执行/配额类一致）。本票未重跑 60 分钟长稳，
  按规格复用并说明；最终候选上的全量契约、回归与慢测见 4.1–4.4。

### 4.6 T8a MUSE 样板候选复验

- 原因：ticket 12 的 T8a 证据跑在 `156626cad`；之后合并的 ticket 11 带来内核修复（`LeaseHeartbeat`/`RunAttempt`
  审批挂起竞态），属于审批链路的受影响场景，因此在最终候选上复验。
- 方法：隔离 Nacos 2.5.3（端口 18848，独立数据目录，仅发布/删除 `muse-pilot-t12-host.yaml` / `MUSE_PILOT_T12`，
  不触碰共享 8848），数据库 `holdfast_13` 的 `muse_*` 表前缀；按 ticket 12 记录的方式用 JAR 类路径 + JUnit Console
  运行 `MusePilotIntegrationTest` 全部用例（规避慢磁盘目录类加载造成的 10 秒 HTTP 登录超时；两次 Maven surefire
  目录类路径尝试均在 `shouldCancelADagRunWaitingForApproval` 的 `login` 处 10s 超时，属环境现象，非候选缺陷）。
- 结果：**16 found / 16 started / 16 successful / 0 failed / 0 skipped**（日志 `t13-muse-console.log`），覆盖网关、
  鉴权、Nacos 配置、宿主表与 holdfast 表共存、读→审批→写→审计→回放、拒绝/超时/取消零写、跨作用域零越权、
  DAG 恢复、持久游标续传、获批写恰好一次、回放新增写零。测试结束已关闭宿主与网关、删除 Nacos 测试配置。

## 5. G1–G5 索引

| 出口 | 状态 | 证据 |
| --- | --- | --- |
| G1 配额恢复 | 通过 | 02：`QuotaExpiryRecoveryTest` 19、`QuotaAdmissionTest` 13、`AbstractQuotaStoreContract` 23×3 适配器、`MySqlQuotaBindingSchemaTest`/`PostgreSqlQuotaBindingSchemaTest` 6/6、V10 迁移、T=120s/S=30s；03：`QuotaBindingRecoveryTest` 15、`QuotaRecoveryCrashTest`（跨进程）、V11、`FinishCause.QUOTA_BINDING_FAILED`；04：`QuotaSettlementRecoveryTest` 16、`QuotaSettlementCrashTest` 2（跨进程）、V12。均在最终候选 JDK17/21 全量中通过（4.1/4.2） |
| G2 配置可解释 | 通过 | 05：`OpenAiModelParamsTest`、`ModelInputAssemblerTest`、`ModelGenerationParamsBindingTest`；06：`ModelConfigPinningTest` 15、`ConfigSnapshotTest` 7、`ConfigSnapshotsTest` 22、`ModelConfigTakeoverTest` 8（starter）；07：`ReplayConfigProvenanceTest` 10、`ReplayOperationsTest` 9、`ReplayEngineTest` 17、`JdbcReplayReportStoreTest` 5；跨实例接管/回放来源区分在最终候选全量中通过 |
| G3 升级与兼容 | 通过 | 01：V9 样例双库 74 项可重复校验（`compat-v9.log`）、`CompatibilityContractTest` 3、`CompatibilityCounterexampleTest` 9、基线只读；08：`MySqlV9UpgradeTest` 5、`PostgreSqlV9UpgradeTest` 5、`Phase2SchemaScriptTest` 11（V1–V12 冻结）、`upgrade-drill.ps1` 演练 `UPGRADE AND ROLLBACK DRILL OK`、`upgrade-and-rollback.md`、`legacy-quota-check.sql`；13：旧二进制/旧源码重编 `COMPAT CLIENT OK`、独立 BOM `BOM HOST OK`（第 3 节） |
| G4 生产形态验证 | **未完全满足** | 11：T7 60 分钟长稳与故障注入（4.5，通过）；12：T8a 隔离 MUSE 样板通过并在候选复验（4.6），**T8b 真实业务宿主预发未跑**（无授权环境与宿主确认，见 `muse-and-staging-acceptance.md`）→ 按规格缺独立预发证据即 No-Go |
| G5 发布工程 | 通过 | 本报告：候选指纹与制品 SHA-256（2.1）、独立 BOM 消费与兼容验证（3）、复跑矩阵（4）、公开面差异全为加法且已登记（3.3）、默认值与废弃周期（3.3）、文档与限制同步（第 8 节）；不自动发版（第 9 节） |

## 6. T1–T10 索引

| 编号 | 状态 | 证据与备注 |
| --- | --- | --- |
| T1 配额回收与迟到竞争 | 通过 | `QuotaExpiryRecoveryTest`（T+S 归还三项额度、同周期新请求成功、双扫描器/迟到受理只绑定或一次退还） |
| T2 补绑/断点/双实例 | 通过 | `QuotaBindingRecoveryTest` 15（三个断点、绑定前零派发、取消/审批并发、安全收口）+ `QuotaRecoveryCrashTest` 跨进程 + 04 `QuotaSettlementRecoveryTest` 16 / `QuotaSettlementCrashTest` 2 |
| T3 长等待/跨周期/存储故障 | 通过 | `QuotaExpiryRecoveryTest`（跨周期只改原账）、`QuotaSettlementRecoveryTest`（排队/运行中/WAITING 跨 T 与历史清理不误退、跨周期多作用域、有限批次排空、异常隔离、低基数日志） |
| T4 参数与预算 | 通过 | `OpenAiModelParamsTest`（省略/0 温度/非法值不发请求）、`ModelInputAssemblerTest`（32000/64000/256000 阈值与头尾截断、条目原文）、`ModelGenerationParamsBindingTest`（旧构造/starter 绑定）；`ConfigSnapshotsTest` 等效同哈希/行为变化不同哈希/省略与 0 区分 |
| T5 接管/回放来源 | 通过 | `ModelConfigPinningTest` 15、`ModelConfigTakeoverTest` 8、`ConfigSnapshotsTest` 22、`ReplayConfigProvenanceTest` 10、`ReplayOperationsTest` 9、`ReplayEngineTest` 17、`JdbcReplayReportStoreTest` 5（旧哈希/原会话不改写、全量零模型调用、只读实跑零真实写、报告跨实例单赢家） |
| T6 兼容/升级/回退 | 通过 | 01 兼容基线与 V9 样例、08 两方言升级与中断续迁/过新库拒绝/自定义前缀、隔离演练 `UPGRADE AND ROLLBACK DRILL OK` 与 `FORWARD-FIX-REQUIRED`、13 旧二进制/旧源码重编与独立 BOM |
| T7 双实例长稳与故障注入 | 通过 | ticket 11 真实 60 分钟（4.5）：指纹、种子、吞吐、排空、资源峰值与四类零项；强杀 4 次、存储故障 4 次、20 份脱敏现场 |
| T8a MUSE 隔离样板 | 通过 | ticket 12 16/16（`156626cad`）+ 候选复验 16/16（4.6，`t13-muse-console.log`） |
| T8b 真实业务宿主预发 | **未跑** | 无授权的真实业务宿主预发环境、实际依赖/鉴权/事务配置与宿主负责人确认；未以样板/假宿主/生产替代；交接表见 `muse-and-staging-acceptance.md` → **No-Go 唯一原因** |
| T9 复跑矩阵与 BOM | 通过 | 4.1 JDK17 全量、4.2 JDK21 全量（MySQL+PG）、4.3 平台/虚拟线程、4.4 慢测/回归/基准、第 3 节独立 BOM 与旧二进制兼容 |
| T10 可选增强 | 通过（已纳入） | 09：`OpenAiCredentialFailoverTest` 25、`KeyPoolCredentialProviderTest` 10、`CredentialFailoverConfigTest` 6、`OpenAiCompatibleModel` 87 项；开关 `credential-failover` 默认关闭、`api-keys` 默认空。10：`DagNodeBudgetTest` 31、`OrchestrationConfigBindingTest` 12、`TelemetryDispatcherTest`、`MicrometerTelemetryTest` 8；开关 `dag.node-budget-enabled` 默认关闭，不新增公开事件类型 |

## 7. 未决风险与已知限制

- **T8b 未跑**：发布判定为 No-Go；补齐独立真实业务宿主预发证据（同一候选指纹、宿主负责人确认）前不得建议 Go。
- 回放幂等：同一幂等键并发跨实例仍可能各执行一次，只保证持久报告有唯一赢家；预检失败无回放运行标识时不存报告。
- Redis 仅用于跨实例 SSE 唤醒，数据库是唯一事实源；PostgreSQL 为实验性兼容（本机契约慢，仍跑通全部 PG 契约）。
- 跨库无分布式事务：配额预占/绑定/结算通过有效期 T、持久关联与对账恢复，不承诺跨库强事务与全局恰好一次。
- V9 遗留且无可靠关联的旧配额凭据需停机核查人工处置（`legacy-quota-check.sql` 与 Runbook）；缺失用量保留待核对，
  不擅自记零。
- 环境适配与现象：`GatewaySseEndToEndTest` 就绪等待 30s→120s（测试代码，见 2.1）；MUSE 样板在 Maven surefire
  目录类路径下登录 10s 超时、改用 JAR 类路径 + JUnit Console 复跑；`KernelOverheadBenchmarkTest` 在并发构建负载下
  会超 500us 预算（空闲单跑通过，见 4.4）；本机休眠曾导致一次 JDK21 PG 契约连接 SocketTimeout（见 4.2）。
- `SoakMultiInstanceTest` 的隔离前缀 `hfs11` 表保留在 `holdfast_11` 供复核（复跑脚本默认清理）。

## 8. 文档同步与登记清单

- 文档：`README.md`、`agent-runtime/CONTEXT.md`（新增「发布判定」等术语）、`agent-runtime/access-guide.md`（兼容矩阵、
  已知限制、废弃周期）、`agent-runtime/design.md`、`agent-runtime/phase-2-exit-acceptance.md`（修正配额时序旧表述）、
  `agent-runtime/upgrade-and-rollback.md`、`agent-runtime/muse-and-staging-acceptance.md`、
  `agent-runtime/soak/soak-report.md`、本报告。
- 登记：本票无生产代码与公开面变更，`compatibility/baseline/increments/` 与 `public-surface.txt` 无需新增；01–10
  的公开面增量（5 个公开类型、8 个配置键、各默认默认方法/组件与错误原因 `QUOTA_BINDING_FAILED`）均已在
  `compatibility/baseline/increments/` 登记，且 `CompatibilityContractTest`/`CompatibilityCounterexampleTest` 通过。
- 迁移：V10–V12 追加脚本（MySQL/PostgreSQL 双方言、幂等），V1–V9 已发布脚本未改（`Phase2SchemaScriptTest` 摘要冻结）。

## 9. 发版审批声明

本报告只给出发布判定：**No-Go（仅因 T8b 真实业务宿主预发未跑）**。真正发版、修改版本号、发布制品、打标签、
推送远端或接入生产均需另行审批；本票未执行上述任何动作。

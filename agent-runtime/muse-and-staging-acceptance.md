# MUSE 样板与真实业务宿主预发验收表（T8a / T8b）

> 对应 ticket 12。T8a 在本机隔离的 MUSE 样板环境真实执行并归档证据；T8b 因没有已授权的真实业务宿主预发环境与宿主负责人确认，
> 保留「未跑」状态，结论为 **No-Go**。本文件是 T8b 的可交接验收表；T8a 通过不代替 T8b，T8b 未跑不是「不适用」。

## 1. 结论摘要

| 项 | 状态 | 结论 |
| --- | --- | --- |
| T8a 隔离 MUSE 样板 | 通过 | 16 个集成用例全部通过，覆盖读 → 审批 → 写 → 审计 → 回放、拒绝、跨作用域、DAG 恢复与 SSE 游标续传 |
| T8b 真实业务宿主预发 | 未跑 | 没有已授权的真实业务宿主预发环境、实际依赖与宿主负责人确认；不得用样板、假宿主或生产替代 |
| 发布判定 | No-Go | 缺一份独立预发证据即 No-Go；补齐第 5 节验收表并通过前不得建议 Go |

## 2. 候选指纹与环境

### 2.1 候选指纹

候选制品在验证前固定，来自集成分支 `feature/holdfast-1.0` 的提交：

- 提交：`156626cadd7e80c25a1a788a3780f22890d41de7`（`feature/holdfast-1.0`，含已合并的 01–10）
- 版本：`0.1.0-SNAPSHOT`
- 本票只修改样板与文档，不改候选制品；样板经本地仓库解析下列制品。

| 制品 | SHA-256 |
| --- | --- |
| `holdfast-bom-0.1.0-SNAPSHOT.pom` | `72d6883b2d297381b46d1da819d27bb7fa0de635bd3ee4fdd960c3cdc27d6a96` |
| `holdfast-core-0.1.0-SNAPSHOT.jar` | `ed889bbdc2aabec41546543af51e91f8bee1acfa44cfe9058db315a70e9987fe` |
| `holdfast-spring-boot-starter-0.1.0-SNAPSHOT.jar` | `7da11a8f2a9d3315487f4ed30f56c087a6dcfaf04018bac8d068f39f74dc965e` |
| `holdfast-store-jdbc-0.1.0-SNAPSHOT.jar` | `26e9ea0737d2d446f6386d2866644a778e50c8dc6cf69d2258e26639a8c500f2` |
| `holdfast-model-openai-0.1.0-SNAPSHOT.jar` | `7e3ccd17d51a268b1a58158fc6bc69e2ebd1b3d391463b3ffbf2dc296d27edb1` |
| `holdfast-web-0.1.0-SNAPSHOT.jar` | `6243d0b1c9a9b75af4a4d7c18f3168d327db8fd804ba55337140c632eca2c9cc` |
| `holdfast-metrics-0.1.0-SNAPSHOT.jar` | `fbfee0e8e847ab982f0d57bd7dde7038ac2c62b7e354a76768b132872cab239f` |
| `holdfast-store-redis-0.1.0-SNAPSHOT.jar` | `ce06bbb0221e093f7bfcafbc374b3e0230349b80f2182b69765fc25c3852a86f` |

### 2.2 宿主版本与技术栈

| 组件 | 版本 |
| --- | --- |
| 样板宿主 | `muse-host-sample 0.1.0-SNAPSHOT`（Spring Boot 3.2.5，release 17） |
| Spring Cloud / Spring Cloud Alibaba | 2023.0.3 / 2023.0.1.2 |
| Spring Cloud Gateway | 4.1.5（独立进程，`StripPrefix=1` 前置） |
| Nacos | 服务端 2.5.3，客户端 2.3.2 |
| Druid / MyBatis-Plus / Sa-Token | 1.2.23 / 3.5.7 / 1.38.0 |
| MySQL | 9.1（连接 127.0.0.1:33306） |
| 测试 JVM | JDK 21.0.12 |

### 2.3 环境类别、时间与证据

- 环境类别：**隔离本地 MUSE 样板环境**（不是业务预发，不是生产）；专用 MySQL 库 `holdfast_12`。
- Nacos：本次运行使用**隔离的 Nacos 2.5.3 独立实例**（`127.0.0.1:18848`，独立数据目录）；共享的 `127.0.0.1:8848`
  在运行期间不可达，未启动、重启、修改或停止它。测试只发布/删除测试专用配置 `muse-pilot-t12-host.yaml` /
  `MUSE_PILOT_T12`，结束时已删除。
- 时间：2026-12-28 04:47:39–04:49:58（Asia/Shanghai）。
- 步骤：
  1. 用 JDK 21 从候选提交安装 8 个制品到本地仓库（`-Dmaven.test.skip=true install`，`BUILD SUCCESS`）。
  2. 启动隔离 Nacos 2.5.3 独立实例并等待就绪。
  3. 运行 `samples/muse-host` 的 `MusePilotIntegrationTest` 全部 16 个用例；测试内部先发布 Nacos 配置，
     再启动 Servlet 宿主与独立网关进程，数据库使用 `holdfast_12` 的 `muse_*` 表前缀，结束时关闭进程并删除 Nacos 配置。
- 证据日志（本地日志目录，不随提交）：`t12-install.log`（制品安装）、`t12-muse-console.log`（16 个用例通过）、
  `t12-muse.log`（慢磁盘下 Maven surefire 首次尝试，因 Nacos gRPC 首连在慢类加载下超时而失败，见第 7 节）。
- 复跑命令：

```powershell
mvn -B -DskipTests install
mvn -B -f samples/muse-host/pom.xml test `
  "-Dholdfast.test.mysql.url=jdbc:mysql://127.0.0.1:33306/holdfast_12?useSSL=false" `
  -Dholdfast.test.mysql.user=root "-Dholdfast.test.mysql.password=" `
  -Dmuse.nacos.server-addr=127.0.0.1:8848
```

> 测试使用唯一 dataId/group（`muse-pilot-t12-host.yaml` / `MUSE_PILOT_T12`），只能指向专用测试库与测试配置，
> 不要指向真实 MUSE 环境；不要在生产或共享预发执行会清理表的样板初始化逻辑。

## 3. T8a 证据（通过）

`MusePilotIntegrationTest` 16 个用例全部通过（16 found / 16 started / 16 successful / 0 failed / 0 skipped）。

| 验收点 | 用例与断言 |
| --- | --- |
| 网关、鉴权、Nacos 配置、MySQL 宿主表与 holdfast 表共存 | `shouldLoadConfigurationFromNacosInsteadOfTheLocalFile`、`shouldUseDruidAndMyBatisPlusWithPrefixedTables`、`shouldCommitAdmissionOutsideTheHostTransaction`、`shouldStreamThroughTheGatewayWithoutBuffering`、`shouldLetTheKernelTimeOutBeforeTheGateway`；Nacos 绑定 `approval.timeout=8s`、`default-policy=reject`、`replay.retention=7d`、`dag.parallelism=2`；Druid 数据源；`muse_note` 与 `muse_session` 等同库共存 |
| 读 → 审批 → 写 → 审计 → 回放；获批业务写恰好一次；回放新增写为零 | `shouldApproveWriteOnceAndReplayWithoutExecutingItAgain`：`readNote` → 经网关宿主 `/muse/approval/decide` 批准 → `writeNote` 恰好一次；`muse_note` 中 `MUSE 写入备注` 计数 1；`writeNote` 台账 `FINISHED` 1；条目含 `approval.requested`、`approval.decided`、`tool.result`；审批 `APPROVED`；FULL 回放 `completed=true`、`entriesMatch=true`、`status=COMPLETED`，回放后备注计数与写台账仍为 1 |
| 拒绝后新增写为零 | `shouldNotWriteWhenTheApproverRejects`：审批 `REJECTED`，运行 `FAILED`，`MUSE-DAG-拒绝` 备注 0，`writeNote` 台账 0，写节点 `node.finished` 补齐 |
| 审批超时/取消不写 | `shouldNotWriteWhenTheApprovalTimesOut`、`shouldCancelADagRunWaitingForApproval`：`MUSE-DAG-超时` 与 `MUSE-DAG-取消` 备注均为 0，审批状态分别为 `EXPIRED` 与关闭等待记录 |
| 跨作用域越权读/写为零 | `shouldKeepCrossScopeReadsAndWritesAtZero`：`tenant-b` 的待审批、已批准审批、待对账列表与 `TaskClient.views("tenant-b")` 均为空；`tenant-a` 可查到本作用域任务；获批写 `MUSE-DAG-跨作用域` 恰好 1 次；经网关以 `scopeRef=tenant-b` 回放返回 403，门面层同参数抛 `IllegalArgumentException`，运行总数不变，业务写仍为 1；同作用域 FULL 回放不新增业务写 |
| 匿名与无审批角色越权为零 | `shouldRejectApprovalFromAnonymousOrUnauthorizedApprover`：匿名 401、`bob` 403，审批保持 `PENDING`；取消后运行 `CANCELLED`，业务备注计数不变；`shouldRejectAnonymousManagementCallsAndKeepTenantScopesSeparate`：匿名管理查询与回放 401 |
| 编排恢复不重复已完成节点 | `shouldRunADagWriteNodeThroughApprovalAndReplayWithoutSideEffect`：DAG `draft` 模型节点 → `write` 写节点；审批挂起恢复后 `node.started` 的 `draft` 为 1、`write` 为 1，`MUSE-DAG-写入` 备注 1；FULL 回放保留 `node.started/node.finished` 条目且不重放写工具 |
| 重连后持久序号续传（SSE 游标/Last-Event-ID） | `shouldResumePersistedSequenceAfterReconnectWithLastEventId`：首次连接收到持久事件 id（`会话:顺序号`）后断开；经网关带 `Last-Event-ID` 重连，续传顺序号全部大于游标、递增不重复、不含已收到的游标事件、包含 `RunCompleted`，且与 `muse_entry` 中游标之后的持久顺序号对齐，覆盖到最大顺序号 |
| 失败回放不重放写 | `shouldReplayAFailedRunFromTheTaskFacade`、`shouldReplayAFailedRunAfterWriteWithoutExecutingItAgain`：写后失败运行 FULL 回放 `entriesMatch=true`，`MUSE 写后失败` 备注仍为 1 |

### 3.1 脱敏业务与审计计数（来自最终通过运行后的 `holdfast_12`）

业务表 `muse_note`（合成内容，非真实业务数据）：

| 内容 | 行数 | 说明 |
| --- | --- | --- |
| `MUSE 写入备注` | 1 | ReAct 读 → 审批 → 写恰好一次 |
| `MUSE-DAG-写入` | 1 | DAG 写节点恰好一次 |
| `MUSE-DAG-跨作用域` | 1 | 本作用域恰好一次，跨作用域回放未新增 |
| `MUSE 写后失败` | 1 | 写后失败运行恰好一次，失败回放未新增 |
| `宿主表` | 1 | MyBatis-Plus 宿主表读写用例 |
| `MUSE-DAG-拒绝`、`MUSE-DAG-超时`、`MUSE-DAG-取消` | 0 | 拒绝、超时、取消均未产生业务写 |

审计事实：

| 表 | 计数 |
| --- | --- |
| `muse_approval` | 共 8：`APPROVED` 4、`PENDING` 2、`REJECTED` 1、`EXPIRED` 1 |
| `muse_entry` | `run.started` 18、`run.finished` 18、`run.resumed` 10、`message.user` 18、`message.assistant` 13、`approval.requested` 12、`approval.decided` 10、`tool.call` 8、`tool.result` 8、`node.started` 13、`node.finished` 14、`session.created` 18 |
| `muse_tool_call` | `readNote/FINISHED` 2；`writeNote/FINISHED` 5（其中 1 条为等待审批时取消、未执行业务写的调用；实际业务写 4 行，见上表） |
| `muse_run` | 共 18：`COMPLETED` 9、`FAILED` 7、`CANCELLED` 2（含回放运行） |

### 3.2 清理结果

- Nacos 测试配置 `muse-pilot-t12-host.yaml` / `MUSE_PILOT_T12` 已删除（读取返回 404）；未触碰其他配置。
- 测试结束时网关进程、宿主上下文、假模型与隔离 Nacos 实例均已停止；隔离 Nacos 临时目录与数据目录已删除。
- `holdfast_12` 中本次样板产生的 `muse_*` 测试表已清理；未操作其他 `holdfast_*` 库。

## 4. T8b 未跑原因与结论

- 当前环境没有已授权的真实业务宿主预发应用、实际依赖/鉴权/事务配置或宿主负责人确认。
- 按规格要求，**不得以样板、假宿主或生产环境替代**，也不在共享预发执行会重置表或覆盖配置的样板初始化逻辑。
- 因此 T8b 保留「未跑」，**不得勾选完成**；总判定为 **No-Go**。
- **T8a 通过不代替 T8b；T8b 未跑不是「不适用」。** 只有取得与 T8a 同一候选指纹的独立预发证据并通过第 5 节验收，
  才可重新评估发布判定。

## 5. T8b 可交接验收表（待宿主负责人填写）

### 5.1 证据字段

| 字段 | 要求 | 本次记录 |
| --- | --- | --- |
| 候选指纹 | 与 T8a 同一候选提交与制品 SHA-256（第 2.1 节），并注明宿主实际解析到的制品指纹 | 待填 |
| 宿主版本 | 真实业务宿主应用名、版本、构建号/提交，以及 Spring Boot、持久化、鉴权与事务配置版本 | 待填 |
| 环境类别 | 明确为授权隔离的业务预发环境（非样板、非本地、非生产）；说明网络与数据隔离边界 | 待填 |
| 时间 | 验证开始与结束时间（含时区） | 待填 |
| 步骤 | 可复跑的授权验证步骤/命令；覆盖真实业务链的读、批准、拒绝、回放路径；仅使用授权合成数据 | 待填 |
| 脱敏业务与审计计数 | 同一业务目标批准后业务写恰好 1 次；拒绝新增写 0；越权新增写 0；回放新增写 0；业务记录与审计事实（审批、条目、台账）相符；不得包含真实用户内容或凭据 | 待填 |
| 清理结果 | 测试数据/临时配置清理情况、进程与资源回收、未影响共享环境 | 待填 |
| 宿主负责人确认 | 负责人姓名/角色与确认时间；可提交脱敏复跑记录，不要求交出访问权限 | 待填 |
| 证据位置 | 脱敏日志/报告归档位置（可随发布材料提供，不要求公开访问权限） | 待填 |

### 5.2 通过条件（全部满足才可改判）

- [ ] 候选指纹与 T8a 完全一致，或已按候选变更规则重新标识并复验受影响场景。
- [ ] 使用真实业务宿主的实际构建、依赖、鉴权、事务与配置链，在授权隔离的预发环境执行。
- [ ] 仅使用授权合成数据；未执行重置表或覆盖配置的样板初始化脚本；未触碰生产。
- [ ] 同一业务目标批准后业务写恰好一次；拒绝、越权与回放新增写均为零；业务记录与审计事实相符。
- [ ] 已归档候选指纹、宿主版本、环境类别、时间、步骤、脱敏计数与清理结果。
- [ ] 宿主负责人已确认；缺一份独立预发证据即维持 No-Go。

| 角色 | 姓名/标识 | 确认时间 | 结论 |
| --- | --- | --- | --- |
| 业务宿主负责人 | 待填 | 待填 | 待填 |
| 发布负责人复核 | 待填 | 待填 | 待填 |

## 6. 判定规则

- 规格 T8a 通过只说明隔离 MUSE 样板通过，不替代 T8b 的真实业务宿主预发。
- T8b 在未授权、无环境或无证据时保留「未跑」，不得降级为「不适用」或「通过」。
- 本表与候选指纹、制品指纹、复跑命令一并归档；候选改变时重新标识并复验受影响场景，旧证据不可冒用。

## 7. 本次执行的已知环境说明

- 本次运行期间本机文件系统 `stat` 延迟显著（并发长稳任务占用磁盘），Maven surefire 以目录形式加载类路径时
  类加载过慢，导致 Nacos 客户端首次 gRPC 建连在 3 秒服务器检查窗口内超时并读到空配置（本地日志 `t12-muse.log`）。
- 为避免把环境慢误判为代码失败，本次用同一 Maven 编译产物与同一 pom 解析出的测试依赖，将 `target/test-classes`
  与 `target/classes` 打包为 JAR（消除目录逐类 `File.exists` 查询），通过 JUnit Platform Console 运行同一
  `MusePilotIntegrationTest` 全部 16 个用例并通过（日志 `t12-muse-console.log`）。
- `GatewayProcess` 的就绪等待上限由 30 秒放宽到 120 秒，以适配慢启动环境；功能断言、超时语义与业务计数均未放宽。
- 隔离 Nacos 实例（端口 18848）与 `holdfast_12` 专库仅用于本次隔离样板；共享 Nacos 8848 与生产环境未被操作。

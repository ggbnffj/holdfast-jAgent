# holdfast 一期交付总结

> 版本：`0.1.0-SNAPSHOT`　日期：2026-12-08　范围：设计第 19 章「一期：可恢复的最小闭环」。
> 34 张票全部完成；三条出口标准均有可重复运行的证据。最后 6 个提交在本地 `main`，尚未推送。

## 1. 交付范围

### 1.1 制品

| 制品 | 职责 |
| --- | --- |
| `holdfast-bom` | 统一版本清单，宿主导入后只引需要的制品 |
| `holdfast-core` | 门面、ReAct 循环、上下文装配、条目与状态、执行权、取消、接管、工具管线 |
| `holdfast-spring-boot-starter` | 自动装配、配置绑定、工具 Bean 扫描、Jackson 端口、数据源与生命周期 |
| `holdfast-store-jdbc` | MySQL 8 与 PostgreSQL 的 JDBC 执行存储，建表与结构升级 |
| `holdfast-model-openai` | OpenAI 兼容流式对话、宽容解析、错误类别、渠道治理、用量与成本 |
| `holdfast-web` | 内置 REST 与 SSE 端点，默认关闭，基础路径可配，支持断线续传 |
| `holdfast-metrics` | 遥测事件到 Micrometer 指标的适配 |

### 1.2 文档与证据

- `agent-runtime/design.md`、`spec.md`、`CONTEXT.md`、`adr/0001`–`0015`。
- `agent-runtime/scenario-coverage.md`：25 个一期回归场景到测试的映射。
- `agent-runtime/invariant-coverage.md`：十条不变量与错误影响范围三条规则的测试映射。
- `agent-runtime/access-guide.md`：三步接入、内置端点、网关约定、公开面与三条出口标准的复跑步骤。
- `samples/muse-host`：MUSE 技术栈样板宿主与 `接入记录.md`。

### 1.3 工程能力

- CI 九类任务：JDK 17/21 × 平台/虚拟 × MySQL/PostgreSQL 的六任务矩阵、慢测试、最新 Spring Boot 3.x、MUSE 样板。
- 基准三件套：内核开销、500 并发容量、不同会话长度的提交耗时，进 CI 门禁并归档 JSON。
- 公开面清单与守卫：门面三个接口、八个扩展点、25 个配置项、8 条 REST 路径、9 个一期条目类型。

## 2. 能力清单

| 领域 | 一期已交付 |
| --- | --- |
| 门面与受理 | `AgentClient` / `AgentSession` / `RunHandle`；`open`、`start`、`send`；幂等键、四种繁忙策略、会话队列上限 |
| 编排 | ReAct 循环；模型流式输出；工具调用与结果回传；预算、无进展与回合末检查 |
| 执行治理 | 每实例并发上限；会话执行权与过闸；租约续租；取消协议与收尾；自动接管、打断计数与重试上限；优雅停机 |
| 状态与上下文 | 只追加条目流；运行、条目、收件箱、台账、配置快照；分区装配、来源标记、裁剪；阻塞档与溢出档压缩 |
| 工具 | 注解声明与参数结构；调用者身份与幂等键；宿主权限策略；写工具默认拒绝、免确认需显式声明；台账先行的放行提交；超时、截断与配对结果 |
| 模型 | OpenAI 兼容适配器；九类错误；首字/空闲/总超时；有限重试、端点切换与熔断；渠道并发上限与限流等待；用量与成本 |
| 存储 | JDBC 适配；条件更新裁决执行权；提交内原子写入；表前缀；自动建表与版本检查；MySQL 8 承诺、PostgreSQL 实验性 |
| 对外接口 | 内置 REST 与 SSE；`Last-Event-ID` 断线续传；调用者解析扩展点；默认关闭；经真实 Spring Cloud Gateway 的流式端到端 |
| 可观测 | 遥测事件只含元数据；日志监听器；Micrometer 指标；事件丢弃计数 |
| 装配 | BOM、starter、全量配置绑定、数据源复用、优雅停机；MUSE 技术栈样板 |

## 3. 质量与验证

### 3.1 常规套件

- JDK 21.0.12 与 JDK 17.0.21.1 上 `mvn verify` 均 BUILD SUCCESS。
- 684 个测试、0 失败：内核 384、store-jdbc 182、model-openai 47、metrics 4、starter 20、web 47。
- JDK 17 跳过 3 个仅 JDK 21 的用例；JDK 21 跳过 2 个仅 JDK 17 的用例。
- store-jdbc 的 182 个测试在本机 MySQL 9.1 与 PostgreSQL 16.4 上真实运行、0 跳过。

### 3.2 慢测试与专项

- `-Pslow` 套件：内核 1 个、store-jdbc 2 个，全部通过；含真实杀进程接管。
- 随机交错：常规 15 轮与慢速 70 轮，断言条目等于提交重放、序号连续、工具调用成对、同一会话至多一个持有者。
- 故障注入：提交前/后断连、广播丢失、时钟跳变、连接池耗尽、旧持有者晚到、双实例抢占、杀进程。
- 端到端：真实 Tomcat + 真实 Spring Cloud Gateway，验证 SSE 逐段到达、不缓冲、断线续传、身份透传、网关不自动重试。
- 公开面：清单与对齐测试、各制品公开面扫描、配置项与设计第 17 章对照。
- MUSE 样板：5 个集成用例（外部配置、Druid/MyBatis-Plus 与表前缀、宿主事务独立、Sa-Token 身份、网关流式）。

### 3.3 基准参考值

以下为本机 JDK 21 的一次结果，只作参考；门禁只拦数量级退化。

| 基准 | 结果 |
| --- | --- |
| 内核开销 | 提交数 3（一问一答）/ 5（只读工具）/ 6（免确认写工具），耗时均远低于 500 ms 上限 |
| 容量 | 500 个运行同时在途；吞吐约 890 次/秒；p95 排队约 221 ms |
| 存储提交 | 会话 0/100/500 轮时 p95 约 74/28/28 µs；长会话 p50 增长受 10 倍门禁约束 |

## 4. 三条出口标准

### 4.1 双实例杀进程：接管续跑，不可重放写不重复执行

`KillProcessTakeoverTest` 用子进程真实杀掉持有者，另一个实例在租约过期后接管；不可重放的写调用以「待对账」结束，不再执行。两个用例通过。复跑命令见接入说明 4.1。

### 4.2 取消后立即重问：两次运行条目不交错

`AdmissionTest#shouldNotInterleaveWhenANewMessageIsSentRightAfterCancel` 在工具执行中取消第一次运行并立刻发第二条消息，断言第二次运行排队到第一次收尾之后，条目序列各自连续。用例通过。复跑命令见接入说明 4.2。

### 4.3 容量基准：单实例 500 个并发运行

`CapacityBenchmarkTest` 让 500 个运行同时停在假模型上，断言同时在途数为 500；吞吐与 p95 排队时延有数量级门禁，结果写入 `holdfast-core/target/benchmark-capacity.json`。用例通过。复跑命令见接入说明 4.3。

## 5. 公开面与接入

- 公开面清单：`holdfast-core/src/test/resources/holdfast/public-surface.txt`。
- 清单之外的公开类型由各制品 `PublicSurfaceTest` 守住；`PublicSurfaceAlignmentTest` 对照设计核对门面、扩展点、配置项、路径与条目类型。
- 接入三步：导入 `holdfast-bom` 与所需制品、写模型/智能体配置、加 `@AgentTool` 并注入 `AgentClient`。
- 内置端点默认关闭；开启后提供会话、消息、运行、取消与 SSE 事件流，基础路径可配，调用者由宿主解析。
- 完整说明见 `agent-runtime/access-guide.md`；MUSE 技术栈的接入阻力见 `samples/muse-host/接入记录.md`。

## 6. 复跑方式

```powershell
# 常规套件 + 双库
mvn -B verify "-Dholdfast.test.mysql.url=jdbc:mysql://127.0.0.1:3306/holdfast?useSSL=false&allowPublicKeyRetrieval=true" `
  -Dholdfast.test.mysql.user=holdfast -Dholdfast.test.mysql.password=holdfast `
  -Dholdfast.test.postgresql.url=jdbc:postgresql://127.0.0.1:5432/holdfast

# 慢测试套件
mvn -B verify -Pslow "-Dholdfast.test.mysql.url=jdbc:mysql://127.0.0.1:3306/holdfast?useSSL=false&allowPublicKeyRetrieval=true" `
  -Dholdfast.test.mysql.user=holdfast -Dholdfast.test.mysql.password=holdfast

# MUSE 样板（需要 Nacos 127.0.0.1:8848）
mvn -B -DskipTests install
mvn -B -f samples/muse-host/pom.xml verify `
  "-Dholdfast.test.mysql.url=jdbc:mysql://127.0.0.1:3306/holdfast?useSSL=false&allowPublicKeyRetrieval=true" `
  -Dholdfast.test.mysql.user=holdfast -Dholdfast.test.mysql.password=holdfast
```

JDK 17 与 21 都受支持；虚拟线程模式只在 21 上可用且需显式开启。

## 7. 已知边界与不承诺

- 一期只做 ReAct；Chained、DAG、技能、人工确认与挂起属二期，审批挂起目前没有实现，写工具未声明免确认时在派发阶段拒绝。
- 跨实例事件总线一期是进程内广播；Redis 发布订阅属二期。
- PostgreSQL 标为实验性；MySQL 8 是承诺存储。
- Spring Boot 4 不在承诺范围；已验证 3.2.5 与当前最新 3.x，JDK 17/21，虚拟线程仅 21。
- 0.x 不承诺兼容；1.0 起语义化版本，废弃公开接口至少保留两个次版本。
- 基准是门禁而非生产容量规划：存储基准跑内存适配器，容量与开销用假模型；门禁只拦数量级退化。
- MUSE 样板是测试宿主，固定 `muse_` 前缀与 `MUSE_SAMPLE` 分组，只应指向专用测试库与测试 Nacos。
- 网关端到端用独立进程与去掉 Spring MVC 的类路径，这是测试接缝；生产网关仍按真实部署独立运行。
- 真实 MUSE 宿主的接入由宿主团队按接入说明实施；样板提供的是可重复的参照实现。

## 8. 仓库状态与后续

- 34 张票全部完成；最近 6 个提交在本地 `main`，尚未推送：`79e9da5`、`e347bc4`、`8bbd3ce`、`1fabdb1`、`bf2de13`、`f6a84ef`。
- `README.md` 与 `docs/` 是用户自己的未提交内容，本次交付未改动。
- 后续建议：推送这 6 个提交；按二期范围推进人工确认与挂起、Chained/DAG、技能、Redis 事件总线与回放回归。

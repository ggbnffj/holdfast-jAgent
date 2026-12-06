







flowchart TB
    subgraph HOST["宿主后端（业务侧）"]
        direction TB
        H1["Spring Boot 宿主应用"]:::host
        H2[("DataSource<br/>连接池")]:::storage
        H3["模型配置<br/>base-url / api-key / model"]:::host
        H4["业务工具 Bean<br/>@AgentTool"]:::host
        H5["安全框架<br/>登录态 / 租户 / 调用者"]:::host
        H6["前端 / 调用方"]:::host
    end

    subgraph BOOT["装配（starter 规划，core/store 已实现）"]
        direction TB
        B1["1. 引入 holdfast-bom<br/>core + store-jdbc + model-openai + web + metrics"]:::planned
        B2["2. holdfast.* 配置<br/>智能体 / 预算 / 工具 / 队列"]:::planned
        B3["3. HoldfastAutoConfiguration<br/>创建 AgentClient（规划）"]:::planned
        B4["JdbcStores.create<br/>方言识别 + 模式校验"]:::impl
        B5["ModelPort 实现<br/>OpenAI 兼容流式（规划）"]:::planned
        B6["ToolCatalog.register<br/>注解扫描 / 参数 Schema"]:::impl
        B7["AgentClient<br/>Kernel 在 internal，当前无公开工厂"]:::impl
        N1["当前边界：外部宿主还不能直接 new Kernel<br/>公开装配入口 = ticket 23"]:::note
    end

    subgraph ENTRY["入口"]
        direction TB
        E1["直接调用<br/>AgentClient / AgentSession"]:::impl
        E2["POST /agent/sessions/{id}/messages<br/>（web，规划）"]:::planned
        E3["POST /agent/runs<br/>（web，规划）"]:::planned
        E4["GET /agent/runs/{id}/events<br/>SSE（web，规划）"]:::planned
        E5["POST /agent/runs/{id}/cancel<br/>（web，规划）"]:::planned
        E6["AgentSession.send /<br/>AgentClient.start"]:::impl
    end

    subgraph ADMIT["受理：Kernel.admit"]
        direction TB
        K1["4. 解析调用者<br/>requireCaller"]:::impl
        K2{"5. 受理权限<br/>requirePermitted"}:::decision
        K3{"6. 请求幂等键<br/>已存在？"}:::decision
        K4{"7. 繁忙策略<br/>REJECT / INTERJECT /<br/>FOLLOW_UP / ONLY_WHEN_BUSY"}:::decision
        K5["8. store.admitRun<br/>写入 QUEUED"]:::impl
        K6["9. 返回 RunHandle<br/>runId / queuePosition / duplicate"]:::impl
        K7["10. schedule(runId)"]:::impl
        K8["拒绝受理<br/>REJECTED"]:::failure
        K9["返回已有运行<br/>duplicate=true，不重复调度"]:::impl
        K10["插话 / 跟进 / 仅忙时<br/>写收件箱或排队"]:::impl
    end

    subgraph EXEC["执行器与获权"]
        direction TB
        X1["11. RunExecutor.execute"]:::impl
        X2{"12. 信号量<br/>tryAcquire？"}:::decision
        X3["13. holding.add + 线程模式<br/>平台线程 / 虚拟线程"]:::impl
        X4["14. RunAttempt.execute"]:::impl
        X5["15. store.acquire<br/>执行权 + 租约"]:::impl
        X6{"16. 复核运行<br/>仍在 QUEUED？"}:::decision
        X7["17. SessionState.load<br/>读一次条目"]:::impl
        X8["18. Holder<br/>唯一写入口"]:::impl
        X9["19. 开场 commit<br/>session.created / run.started /<br/>message.user / UpdateRun"]:::storage
        X10["20. RunStarted 事件"]:::success
        X11["无许可 / 复核失败<br/>保持 QUEUED"]:::state
        X12["接力 / 巡检 sweeper"]:::impl
    end

    subgraph LOOP["回合循环"]
        direction TB
        L1["21. 回合开始<br/>取消检查"]:::impl
        L2["22. 取走收件箱<br/>插话 / 跟进"]:::impl
        L3["23. 装配模型输入<br/>系统提示 + 条目投影 + 工具描述"]:::impl
        L4["24. ModelPort.stream<br/>流式调用模型"]:::impl
        L5{"25. 模型结果"}:::decision
        L6["TextDelta<br/>增量推送 + 进度缓冲"]:::impl
        L7["ToolCall<br/>收集调用"]:::impl
        L8["Completed<br/>最终回复 / 用量"]:::success
        L9["Error<br/>按类别处理"]:::failure
    end

    subgraph REPLY["最终回复分支"]
        direction TB
        R1["26. 写助手条目 + UpdateRun<br/>清进度 + 消费收件箱"]:::impl
        R2["27. 一次 commit"]:::storage
        R3["28. MessageCompleted 事件"]:::success
        R4["29. 进入收尾"]:::process
    end

    subgraph TOOL["工具调用分支"]
        direction TB
        T1["26. 写助手条目 + 全部 tool.call<br/>+ 台账 PENDING"]:::impl
        T2["27. 一次 commit"]:::storage
        T3["28. ToolStarted 事件"]:::impl
        T4["29. ToolCatalog.prepare<br/>注册 / 白名单 / 截断 / 参数 / 权限 / 确认"]:::impl
        T5{"30. 准备通过？"}:::decision
        T6{"31. 只读？"}:::decision
        T7["32. 放行 commit<br/>PENDING → DISPATCHING"]:::storage
        T8{"33. 过闸成功？"}:::decision
        T9["34. ToolExecutor.execute<br/>工具方法 + ToolContext"]:::impl
        T10["35. tool.result +<br/>FinishToolLedger"]:::impl
        T11["36. 一次 commit"]:::storage
        T12["37. ToolCompleted 事件"]:::success
        T13["38. 下一回合"]:::process
        T14["失败结果<br/>未注册 / 参数 / 权限 / 确认"]:::failure
        T15["停在安全点<br/>不执行"]:::failure
    end

    subgraph SETTLE["收尾"]
        direction TB
        S1["39. Run.beginFinishing"]:::impl
        S2["40. 终态 commit<br/>run.finished + UpdateRun + 清进度 +<br/>ReleaseExecutionRight"]:::storage
        S3["41. RunCompleted / RunFailed 事件"]:::success
        S4["42. signals.complete(outcome)"]:::success
        S5["43. releaseRun + relay"]:::impl
        S6["44. 宿主拿到 RunOutcome"]:::host
    end

    subgraph CANCEL["取消协议"]
        direction TB
        C1["cancel(runId, reason)"]:::host
        C2{"运行已终态？"}:::decision
        C3["写 cancel_requested_at<br/>条件更新，首次生效"]:::storage
        C4{"还在 QUEUED？"}:::decision
        C5["cancelQueued<br/>直接 CANCELLED"]:::failure
        C6["设置内存取消令牌"]:::impl
        C7["安全点<br/>回合 / 工具 / 提交后"]:::impl
        C8["收尾中 commit<br/>+ RunFinishing"]:::storage
        C9["中断在途工具<br/>+ 取消令牌"]:::impl
        C10["宽限等待<br/>默认 5 秒"]:::impl
        C11{"超时未退出？"}:::decision
        C12["记遗留<br/>台账保持 DISPATCHING"]:::failure
        C13["补齐 CANCELLED 工具结果"]:::impl
        C14["终态 commit + 释放执行权<br/>+ RunCancelled"]:::failure
        C15["归还许可 / 接力"]:::impl
    end

    subgraph STORE["存储：所有写入的唯一路径"]
        direction TB
        D1["Holder.commit(writes)"]:::storage
        D2["ExecutionStore.commit"]:::storage
        D3{"renew 令牌 + 续租"}:::decision
        D4["按顺序 apply(writes)<br/>AppendEntry / UpdateRun /<br/>AppendToolLedger / PermitToolLedger /<br/>ConsumeRunInputs / UpdateProgress /<br/>ReleaseExecutionRight"]:::impl
        D5[("数据库 commit")]:::success
        D6["rollback<br/>整批作废"]:::failure
        D7["Holder 再读 cancel_requested"]:::impl
        D8[("七张表<br/>session / run / entry / run_input /<br/>tool_call / config_version / schema_version")]:::storage
    end

    subgraph EVENTS["事件与输出"]
        direction TB
        V1["RunSignals.publish"]:::impl
        V2["AgentEventPublisher<br/>独立分发线程"]:::impl
        V3["每订阅者有界队列<br/>64 条，满则丢增量"]:::impl
        V4["持久事件日志"]:::storage
        V5["TextDelta 增量<br/>尽力而为"]:::impl
        V6["SSE / WebSocket<br/>（web，规划）"]:::planned
        V7["晚订阅者补发<br/>从条目 / 日志"]:::impl
    end

    subgraph TELEMETRY["遥测"]
        direction TB
        M1["RunTelemetry 接缝"]:::impl
        M2["LoggingRunTelemetry<br/>结构化日志"]:::impl
        M3["Micrometer<br/>（metrics，规划）"]:::planned
        M4["cancelAccepted / outputStopped /<br/>toolLeftBehind / cleanupCompleted"]:::impl
    end

    subgraph CONFIG["配置快照"]
        direction TB
        F1["AgentDefinition<br/>systemPrompt / mode / tools / budget"]:::impl
        F2["配置快照<br/>content hash"]:::storage
        F3["运行钉住 configHash"]:::impl
    end

    subgraph LEGEND["图例"]
        direction LR
        LG1["实线：已实现"]:::impl
        LG2["虚线：规划/骨架"]:::planned
        LG3["红色：拒绝/失败/取消"]:::failure
        LG4["绿色：成功/终态"]:::success
        LG5["紫色：存储/数据库"]:::storage
    end

    H1 --> B1 --> B2 --> B3
    H2 --> B4
    H3 --> B5
    H4 --> B6
    B3 -.-> B4
    B3 -.-> B5
    B3 -.-> B6
    B3 -.-> B7
    B4 --> B7
    B5 -.-> B7
    B6 --> B7
    B7 -.-> N1
    B7 --> E1
    H6 -.-> E2
    H6 -.-> E3
    H6 -.-> E4
    H6 -.-> E5
    H5 --> E2
    E1 --> E6
    E2 -.-> E6
    E3 -.-> E6
    E6 --> K1
    K1 --> K2
    K2 -->|"否 / 异常"| K8
    K2 -->|"是"| K3
    K3 -->|"是"| K9
    K3 -->|"否"| K4
    K4 -->|"REJECT"| K8
    K4 -->|"INTERJECT / FOLLOW_UP / ONLY_WHEN_BUSY"| K10
    K4 -->|"空闲 / 无运行"| K5
    K10 --> K6
    K5 --> K6
    K6 --> K7
    K6 --> E4
    K9 --> E4
    K7 --> X1
    X1 --> X2
    X2 -->|"否"| X11
    X2 -->|"是"| X3
    X3 --> X4
    X4 --> X5
    X5 --> X6
    X6 -->|"否"| X11
    X6 -->|"是"| X7
    X7 --> X8
    X8 --> X9
    X9 --> X10
    X10 --> L1
    X11 --> X12
    X12 --> X1
    L1 -->|"已取消"| C7
    L1 -->|"继续"| L2
    L2 --> L3
    L3 --> L4
    L4 --> L5
    L5 -->|"文本增量"| L6
    L5 -->|"工具调用"| L7
    L5 -->|"最终回复"| L8
    L5 -->|"模型失败"| L9
    L6 --> V5
    L7 --> T1
    L8 --> R1
    L9 --> S1
    R1 --> R2
    R2 --> R3
    R3 --> R4
    R4 --> S1
    R2 --> D1
    T1 --> T2
    T2 --> T3
    T3 --> T4
    T4 --> T5
    T5 -->|"否"| T14
    T5 -->|"是"| T6
    T6 -->|"只读"| T9
    T6 -->|"写"| T7
    T7 --> T8
    T8 -->|"否"| T15
    T8 -->|"是"| T9
    T9 --> T10
    T10 --> T11
    T11 --> T12
    T12 --> T13
    T13 --> L1
    T14 --> T10
    T15 --> S1
    T2 --> D1
    T11 --> D1
    F1 --> F2 --> F3
    F3 -.-> L3
    S1 --> S2
    S2 --> S3
    S3 --> S4
    S4 --> S5
    S5 --> S6
    S2 --> D1
    C1 --> C2
    C2 -->|"是"| C15
    C2 -->|"否"| C3
    C3 --> C4
    C4 -->|"是"| C5
    C4 -->|"否"| C6
    C5 --> C14
    C6 --> C7
    C7 --> C8
    C8 --> C9
    C9 --> C10
    C10 --> C11
    C11 -->|"是"| C12
    C11 -->|"否"| C13
    C12 --> C13
    C13 --> C14
    C14 --> C15
    C8 --> D1
    C14 --> D1
    E5 -.-> C1
    D1 --> D2
    D2 --> D3
    D3 -->|"0 行"| D6
    D3 -->|"1 行"| D4
    D4 --> D5
    D4 --> D8
    D5 --> D7
    D7 -->|"已取消"| C6
    X10 --> V1
    R3 --> V1
    T3 --> V1
    T12 --> V1
    S3 --> V1
    C8 --> V1
    C14 --> V1
    V1 --> V2
    V2 --> V3
    V3 --> V6
    V2 --> V4
    V4 --> V7
    V7 --> E4
    V5 --> V6
    C1 --> M4
    C8 --> M4
    C10 --> M4
    C14 --> M4
    M4 --> M1
    M1 --> M2
    M1 --> M3

    classDef host fill:#E8F0FE,stroke:#3B6FB6,color:#17365D,stroke-width:1.5px
    classDef impl fill:#DCE9F7,stroke:#2F5597,color:#17365D,stroke-width:2px
    classDef planned fill:#FAFAFA,stroke:#B0B0B0,color:#666666,stroke-dasharray:4 3
    classDef decision fill:#FFF4D6,stroke:#B8860B,color:#5C4400
    classDef state fill:#E6F4EA,stroke:#3C8C5A,color:#1E4620
    classDef failure fill:#FDECEA,stroke:#C0392B,color:#7B241C
    classDef success fill:#E6F4EA,stroke:#2E7D32,color:#1B5E20,stroke-width:2px
    classDef storage fill:#F3E8FF,stroke:#7E57C2,color:#311B92
    classDef note fill:#FFF8E1,stroke:#B8860B,color:#5C4400,stroke-dasharray:2 2
    classDef process fill:#F3F6FA,stroke:#7F8C9A,color:#2B2B2B













DDD 分层规范

每个限界上下文是一个独立的 Maven 工程，固定按下列六层组织，依赖**自上而下单向传递**：

```
starter（启动装配）
   └── application（应用层：controller / job / mq）
          └── domain（领域层：聚合 / 实体 / 值对象 / 领域服务 / 领域事件）
                 └── infra（基础设施层：mapper / PO / rpc / mq / cache）
                        └── common（通用层：配置 / 枚举 / 上下文 / 异常 / 工具）
```

| 分层 | 模块后缀 | 允许放什么 | 明确禁止 |
| --- | --- | --- | --- |
| 对外契约层 | `-api` | Feign 接口、请求/响应 DTO、错误码枚举，供其他上下文依赖 | 业务逻辑、SQL、领域实体外泄 |
| 应用层 | `-application` | Controller、定时任务 Handler、MQ Listener、入参校验、DTO ↔ 领域对象转换、用例编排、事务边界 | 领域规则、直接调用 Mapper、手写 SQL |
| 领域层 | `-domain` | 聚合根、实体、值对象、领域服务接口与实现、领域事件、仓储接口、领域常量 | Controller、Mapper、HTTP / MQ / 缓存等具体技术细节 |
| 基础设施层 | `-infra` | 仓储实现、MyBatis Mapper 与 PO、外部系统防腐层（rpc）、消息生产者、缓存客户端、框架配置 | 任何业务规则与校验 |
| 通用层 | `-common` | 全局配置、枚举、用户上下文、异常定义、工具类 | 领域逻辑、跨上下文耦合 |
| 装配层 | `-starter` | 启动类、自动装配、各层依赖聚合 | 任何业务代码 |

**分层判据（一句话）**：业务规则只能写在 `domain`；`application` 只做「接收 → 校验 → 转换 → 编排 → 提交事务」；`infra` 只做「把领域诉求翻译成对 MySQL / Redis / RabbitMQ / 远程服务的调用」。

- 注释必须充分：每个类、接口、公开方法都要有说明其职责与约束的注释。
- 注释一律使用纯文本：禁止在注释中使用任何 Markdown 标记（星号加粗、反引号、井号标题等）与 HTML 标签。
- Java 代码必须符合阿里巴巴 Java 开发手册（嵩山版）强制条款：命名规约、常量定义、集合初始化指定容量、事务与并发规约等。
- 借鉴外部参考工程时只允许吸收结构与模式；产物中不得出现参考工程的路径、包名、标识、作者署名与原文表述，代码、注释、配置一律以本项目名义原创撰写。


交付流程

```
领域建模（上下文 / 聚合 / 不变量）
   → 契约先行（-api：Feign + DTO）
   → 领域实现（-domain：实体 + 领域服务 + 仓储接口）
   → 基础设施（-infra：仓储实现 + Mapper + rpc）
   → 应用编排（-application：Controller / Job / MQ + 事务）
   → 装配启动（-starter）
```

每一步的产物都必须落在对应分层模块内；跨层图省事的写法视为架构违规，需回退重写。

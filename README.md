# holdfast

**可嵌入业务服务的智能体运行内核**

[![CI](https://github.com/ggbnffj/holdfast-jAgent/actions/workflows/ci.yml/badge.svg)](https://github.com/ggbnffj/holdfast-jAgent/actions/workflows/ci.yml)
[![Java](https://img.shields.io/badge/Java-17%2B-blue)](https://openjdk.org/)
[![Spring Boot](https://img.shields.io/badge/Spring%20Boot-3.2%2B-brightgreen)](https://spring.io/projects/spring-boot)
[![Maven](https://img.shields.io/badge/Maven-3.9%2B-orange)](https://maven.apache.org/)
[![Version](https://img.shields.io/badge/version-0.1.0--SNAPSHOT-lightgrey)](https://github.com/ggbnffj/holdfast-jAgent)

holdfast 是一个用 Java 编写的、可嵌入业务服务的智能体运行内核。业务代码声明目标、工具、权限与验收标准；
holdfast 负责执行过程：ReAct 循环、上下文装配、条目落库、执行权、取消、接管、工具台账与模型治理。

它采用端口与适配器结构：一个纯 Java 内核，每类外部依赖单独成一个适配器制品。宿主引入 BOM、写配置、
在业务方法上加工具注解、注入 `AgentClient`，三步即可使用；不需要自己拼装内核部件。

- 当前版本：`0.1.0-SNAPSHOT`，一期「可恢复的最小闭环」与二期「编排层与生产闭环」已完成，二期 30 张票全部交付。
- 1.0 发布判定、候选指纹、复跑矩阵、G1–G5 证据索引与未决风险见 [`agent-runtime/release-gate-1.0.md`](agent-runtime/release-gate-1.0.md)；
  当前结论为 **No-Go**（仅因真实业务宿主预发 T8b 未跑），真正发版另行审批。
- 整体设计见 [`agent-runtime/design.md`](agent-runtime/design.md)，术语见 [`agent-runtime/CONTEXT.md`](agent-runtime/CONTEXT.md)。
- 接入步骤、一期三条与二期四条出口标准的复跑命令见 [`agent-runtime/access-guide.md`](agent-runtime/access-guide.md)；
  二期四条出口标准、证据与已知限制见 [`agent-runtime/phase-2-exit-acceptance.md`](agent-runtime/phase-2-exit-acceptance.md)。

## 目录

- [特性](#特性)
- [架构](#架构)
- [快速开始](#快速开始)
- [配置](#配置)
- [内置端点](#内置端点)
- [配额终态补结与人工处置](#配额终态补结与人工处置)
- [构建与测试](#构建与测试)
- [示例](#示例)
- [兼容性](#兼容性)
- [项目结构](#项目结构)
- [文档](#文档)
- [贡献](#贡献)
- [开发规范](#开发规范)
- [范围与边界](#范围与边界)
- [许可证](#许可证)

## 特性

- **可恢复**：条目只追加，执行权随执行存储过闸，租约过期后自动接管；被打断次数有上限，不可重放的写调用不重复执行。
- **可取消**：协作取消在安全点停止派发与输出，在途工具有宽限时间，迟到的结果丢弃；取消后立即重问不会与旧运行交错。
- **有治理**：轮次、工具次数、token 与墙钟预算；无进展判定；阻塞与溢出两档压缩；工具风险分级、台账先行与放行；
  受理幂等与四种繁忙策略；配额在受理写库前原子预占、写库后绑定 runId，失败即释放，过期临时预占按持久关联核对后回收，
  已受理但绑定未确认的运行由恢复巡检补绑后才调度，无法绑定且确未执行时安全收口；终态提交后结算未确认时由恢复巡检
  按运行事实补结一次，缺失用量保留待核对；渠道并发上限、限流等待、
  端点切换与熔断；同渠道多凭据故障切换（可选，默认关闭）。
- **可观测**：运行事件流与 SSE；遥测只记元数据；Micrometer 指标；断线续传；回放报告与一键回放幂等键
  由 `ReplayReportStore` 持久化，跨实例可读。
- **可测试**：脚本化假模型、可编排假工具与虚拟时钟；端口契约在内存、MySQL 与 PostgreSQL 上跑同一套；
  故障注入、随机交错与真实网关端到端测试。
- **写路径安全**：运行可进入 `WAITING`，写与敏感工具经人工确认后只执行一次；拒绝、超时、重复审批、取消与接管都不会重复副作用；
  结果未知的写调用可人工对账，并由后继运行收口。
- **失败可回放**：运行尝试与工具结果可录制；支持全量、半量、只读实跑三种回放，一键回放入口、报告与候选配置对比（SDK）；
  报告按渠道区分历史还原、显式候选与未知字段，并列出旧快照缺字段等限制；半量回放与只读实跑需要实时调用模型时按钉住值还原
  或使用宿主显式指定的候选渠道配置，无法判定时预检拒绝；回放使用隔离临时会话，写工具永不真实执行。
- **可编排**：Chained 阶段状态机与结构化门槛；DAG 薄调度层、只读分支并行、写节点串行与审批、节点检查点；
  已完成阶段或节点在恢复后不重复执行；DAG 节点预算默认关闭，显式开启后只收紧 Run 剩余预算并在共享账本上并发预占。
- **可路由与扩展**：`RequestRouter` 场景路由、`ConfigVersion` 与 A/B 稳定哈希；技能按宿主置备渐进披露、按需加载与 LRU 卸载；
  ReAct 回合内只读工具同批并行。
- **可运营**：配额按作用域预占、结算与释放（存储故障默认拒绝）；等待绑定的运行不参与调度、巡检与接管，恢复巡检按持久关联补绑；
  终态补结只调整原作用域与原周期，不误退活跃运行；Redis 只做跨实例 SSE 唤醒；
  链路追踪、可选遥测 sink 与大对象转存。
- **可嵌入**：Spring Boot 3.2+ starter、BOM 与公开面清单；内置端点默认关闭，基础路径可配，调用者解析可替换。

## 工程化稳定


- **取消与恢复**：holdfast 里取消不是把一个布尔量置真，而是一条协议，分三个时刻落事实：取消受理、停止输出、后台清理。受理时在运行行上写一条条件更新，同时给内存令牌置位；令牌让本实例的循环、模型流和工具尽快停手，运行行上的标志保证跨实例取消最晚在下一次提交被发现。真正写不写得进去，靠的是执行权：租约、心跳和"提交第一句带令牌条件的更新"。旧持有者哪怕醒来，提交也会整批回滚，所以同一会话永远只有一个写者。租约过期后新实例用同一条条件更新抢占，从条目和台账重建：只读和声明可重跑的调用重新执行，写且不可重放的直接停下待对账，不赌。优雅停机不一样，它把运行写回排队，不写终态，也不计被打断。

- **上下文与状态**：条目是事实，模型输入只是投影。实际发生的事都追加成条目，只追加、不修改，顺序号连续，能当续传游标。每个回合，装配器从最近摘要的保留边界起，把条目投影成模型输入：系统指令和人设放系统提示词，业务快照、摘要、近期条目放对话消息，工具调用与结果按调用标识配对，绝不拆开。快满了就压缩，切点只落在用户或助手消息上，生成摘要条目，原文不删。接管时，新持有者不读旧进程的聊天记录，而是读条目、台账和配置快照，把半截回答补成中止条目，再决定哪些工具调用可以重来。生成中文本、配置快照、运行尝试记录各管一件事，谁也不替代条目。

- **高并发**：靠三道闸把“等多久”和“占多少”分开。受理层先做幂等、再看繁忙策略和每会话 8 个的排队上限，收不下就直接回 429 或 409。收下的运行写进数据库排队，实例层只有一个 500 许可的信号量，取不到许可就老实待在库里，由上一个运行结束时接力、或者每秒巡检兜底。外部依赖再各有一道闸：模型渠道有并发上限和 64 个位置的有界等待，工具 30 秒超时，遥测和 SSE 都是有界队列，满了丢增量、保留持久事件。所以过载时系统会明确变慢或明确拒绝，而不是无限堆线程和内存。

- **生产稳定性**：holdfast 把证据分成几层：事件流告诉我客户端当时看到了什么，条目告诉我会话事实是什么，台账告诉我写调用有没有副作用风险，运行尝试记录和配置快照告诉我那一次模型调用为什么失败、当时是哪一版配置。要复现，就用回放：全量回放验证内核逻辑有没有变，半回放验证换模型或改提示词，只读实跑验证端到端效果，写工具在回放里永远不执行。修完之后，靠场景表、不变量表、故障注入、随机交错和基准门禁证明没有退化。遥测只记低基数元数据，不进模型输入；工程问题用证据链修，模型回答好不好进入评测和训练，不混在一起。

- **复杂编排**：ReAct、Chained、DAG 三种模式都已可执行。Chained 用阶段状态机固定阶段顺序，阶段门槛用结构化 JSON 决定停留、前进、跳过或退出；DAG 用依赖图调度 `TOOL`、`MODEL`、`RULE` 节点，只读分支并行、写节点串行且等待审批。阶段与节点进度都写条目，检查点可从条目重建；取消、接管、挂起恢复和写节点最多一次由同一套治理原语保证。请求级执行计划在受理时编译、钉住并持久化。


## 架构

```mermaid
flowchart LR
    HOST["宿主业务<br/>目标 · 工具 · 权限 · 验收"] --> FACADE["门面<br/>AgentClient / AgentSession / RunHandle"]
    FACADE --> KERNEL["内核<br/>编排 · 上下文 · 状态 · 治理"]
    KERNEL --> PORTS["端口<br/>模型 · 执行存储 · 事件广播 · 遥测 · 密钥 · JSON"]
    PORTS --> ADAPTERS["适配器<br/>OpenAI 兼容 · JDBC · Redis · Micrometer · Jackson"]
    STARTER["spring-boot-starter<br/>自动装配"] --> KERNEL
    HOST --> STARTER
```

### 制品结构

依赖只朝一个方向：宿主引入 BOM 与它需要的制品；starter、web 与各适配器只依赖 core；适配器彼此不依赖；
core 不依赖任何适配器。

| 制品 | 放什么 | 明确禁止 |
| --- | --- | --- |
| `holdfast-core` | 运行循环、编排、上下文装配、条目与状态、执行治理、全部端口接口、内存适配器 | 依赖 JDK 与日志门面以外的任何库；出现 Spring、JSON 库、JDBC、HTTP 客户端等具体技术 |
| `holdfast-spring-boot-starter` | 自动装配、配置绑定、工具 Bean 扫描、生命周期、执行器装配、JSON 端口适配 | 执行逻辑与治理规则 |
| `holdfast-store-jdbc` | 执行存储的 JDBC 适配：会话、运行、条目、收件箱、台账、配置快照与执行权；同时提供配额存储、大对象存储与遥测 sink 的 JDBC 实现 | 把过闸与同一次提交里的写入拆进两个事务；依赖数据库的 JSON 类型 |
| `holdfast-store-redis` | 事件广播的 Redis 适配：只广播会话标识与顺序号，订阅方唤醒本实例的 SSE 连接 | 保存条目或消息；把 Redis 当事实源；引用内核内部类型 |
| `holdfast-model-openai` | OpenAI 兼容协议的流式适配，含渠道限流、重试与端点切换 | 引入第三方 HTTP 或 JSON 库；把供应商错误原样透传而不归入错误类别 |
| `holdfast-web` | 内置 REST 与 SSE 端点，默认关闭；只做 Servlet 栈 | 执行逻辑；跳过门面另开一条进入内核的路径 |
| `holdfast-metrics` | 把遥测接到 Micrometer | 记录条目正文等非元数据 |
| `holdfast-bom` | 统一版本号 | 任何代码 |

没有引入存储适配器时内核拒绝启动，并说明该引哪个依赖、配哪一项。内存适配器只在测试类路径上使用。
`holdfast-store-redis` 只实现事件广播端口，数据库仍是唯一事实源；不引它时 SSE 退回轮询兜底。

### 内核内部

core 内部按包分层，依赖只能自上而下：

```
门面（AgentClient、AgentSession、RunHandle）
   └── runtime（运行句柄、事件发布、线程与生命周期）
         └── orchestration（编排策略：ReAct、Chained、DAG）
                ├── context（分区装配、预算、压缩）
                └── governance（取消协议、执行权、检查点、审批门）
                       └── state（条目、运行状态、进度重建）
                              └── port（全部端口接口与内存适配器）
```

- context 与 governance 都依赖 state，也都直接使用 port；port 不知道上面有谁在用它。
- governance 被所有编排策略调用，自己不依赖任何一种编排。取消、执行权、恢复、人工确认只写一份。
- 内核内部的部件是内部接缝，仅供内核自己的测试替换端口，不对外承诺。

### 公开面与端口

- 公开面是一张清单：门面接口、扩展点接口、配置属性、端点路径、条目类型。清单之外的类一律放进内部包，用边界测试守住。
- 清单在 `holdfast-core/src/test/resources/holdfast/public-surface.txt`；门面三个接口是 `AgentClient`、`AgentSession`、`RunHandle`。
- 宿主只依赖门面，不接触内部部件；替换行为靠实现扩展点，不靠拼装内核部件。
- 所有外部依赖经端口注入：模型、执行存储、时钟、遥测、密钥、JSON；事件分发在进程内，跨实例唤醒可选 `EventBroadcast` 端口（Redis 适配器）。
- 每个端口至少有两个适配器，其中一个是内存或假实现，所以内核行为可以不连外部系统做单测。
- 执行权没有独立端口。过闸必须和条目写入在同一个事务里，所以执行权随执行存储一起实现。
- 调用者身份随运行显式携带，不从线程上下文取；权限由宿主经权限策略扩展点裁定。

## 快速开始

### 环境

- JDK 17 或 21，Maven 3.9+。
- MySQL 8（承诺支持）或 PostgreSQL（实验性）；内置端点只做 Servlet 栈。
- 可选：Nacos 2.x（MUSE 样板使用）、Redis 2.x（跨实例 SSE 唤醒）、Micrometer 后端、Spring Cloud Gateway。

### 依赖

`0.1.0-SNAPSHOT` 尚未发布到远程仓库，先在仓库根安装到本地仓库：

```bash
mvn -DskipTests install
```

宿主已有 Spring Boot 3.2+ 的依赖管理时，导入 holdfast BOM 并只引需要的制品：

```xml
<dependencyManagement>
    <dependencies>
        <dependency>
            <groupId>io.github.ggbnffj</groupId>
            <artifactId>holdfast-bom</artifactId>
            <version>0.1.0-SNAPSHOT</version>
            <type>pom</type>
            <scope>import</scope>
        </dependency>
    </dependencies>
</dependencyManagement>

<dependencies>
    <dependency>
        <groupId>io.github.ggbnffj</groupId>
        <artifactId>holdfast-spring-boot-starter</artifactId>
    </dependency>
    <dependency>
        <groupId>io.github.ggbnffj</groupId>
        <artifactId>holdfast-store-jdbc</artifactId>
    </dependency>
    <dependency>
        <groupId>io.github.ggbnffj</groupId>
        <artifactId>holdfast-model-openai</artifactId>
    </dependency>
    <!-- 可选：内置 REST/SSE 端点 -->
    <dependency>
        <groupId>io.github.ggbnffj</groupId>
        <artifactId>holdfast-web</artifactId>
    </dependency>
    <!-- 可选：Redis 跨实例 SSE 唤醒 -->
    <dependency>
        <groupId>io.github.ggbnffj</groupId>
        <artifactId>holdfast-store-redis</artifactId>
    </dependency>
</dependencies>
```

### 配置

宿主提供数据源，至少配一个模型渠道与一个智能体；配置前缀为 `holdfast`。

```yaml
spring:
  datasource:
    url: jdbc:mysql://127.0.0.1:3306/app?useSSL=false
    username: app
    password: ${DB_PASSWORD}

holdfast:
  tables-prefix: app
  store:
    auto-upgrade: true
  web:
    enabled: true
    base-path: /agent
  models:
    default:
      provider: openai-compatible
      base-url: https://api.example.com/v1
      api-key: ${MODEL_API_KEY}
      model: example-model
      context-window: 16000
  agents:
    assistant:
      system-prompt: 你是业务助理。
      model: default
      mode: react
      tools: searchDocs
      budget:
        max-turns: 8
        max-tool-calls: 20
        max-tokens: 40000
        max-wall-clock: 5m
```

密钥建议经环境变量、配置中心或 `CredentialProvider` 扩展点提供。全部配置键（一期与二期）见公开面清单，默认值与绑定行为由 starter 的配置测试守住。

模型渠道还可选配三项生成参数：`reasoning-effort` 去首尾空白、转小写后只接受 `none`、`low`、`high`、`max`，
`temperature` 取 0 到 2 之间的有限值，`max-output-tokens` 取正整数。未配置时请求体不出现 `reasoning_effort`、
`temperature`、`max_tokens`，与旧行为等价；显式配置 0 温度仍会发送。非法值在构造渠道配置或启动时失败，不会发出请求。

模型输入按字符计、生成上限按 token 计，二者不互换。单条工具结果进入模型输入时，输入预算不超过 32,000 字符取 4,000 字符上限；
更大时取输入预算的八分之一向下取整且至多 32,000 字符，保留头尾与截断标识，只裁剪模型输入投影，不改写条目或拆散工具调用与结果；
整体输入预算仍优先。

同渠道多凭据故障切换默认关闭。需要时在渠道下配置主密钥 `api-key`、备用密钥列表 `api-keys` 并显式打开 `credential-failover`：

```yaml
holdfast:
  models:
    default:
      base-url: https://api.example.com/v1
      api-key: ${MODEL_API_KEY}
      api-keys:
        - ${MODEL_API_KEY_BACKUP}
      credential-failover: true
      model: example-model
```

开启后，首个增量之前遇到鉴权失败或限流会切换到下一个未尝试的健康凭据，密钥失败后冷却、到期恢复；服务不可用、
连接失败与超时仍换端点，不切换凭据；首个增量之后不切换、不拼接，取消后不再发起新尝试。同一逻辑调用的端点切换、
限流重试与凭据切换共享重试上限（`max-endpoint-switches + max-rate-limit-retries`），并共享渠道并发许可与总时限。
单凭据或未开启时行为与既有路径一致；日志、遥测与异常只出现密钥指纹后几位，不出现密钥本身。

运行在受理时钉住当时的有效配置。新格式的配置快照带格式版本，除定义、技能与工具结构哈希、编排信息外，还按定义实际引用的渠道
（默认渠道、路由所选版本、请求级计划、链式阶段与 DAG 模型节点）记录实际模型标识、三项生成参数及各自的省略状态、输入预算与投影
策略版本。等价配置得到同一内容哈希，任一项行为字段变化都会得到不同哈希，省略与具体值（如 0 温度）可区分；凭据、授权头与端点
地址不进入快照、哈希材料、日志或报告，轮换凭据不改哈希。跨实例接管、继续执行与需要实时调用的回放按快照里的值还原模型与输入
投影；原渠道已不可用、工具结构或投影策略不兼容时，在发起外部调用前以恢复失败明确停止，不改用接管实例的当前默认值。旧格式快照
保持原哈希可读，缺失的渠道字段标为未知，不用当前默认值冒充。

### 定义工具

在业务方法上加 `@AgentTool`，参数用 `@ToolParam` 描述。只读工具默认免确认、可重放；写工具默认需要人工确认，
运行会进入 `WAITING`，审批通过后只执行一次；显式声明免确认的写工具按台账规则直接执行。

```java
@Component
public class DocTools {

    private final DocRepository docs;

    public DocTools(DocRepository docs) {
        this.docs = docs;
    }

    @AgentTool(name = "searchDocs", description = "按关键词检索文档")
    public String searchDocs(@ToolParam("关键词") String keyword) {
        return docs.search(keyword);
    }
}
```

### 调用内核

注入 `AgentClient`，打开会话并发送消息；`send` 立即返回运行句柄，不等待执行权。

```java
AgentSession session = client.open(SessionSpec.of("assistant", callerRef));
RunHandle handle = session.send(Message.of("帮我查一下退款规则"));
handle.events().subscribe(event -> { /* 转发到自己的推送通道 */ });
RunOutcome outcome = handle.outcome().toCompletableFuture().join();
```

没有会话的同步能力或批处理使用一次性运行：

```java
RunHandle handle = client.start(RunSpec.builder()
        .agent("assistant")
        .caller(callerRef)
        .input("总结这份文档")
        .build());
```

用户输入在运行获得执行权之后才落成条目，客户端要自己回显刚发出的消息。`cancel(reason)` 发起协作取消；
`outcome()` 在运行进入终态时完成。

## 配置

| 前缀 | 作用 |
| --- | --- |
| `holdfast.models` | 模型渠道：协议、地址、密钥、模型名、上下文窗口、并发与端点 |
| `holdfast.models.*.reasoning-effort`、`temperature`、`max-output-tokens` | 渠道可选生成参数：思考强度、采样温度与最大输出；未配置时请求体不出现对应字段 |
| `holdfast.agents` | 智能体：提示词、模型、工具白名单、编排（ReAct/Chained/DAG）、预算、繁忙策略 |
| `holdfast.executor.*` | 线程模式与每实例并发运行上限 |
| `holdfast.session.*` | 每会话排队上限与默认繁忙策略 |
| `holdfast.lease.*` | 执行权租约与续租周期 |
| `holdfast.recovery.*` | 自动接管开关、巡检周期与重试上限 |
| `holdfast.cancel.*` | 取消后等待在途工具退出的宽限时间 |
| `holdfast.progress.*` | 生成中文本的落库间隔 |
| `holdfast.model.*` | 模型首字、空闲与总超时 |
| `holdfast.tools.*` | 工具超时、结果落库上限与并行只读工具上限（默认 4） |
| `holdfast.approval.*` | 审批超时（默认 5 分钟）与超时后的默认策略（默认拒绝并继续） |
| `holdfast.replay.*` | 回放材料保留期（默认 30 天） |
| `holdfast.dag.*` | DAG 只读节点并行度（默认 4）与节点预算开关（默认关闭；开启后节点预算只收紧 Run 剩余） |
| `holdfast.quota.*` | 配额周期、默认限额、估算 token、保留期、fail-open 与临时预占有效期 T（默认 120 秒）、过期扫描间隔 S（默认 30 秒）；默认关闭，存储故障默认拒绝；受理写库前预占，写库后绑定，等待绑定不调度，已受理未绑定按持久关联补绑，终态提交后按运行事实补结 |
| `holdfast.redis.*` | Redis 唤醒地址、密钥、超时、重连与频道；默认关闭，频道默认 `holdfast:entries` |
| `holdfast.tracing.*` | 链路追踪开关，默认开启 |
| `holdfast.sink.*` | 遥测 sink 开关与保留期；默认关闭，保留 7 天 |
| `holdfast.blob.*` | 大对象转存开关与阈值；默认启用，阈值缺省沿用工具结果内联上限 |
| `holdfast.skills.*` | 技能来源（`classpath:`/`file:`/裸路径）、必载、白名单与只允许显式加载 |
| `holdfast.store.*` | 连接池大小与表结构自动升级 |
| `holdfast.events.*` | SSE 轮询兜底间隔 |
| `holdfast.web.*` | 内置端点开关与基础路径 |
| `holdfast.telemetry.*` | 遥测开关 |
| `holdfast.tables-prefix` | 内核表前缀 |

完整清单与默认值见 [`agent-runtime/access-guide.md`](agent-runtime/access-guide.md) 与
[`public-surface.txt`](holdfast-core/src/test/resources/holdfast/public-surface.txt)。

## 内置端点

默认关闭；`holdfast.web.enabled=true` 后按 `holdfast.web.base-path`（默认 `/agent`）注册。共 15 条：一期 8 条，二期新增输入、审批、对账与回放 7 条。

| 方法 | 路径 | 作用 |
| --- | --- | --- |
| `POST` | `/agent/sessions` | 创建会话 |
| `GET` | `/agent/sessions/{id}` | 查看会话 |
| `GET` | `/agent/sessions/{id}/entries` | 增量读取条目 |
| `POST` | `/agent/sessions/{id}/messages` | 发送消息，支持幂等键与繁忙策略 |
| `POST` | `/agent/runs` | 发起一次性运行 |
| `GET` | `/agent/runs/{runId}` | 查看运行 |
| `POST` | `/agent/runs/{runId}/cancel` | 取消运行 |
| `GET` | `/agent/runs/{runId}/events` | SSE 事件流，支持 `Last-Event-ID` 续传 |
| `POST` | `/agent/runs/{runId}/input` | 向挂起的运行投递输入 |
| `GET` | `/agent/approvals` | 按 `scopeRef` 分页查询待确认审批 |
| `POST` | `/agent/approvals/decide` | 裁决审批 |
| `GET` | `/agent/reconciliations` | 按 `scopeRef` 分页查询待对账调用 |
| `POST` | `/agent/runs/{runId}/reconcile` | 对账并生成后继运行 |
| `POST` | `/agent/runs/{runId}/replay` | 一键回放 |
| `GET` | `/agent/runs/{runId}/replay-report` | 下载回放报告 |

调用者由 `CallerResolver` 扩展点解析；默认取 Servlet 请求主体，宿主可替换为 Sa-Token 等登录态。
管理类列表（审批、对账）必须带 `scopeRef`，审批人权限由审批策略或宿主安全框架裁定；宿主也可以像 MUSE 样板那样
在自己的审批入口校验登录态与角色，再委托 `OperationsClient`。候选配置对比不占 HTTP 路径，走 `OperationsClient.compareRuns`（SDK）。
网关前置时让 SSE 路由关闭缓冲，网关超时大于内核模型超时，并按 `StripPrefix=1` 剥离一级路径。

## 配额终态补结与人工处置

运行进入终态时先写运行事实，再按实际用量结算配额。若进程在终态提交后或结算应答前退出，恢复巡检会按已经绑定到运行标识、
仍未结算的配额凭据核对运行事实：终态已绑定运行按实际用量结算一次，终态未绑定且从未执行的运行按释放语义退还一次；
排队、运行中、审批等待的运行不按临时 TTL 或历史保留期回收。补结与退还都按凭据保存的原作用域与原周期调整，不重跑模型和工具；
多实例并发扫描或重复扫描由存储侧的条件变更保证至多生效一次。

需要人工处置的情形与做法：

- 扫描日志只记低基数信号（例如找不到对应运行、已执行回合但用量缺失、结算或读取持续失败），不打印正文、凭据或运行标识。
  出现这些信号时，先恢复执行存储与配额存储，再核对 `${prefix}_run` 的终态、回合数与 token 用量，以及
  `${prefix}_quota_lease`、`${prefix}_quota_usage` 里同一作用域与周期的记录。
- 缺失用量（已执行回合但物化用量为零）不会擅自记零，凭据与用量行会保留待核对；确认实际用量后，用配额存储的
  `settle` 或 `release` 对原凭据人工补记一次，不要按时间批量删除凭据或改写用量行。
- 证据矛盾或长期失败的条目不会阻塞其他租户；修复后下一轮巡检会重试并清掉待核对状态。历史保留期清理只删除没有未结算凭据的
  旧用量行，不会删除仍待处理的凭据与用量事实。

## 构建与测试

```bash
# 常规套件（含内核、适配器、starter、web 与基准）
mvn -B verify

# 连接真实数据库时传入地址；另一套数据库用例按未配置跳过
mvn -B verify \
  -Dholdfast.test.mysql.url='jdbc:mysql://127.0.0.1:3306/holdfast?useSSL=false&allowPublicKeyRetrieval=true' \
  -Dholdfast.test.mysql.user=holdfast \
  -Dholdfast.test.mysql.password=holdfast \
  -Dholdfast.test.postgresql.url='jdbc:postgresql://127.0.0.1:5432/holdfast'

# 慢测试套件（杀进程接管等）
mvn -B verify -Pslow \
  -Dholdfast.test.mysql.url='jdbc:mysql://127.0.0.1:3306/holdfast?useSSL=false&allowPublicKeyRetrieval=true' \
  -Dholdfast.test.mysql.user=holdfast \
  -Dholdfast.test.mysql.password=holdfast

# MUSE 技术栈样板（需要 Nacos 2.x 与 MySQL）
mvn -B -DskipTests install
mvn -B -f samples/muse-host/pom.xml verify \
  -Dholdfast.test.mysql.url='jdbc:mysql://127.0.0.1:3306/holdfast?useSSL=false&allowPublicKeyRetrieval=true' \
  -Dholdfast.test.mysql.user=holdfast \
  -Dholdfast.test.mysql.password=holdfast
```

测试分层：

| 层 | 内容 |
| --- | --- |
| 内核单测 | ReAct、Chained 与 DAG 编排、装配、预算、压缩、工具治理、审批、回放、路由、技能与配额；脚本化假模型、假工具与虚拟时钟 |
| 适配器契约 | 同一套存储契约跑在内存、MySQL 与 PostgreSQL 上；模型、JSON、Redis 广播与遥测适配器 |
| 故障注入 | 提交前/后断连、广播丢失、时钟跳变、连接池耗尽、旧持有者晚到、双实例抢占、杀进程 |
| 随机交错 | 随机受理、取消、时延与故障；断言条目等于提交重放、序号连续、工具调用成对、单持有者 |
| 端到端 | 真实 Web 层与真实 Spring Cloud Gateway；SSE 逐段到达、断线续传、身份透传 |
| 二期回归 | 审批、回放、Chained/DAG、路由、技能、配额与 Redis 唤醒；回归慢套件 11 个用例 |
| 基准 | 内核开销、500 并发容量、存储提交耗时；只拦数量级退化，结果归档为 JSON |

当前最终验证：JDK 21 双库与 JDK 17 全量均 `BUILD SUCCESS`；core 683、store-jdbc 280、model-openai 47、
metrics 6、starter 39、store-redis 10、web 70，全部 0 失败；core 慢测试 13、store-jdbc 接管慢测试 4；
MUSE 样板 14 个用例（二期；1.0 ticket 12 扩为 16 个，见验收表）。日志在 `.scratch/final-review2-verify-jdk21.log`、`final-review2-verify-jdk17.log`、
`final-review2-slow-jdk21.log`、`final-review2-muse.log`。
慢测试与二期回归套件用 `-Pslow` 单独运行。基准结果写入 `holdfast-core/target/benchmark-*.json`。

## 示例

[`samples/muse-host`](samples/muse-host) 是一个独立的 Maven 工程，复刻试行宿主 MUSE 的技术栈：
Spring Boot 3.2.5、Spring Cloud Alibaba + Nacos、Druid + MyBatis-Plus、Sa-Token 与 Spring Cloud Gateway。
它经本地仓库依赖 holdfast，验证外部配置、表前缀、受理提交时机、调用者解析与经网关的流式输出。
样板当前有 16 个集成用例，覆盖 Nacos 配置、Druid/MyBatis-Plus 表前缀、宿主事务隔离、网关 SSE 不缓冲、
内核先于网关超时、读 → 审批 → 写一次 → 审计 → 回放、DAG 写节点审批与恢复不重跑、宿主审批入口
`/approval/decide`（匿名 401、无审批角色 403）、拒绝与超时、等待审批时取消、失败回放、跨作用域零读写，
以及经网关带 `Last-Event-ID` 重连后的持久序号续传。
接入阻力汇总在 [`接入记录.md`](samples/muse-host/接入记录.md)。样板只用于测试，不进入发布制品。
1.0 的 T8a 证据与 T8b 真实业务宿主预发交接表见
[`agent-runtime/muse-and-staging-acceptance.md`](agent-runtime/muse-and-staging-acceptance.md)；
T8b 未跑时结论为 No-Go，样板通过不代替真实宿主预发。

## 兼容性

| 项 | 范围 |
| --- | --- |
| JDK | 17 与 21；虚拟线程模式只在 21 上可用，且必须显式开启 |
| Spring Boot | 3.2.5 到当前最新 3.x；Spring Boot 4 不在承诺范围内 |
| 存储 | MySQL 8 承诺支持；PostgreSQL 按实验性跑同一套契约测试 |
| 事件广播 | Redis 可选，只做跨实例 SSE 唤醒；不引适配器时退回轮询兜底 |
| Web | 内置端点只做 Servlet 栈；网关按独立服务部署 |
| API 稳定性 | 0.x 不承诺兼容；1.0 起语义化版本，废弃的公开接口至少保留两个次版本 |
| 模型凭据 | 默认单凭据；同渠道多凭据故障切换显式开启，单凭据与关闭时行为不变；不提供凭据托管服务或独立网关 |

### 旧快照与升级前的在途运行

旧格式配置快照保持原哈希只读，缺失的渠道有效配置标为未知，不用当前默认值冒充历史事实。全量回放只用录制的模型与工具
结果，材料完整时旧快照缺新字段也能回放，并在报告的限制说明里标出未知渠道；半量回放与只读实跑需要实时调用模型，旧快照
缺少可证明的渠道配置而当前实例配置已知时，会在预检阶段拒绝且不创建回放运行，需要宿主显式传入候选渠道配置或使用可还原的
钉住值。

升级前先处理存量在途运行：对排队、运行中、等待审批或挂起的旧格式快照运行，先等待其自然结束排空，或停写并暂停这些运行
（取消或待其进入终态），确认可恢复后再升级。无法证明能恢复的旧在途运行不要直接交给配置已知的新实例接管，因为新实例会按
旧快照缺少渠道有效配置在发起外部调用前以 `RECOVERY_FAILED` 停止，不会改用当前默认模型。旧快照本身、原会话条目与历史
回放报告都不会被升级或回放改写。

### 从 V9 升级、排空与隔离回退

已发布的 V1 到 V9 迁移不改写，1.0 以 V10 到 V12 追加并保持两个方言幂等；`holdfast.store.auto-upgrade` 默认关闭，
版本不一致时启动直接失败并指出当前版本、目标版本与需要执行的脚本，过新库提示升级内核或回退数据库，禁止未经验证的新旧实例混写。
升级前先停写、排空或确认在途运行可恢复；旧配额凭据无法按标识关联到运行时不按时间猜测归属，按停机核查策略人工处置。
完整路径（停写、核查、备份校验、迁移、试读、有限验证、放量）与回退决策（无新增写入才可恢复旧库与旧应用，放量后已有新增写入
只能前向修复或人工对账）见 [`agent-runtime/upgrade-and-rollback.md`](agent-runtime/upgrade-and-rollback.md)，
可复跑脚本与 V9 样例见 [`compatibility/README.md`](compatibility/README.md)。

## 项目结构

```
holdfast-bom/                 版本清单
holdfast-core/                门面、运行循环、上下文、状态、治理与端口
holdfast-spring-boot-starter/ 自动装配与配置绑定
holdfast-store-jdbc/          JDBC 执行存储、配额/大对象/sink 适配与建表脚本
holdfast-store-redis/         Redis 事件广播（只做 SSE 唤醒）
holdfast-model-openai/        OpenAI 兼容模型适配
holdfast-web/                 REST 与 SSE 端点
holdfast-metrics/             Micrometer 指标适配
agent-runtime/                设计、规格、术语、ADR、接入说明与覆盖映射
samples/muse-host/            MUSE 技术栈样板宿主（测试用途，不发布）
.github/workflows/ci.yml      CI 矩阵、慢测试、最新 Spring Boot 与样板任务
```

## 文档

| 文档 | 内容 |
| --- | --- |
| [`agent-runtime/design.md`](agent-runtime/design.md) | 整体设计与二十章细节 |
| [`agent-runtime/spec.md`](agent-runtime/spec.md) | 一期范围、用户故事与票面 |
| [`agent-runtime/CONTEXT.md`](agent-runtime/CONTEXT.md) | 领域术语 |
| [`agent-runtime/adr/`](agent-runtime/adr) | 15 篇决策记录 |
| [`agent-runtime/access-guide.md`](agent-runtime/access-guide.md) | 三步接入、公开面、路由与技能配置及出口标准的复跑步骤 |
| [`agent-runtime/upgrade-and-rollback.md`](agent-runtime/upgrade-and-rollback.md) | 从 V9 升级、停机核查、排空、备份与隔离回退 Runbook |
| [`agent-runtime/scenario-coverage.md`](agent-runtime/scenario-coverage.md) | 一期 25 个回归场景、二期审批与回归场景到测试的映射 |
| [`agent-runtime/invariant-coverage.md`](agent-runtime/invariant-coverage.md) | 一期十条不变量、二期新增不变量与错误影响范围三条规则 |
| [`agent-runtime/phase-1-delivery-summary.md`](agent-runtime/phase-1-delivery-summary.md) | 一期交付总结 |
| [`agent-runtime/phase-2-exit-acceptance.md`](agent-runtime/phase-2-exit-acceptance.md) | 二期四条出口标准、可重复命令与已知限制 |
| [`agent-runtime/release-gate-1.0.md`](agent-runtime/release-gate-1.0.md) | 1.0 候选指纹、独立 BOM 消费、复跑矩阵、G1–G5 与 T1–T10 证据索引及 Go/No-Go 结论 |
| [`agent-runtime/phase-2-delivery-summary.md`](agent-runtime/phase-2-delivery-summary.md) | 二期交付总结 |
| [`samples/muse-host/接入记录.md`](samples/muse-host/接入记录.md) | MUSE 技术栈的接入阻力与处理 |

## 贡献

欢迎提交 issue 与 pull request。提交前请：

- 遵循下节的架构、写入与编码规范；公开面变更必须同步更新 `public-surface.txt` 与相关测试。
- 先写失败测试，再实现；新增行为至少覆盖一条不变量或回归场景。
- 在本地跑 `mvn -B verify`；涉及慢测试或样板时按构建与测试一节补跑。

## 开发规范

本 README 的架构与开发规范约束本仓库的代码结构，适用于内核与全部适配器；引入内核的宿主工程按各自规范组织。
与设计不一致时，先改这里，再改代码。

### 写入规则

- 条目只追加，不原地修改。要表达某段历史不再给模型看，用摘要条目、编辑条目或重置，它们只影响模型输入。
- 会话的条目流只有一个写者：条目只由当前持有者追加，其他参与者只改状态行。
- 每个提交事务的第一句都是过闸：带持有者令牌条件的更新，并顺带续租；影响行数为 0 就回滚，停在安全点。
- 在代码里，带令牌的提交是唯一的写入口，不提供不带令牌的写入方法。
- 租约与过期的比较全部用数据库时钟，超时类计时用进程内的单调时钟。
- 外部副作用不承诺回滚：幂等、去重、补偿由工具实现方承担；幂等键由内核生成并传给工具。
- 密钥不进条目，不进日志；遥测只记元数据。

### 建模与交付

- 会话、运行、台账、审批各自是一个聚合：状态与流转规则放在一起，写在 core 里，靠内存适配器就能单测。
- 幂等键、持有者令牌、信号键、配置快照哈希做成不可变的值对象。
- 术语以 `agent-runtime/CONTEXT.md` 为准；出现新术语先补进去再写代码。
- 交付顺序：公开面 → 端口契约与内存适配器 → 内核行为 → 真实适配器 → starter 装配。
- 先写失败测试，再最小实现，再重构；内核测试用假模型、假工具与虚拟时钟，不依赖真实时延，不用 sleep。

### 注释规约与编码

- 每个类、接口与公开方法都要有说明职责与约束的注释；测试代码同样适用。
- 注释一律使用纯文本：禁止在注释中使用 Markdown 标记（星号加粗、反引号、井号标题等）与 HTML 标签。
- Java 代码必须符合阿里巴巴 Java 开发手册（嵩山版）强制条款：命名、常量、集合容量、事务与并发规约等。
- 借鉴外部参考工程时只吸收结构与模式；产物中不得出现参考工程的路径、包名、标识、作者署名与原文表述。

## 范围与边界

### 一期（已交付）

一期只做 ReAct 与「可恢复的最小闭环」，刻意把取消、执行权、工具配对收口与接管做对。

- 已交付：条目落库、执行权与过闸、取消协议与收尾、自动接管与重试上限、工具台账与放行、受理幂等与四种繁忙策略、
  渠道限流与端点切换、阻塞与溢出两档压缩、内置 REST/SSE、遥测与指标、Spring Boot starter 与 MUSE 样板。
- 一期范围外、已于二期补上：人工确认与挂起、Chained、DAG、技能、Redis 事件总线、回放与回归、配额与令牌限速、
  并行只读工具；「提前派发」仍不在当前范围。
- 一期写工具默认在派发时拒绝；二期改为进入审批等待，批准后只执行一次。显式声明免确认的写工具按台账规则执行。
- 基准是门禁而不是生产容量规划：存储基准跑内存适配器，容量与开销用假模型，只拦数量级退化。
- 真实 MUSE 宿主的接入由宿主团队按接入说明实施；`samples/muse-host` 只是可重复的参照实现。

### 二期（已交付）

二期已完成，30 张票全部交付：把「写操作安全发生、失败可回放、复杂任务可编排、多租户可运营」做成闭环，
分 M1 可上线闭环与 M2 编排层。

- M1：运行挂起（`WAITING`）、人工确认、对账与后继运行、Task 门面与 `TaskView`、运行尝试记录、
  全量/半量/只读实跑回放、一键回放入口与候选配置对比、回归套件、MUSE 真实写场景。
- M2：Chained（阶段状态机、结构化门槛、检查点与恢复）、DAG（薄调度层、只读分支并行、写节点串行与审批、
  节点检查点）、请求策略与 A/B、技能（宿主置备、按需加载、独立分区、哈希进快照）、并行只读工具。
- 运维：配额与限速、Redis 事件广播（只唤醒 SSE）、链路追踪与可选遥测 sink、大对象端口、密钥池（同渠道多凭据故障切换为 1.0 可选能力，默认关闭）。
- 写工具经人工确认后只执行一次；回放使用隔离临时会话，写工具永不真实执行；已完成阶段/节点在恢复后不重复执行。
- 出口验收与可重复命令见 `agent-runtime/phase-2-exit-acceptance.md`；交付总结见
  `agent-runtime/phase-2-delivery-summary.md`；术语见 `agent-runtime/CONTEXT.md`。
- 二期明确不做（仍是当前边界）：Dynamic Workflow、ReAct 内通用并行与 Eager 预取、Sandbox、A2A、长期记忆、
  代码节点、跨会话 Task、内核内置租户模型或审批 UI、多模型协议、多模态与 WebFlux 端点。

## 许可证

本项目尚未声明开源许可证。在仓库加入 `LICENSE` 之前，默认保留所有权利。

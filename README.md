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

- 当前版本：`0.1.0-SNAPSHOT`，一期「可恢复的最小闭环」已完成。
- 整体设计见 [`agent-runtime/design.md`](agent-runtime/design.md)，术语见 [`agent-runtime/CONTEXT.md`](agent-runtime/CONTEXT.md)。
- 接入步骤与三条出口标准的复跑命令见 [`agent-runtime/access-guide.md`](agent-runtime/access-guide.md)。

## 目录

- [特性](#特性)
- [架构](#架构)
- [快速开始](#快速开始)
- [配置](#配置)
- [内置端点](#内置端点)
- [构建与测试](#构建与测试)
- [示例](#示例)
- [兼容性](#兼容性)
- [项目结构](#项目结构)
- [文档](#文档)
- [贡献](#贡献)
- [开发规范](#开发规范)
- [一期范围与边界](#一期范围与边界)
- [许可证](#许可证)

## 特性

- **可恢复**：条目只追加，执行权随执行存储过闸，租约过期后自动接管；被打断次数有上限，不可重放的写调用不重复执行。
- **可取消**：协作取消在安全点停止派发与输出，在途工具有宽限时间，迟到的结果丢弃；取消后立即重问不会与旧运行交错。
- **有治理**：轮次、工具次数、token 与墙钟预算；无进展判定；阻塞与溢出两档压缩；工具风险分级、台账先行与放行；
  受理幂等与四种繁忙策略；渠道并发上限、限流等待、端点切换与熔断。
- **可观测**：运行事件流与 SSE；遥测只记元数据；Micrometer 指标；断线续传。
- **可测试**：脚本化假模型、可编排假工具与虚拟时钟；端口契约在内存、MySQL 与 PostgreSQL 上跑同一套；
  故障注入、随机交错与真实网关端到端测试。
- **可嵌入**：Spring Boot 3.2+ starter、BOM 与公开面清单；内置端点默认关闭，基础路径可配，调用者解析可替换。

## 工程化稳定


- **取消与恢复**：holdfast 里取消不是把一个布尔量置真，而是一条协议，分三个时刻落事实：取消受理、停止输出、后台清理。受理时在运行行上写一条条件更新，同时给内存令牌置位；令牌让本实例的循环、模型流和工具尽快停手，运行行上的标志保证跨实例取消最晚在下一次提交被发现。真正写不写得进去，靠的是执行权：租约、心跳和"提交第一句带令牌条件的更新"。旧持有者哪怕醒来，提交也会整批回滚，所以同一会话永远只有一个写者。租约过期后新实例用同一条条件更新抢占，从条目和台账重建：只读和声明可重跑的调用重新执行，写且不可重放的直接停下待对账，不赌。优雅停机不一样，它把运行写回排队，不写终态，也不计被打断。

- **上下文与状态**：条目是事实，模型输入只是投影。实际发生的事都追加成条目，只追加、不修改，顺序号连续，能当续传游标。每个回合，装配器从最近摘要的保留边界起，把条目投影成模型输入：系统指令和人设放系统提示词，业务快照、摘要、近期条目放对话消息，工具调用与结果按调用标识配对，绝不拆开。快满了就压缩，切点只落在用户或助手消息上，生成摘要条目，原文不删。接管时，新持有者不读旧进程的聊天记录，而是读条目、台账和配置快照，把半截回答补成中止条目，再决定哪些工具调用可以重来。生成中文本、配置快照、运行尝试记录各管一件事，谁也不替代条目。

- **高并发**：靠三道闸把“等多久”和“占多少”分开。受理层先做幂等、再看繁忙策略和每会话 8 个的排队上限，收不下就直接回 429 或 409。收下的运行写进数据库排队，实例层只有一个 500 许可的信号量，取不到许可就老实待在库里，由上一个运行结束时接力、或者每秒巡检兜底。外部依赖再各有一道闸：模型渠道有并发上限和 64 个位置的有界等待，工具 30 秒超时，遥测和 SSE 都是有界队列，满了丢增量、保留持久事件。所以过载时系统会明确变慢或明确拒绝，而不是无限堆线程和内存。、

- **生产稳定性**：holdfast 把证据分成几层：事件流告诉我客户端当时看到了什么，条目告诉我会话事实是什么，台账告诉我写调用有没有副作用风险，运行尝试记录和配置快照告诉我那一次模型调用为什么失败、当时是哪一版配置。要复现，就用回放：全量回放验证内核逻辑有没有变，半回放验证换模型或改提示词，只读实跑验证端到端效果，写工具在回放里永远不执行。修完之后，靠场景表、不变量表、故障注入、随机交错和基准门禁证明没有退化。遥测只记低基数元数据，不进模型输入；工程问题用证据链修，模型回答好不好进入评测和训练，不混在一起。

- **复杂编排**：


## 架构

```mermaid
flowchart LR
    HOST["宿主业务<br/>目标 · 工具 · 权限 · 验收"] --> FACADE["门面<br/>AgentClient / AgentSession / RunHandle"]
    FACADE --> KERNEL["内核<br/>编排 · 上下文 · 状态 · 治理"]
    KERNEL --> PORTS["端口<br/>模型 · 执行存储 · 遥测 · 密钥 · JSON"]
    PORTS --> ADAPTERS["适配器<br/>OpenAI 兼容 · JDBC · Micrometer · Jackson"]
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
| `holdfast-store-jdbc` | 执行存储的 JDBC 适配：会话、运行、条目、收件箱、台账、配置快照与执行权 | 把过闸与同一次提交里的写入拆进两个事务；依赖数据库的 JSON 类型 |
| `holdfast-model-openai` | OpenAI 兼容协议的流式适配，含渠道限流、重试与端点切换 | 引入第三方 HTTP 或 JSON 库；把供应商错误原样透传而不归入错误类别 |
| `holdfast-web` | 内置 REST 与 SSE 端点，默认关闭；只做 Servlet 栈 | 执行逻辑；跳过门面另开一条进入内核的路径 |
| `holdfast-metrics` | 把遥测接到 Micrometer | 记录条目正文等非元数据 |
| `holdfast-bom` | 统一版本号 | 任何代码 |

没有引入存储适配器时内核拒绝启动，并说明该引哪个依赖、配哪一项。内存适配器只在测试类路径上使用。

### 内核内部

core 内部按包分层，依赖只能自上而下：

```
门面（AgentClient、AgentSession、RunHandle）
   └── runtime（运行句柄、事件发布、线程与生命周期）
         └── orchestration（编排策略：一期为 ReAct）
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
- 所有外部依赖经端口注入：模型、执行存储、时钟、遥测、密钥、JSON；事件分发一期在进程内，不单独公开端口。
- 每个端口至少有两个适配器，其中一个是内存或假实现，所以内核行为可以不连外部系统做单测。
- 执行权没有独立端口。过闸必须和条目写入在同一个事务里，所以执行权随执行存储一起实现。
- 调用者身份随运行显式携带，不从线程上下文取；权限由宿主经权限策略扩展点裁定。

## 快速开始

### 环境

- JDK 17 或 21，Maven 3.9+。
- MySQL 8（承诺支持）或 PostgreSQL（实验性）；内置端点只做 Servlet 栈。
- 可选：Nacos 2.x（MUSE 样板使用）、Micrometer 后端、Spring Cloud Gateway。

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

密钥建议经环境变量、配置中心或 `CredentialProvider` 扩展点提供。一期全部配置键见公开面清单，默认值与绑定行为由 starter 的配置测试守住。

### 定义工具

在业务方法上加 `@AgentTool`，参数用 `@ToolParam` 描述。只读工具默认免确认、可重放；写工具默认需要人工确认，
一期没有确认机制，需要显式声明免确认才会执行。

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
| `holdfast.agents` | 智能体：提示词、模型、工具白名单、编排、预算、繁忙策略 |
| `holdfast.executor.*` | 线程模式与每实例并发运行上限 |
| `holdfast.session.*` | 每会话排队上限与默认繁忙策略 |
| `holdfast.lease.*` | 执行权租约与续租周期 |
| `holdfast.recovery.*` | 自动接管开关、巡检周期与重试上限 |
| `holdfast.cancel.*` | 取消后等待在途工具退出的宽限时间 |
| `holdfast.progress.*` | 生成中文本的落库间隔 |
| `holdfast.model.*` | 模型首字、空闲与总超时 |
| `holdfast.tools.*` | 工具超时与结果落库上限 |
| `holdfast.store.*` | 连接池大小与表结构自动升级 |
| `holdfast.events.*` | SSE 轮询兜底间隔 |
| `holdfast.web.*` | 内置端点开关与基础路径 |
| `holdfast.telemetry.*` | 遥测开关 |
| `holdfast.tables-prefix` | 内核表前缀 |

完整清单与默认值见 [`agent-runtime/access-guide.md`](agent-runtime/access-guide.md) 与
[`public-surface.txt`](holdfast-core/src/test/resources/holdfast/public-surface.txt)。

## 内置端点

默认关闭；`holdfast.web.enabled=true` 后按 `holdfast.web.base-path`（默认 `/agent`）注册：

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

调用者由 `CallerResolver` 扩展点解析；默认取 Servlet 请求主体，宿主可替换为 Sa-Token 等登录态。
网关前置时让 SSE 路由关闭缓冲，网关超时大于内核模型超时，并按 `StripPrefix=1` 剥离一级路径。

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
| 内核单测 | ReAct 循环、装配、预算、压缩、工具治理；脚本化假模型、假工具与虚拟时钟 |
| 适配器契约 | 同一套存储契约跑在内存、MySQL 与 PostgreSQL 上；模型、JSON 与遥测适配器 |
| 故障注入 | 提交前/后断连、广播丢失、时钟跳变、连接池耗尽、旧持有者晚到、双实例抢占、杀进程 |
| 随机交错 | 随机受理、取消、时延与故障；断言条目等于提交重放、序号连续、工具调用成对、单持有者 |
| 端到端 | 真实 Web 层与真实 Spring Cloud Gateway；SSE 逐段到达、断线续传、身份透传 |
| 基准 | 内核开销、500 并发容量、存储提交耗时；只拦数量级退化，结果归档为 JSON |

截至一期出口验收：常规套件 684 个测试、慢测试 3 个、MUSE 样板 5 个，双 JDK 与双数据库全部通过。
基准结果写入 `holdfast-core/target/benchmark-*.json`。

## 示例

[`samples/muse-host`](samples/muse-host) 是一个独立的 Maven 工程，复刻试行宿主 MUSE 的技术栈：
Spring Boot 3.2.5、Spring Cloud Alibaba + Nacos、Druid + MyBatis-Plus、Sa-Token 与 Spring Cloud Gateway。
它经本地仓库依赖 holdfast，验证外部配置、表前缀、受理提交时机、调用者解析与经网关的流式输出，
并汇总接入阻力到 [`接入记录.md`](samples/muse-host/接入记录.md)。样板只用于测试，不进入发布制品。

## 兼容性

| 项 | 范围 |
| --- | --- |
| JDK | 17 与 21；虚拟线程模式只在 21 上可用，且必须显式开启 |
| Spring Boot | 3.2.5 到当前最新 3.x；Spring Boot 4 不在承诺范围内 |
| 存储 | MySQL 8 承诺支持；PostgreSQL 按实验性跑同一套契约测试 |
| Web | 一期只做 Servlet 栈；网关按独立服务部署 |
| API 稳定性 | 0.x 不承诺兼容；1.0 起语义化版本，废弃的公开接口至少保留两个次版本 |

## 项目结构

```
holdfast-bom/                 版本清单
holdfast-core/                门面、运行循环、上下文、状态、治理与端口
holdfast-spring-boot-starter/ 自动装配与配置绑定
holdfast-store-jdbc/          JDBC 执行存储与建表脚本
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
| [`agent-runtime/access-guide.md`](agent-runtime/access-guide.md) | 三步接入、公开面与三条出口标准的复跑步骤 |
| [`agent-runtime/scenario-coverage.md`](agent-runtime/scenario-coverage.md) | 25 个回归场景与测试的对应关系 |
| [`agent-runtime/invariant-coverage.md`](agent-runtime/invariant-coverage.md) | 十条不变量与错误影响范围三条规则 |
| [`agent-runtime/phase-1-delivery-summary.md`](agent-runtime/phase-1-delivery-summary.md) | 一期交付总结 |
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

## 一期范围与边界

一期只做 ReAct 与「可恢复的最小闭环」，刻意把取消、执行权、工具配对收口与接管做对。

- 已交付：条目落库、执行权与过闸、取消协议与收尾、自动接管与重试上限、工具台账与放行、受理幂等与四种繁忙策略、
  渠道限流与端点切换、阻塞与溢出两档压缩、内置 REST/SSE、遥测与指标、Spring Boot starter 与 MUSE 样板。
- 不在范围：人工确认与挂起、Chained、DAG、技能、Redis 事件总线、回放与回归、配额与令牌限速、并行工具与提前派发。
- 写工具默认在派发时拒绝；显式声明免确认的写工具按台账规则执行。
- 基准是门禁而不是生产容量规划：存储基准跑内存适配器，容量与开销用假模型，只拦数量级退化。
- 真实 MUSE 宿主的接入由宿主团队按接入说明实施；`samples/muse-host` 只是可重复的参照实现。

## 许可证

本项目尚未声明开源许可证。在仓库加入 `LICENSE` 之前，默认保留所有权利。

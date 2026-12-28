# holdfast 接入说明

> 与设计第 3 章一致，随 holdfast 源码与制品提供，版本跟随 `holdfast-bom`。
> 公开面以 `holdfast-core` 测试资源里的 `holdfast/public-surface.txt` 为准；清单之外的类一律是内部实现。

## 1. 三步接入

### 1.1 引入依赖

宿主先导入 `holdfast-bom`，再只引需要的制品；版本由 bom 统一管理，不需要逐个写版本号。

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
</dependencies>
```

需要内置 REST/SSE 端点时再加 `holdfast-web`，需要 Micrometer 指标时再加 `holdfast-metrics`。宿主自己的数据源通过 `spring.datasource` 或一个 `DataSource` Bean 提供；没有数据源时内核拒绝启动并提示该引哪个适配器。

### 1.2 写配置

至少配一个模型渠道和一个智能体。模型渠道说明协议、地址、密钥与模型名，以及可选的思考强度、采样温度与最大输出；智能体说明提示词、使用的模型、工具白名单、编排与预算。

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

一期与二期可配的键全部登记在公开面清单里，`HoldfastConfigKeysTest` 会检查绑定与设计第 17 章一致。密钥建议经环境变量、配置中心或 `CredentialProvider` 扩展点提供，不要写进仓库。

模型渠道可选生成参数：`holdfast.models.*.reasoning-effort`（`none`/`low`/`high`/`max`，忽略首尾空白与大小写）、
`holdfast.models.*.temperature`（0 到 2 的有限值）与 `holdfast.models.*.max-output-tokens`（正整数）。
未配置时请求体不出现 `reasoning_effort`、`temperature`、`max_tokens`；显式 0 温度仍发送；非法值在启动时失败，不发出请求。

模型输入按字符计、生成上限按 token 计，二者不互换。单条工具结果进入模型输入时，输入预算不超过 32,000 字符取 4,000 字符上限，
更大时取输入预算的八分之一向下取整且至多 32,000 字符，保留头尾与截断标识，不改写条目或拆散工具调用与结果。

同渠道多凭据故障切换默认关闭（`credential-failover` 缺省为 false，`api-keys` 缺省为空）。在渠道下配置 `api-key`、
`api-keys`（备用密钥列表）与 `credential-failover: true` 后，starter 把主密钥与备用密钥去重后组成
`KeyPoolCredentialProvider`；未开启、或去重后只有一把密钥时仍走原有单密钥路径，备用密钥不参与。
starter 不接受自定义 `CredentialProvider` Bean；需要自定义凭据来源的宿主自行构造 `OpenAiCompatibleModel`
并传入实现：覆盖 `multiple` 声明渠道有多个凭据，并在 `reportSuccess`、`reportFailure` 里维护健康状态，
不覆盖这三个默认方法的旧实现不参与切换。凭据池在装配时固定密钥列表，不支持运行时轮换。

二期配置组（默认值见公开面清单与 starter 的配置测试）：

| 前缀 | 作用 |
| --- | --- |
| `holdfast.tools.parallel-read-only-limit` | 并行只读工具上限，默认 4 |
| `holdfast.approval.*` | 审批超时与超时后的默认策略 |
| `holdfast.replay.*` | 回放材料保留期 |
| `holdfast.dag.*` | DAG 只读节点并行度；节点预算开关（默认关闭，开启后节点预算只能收紧 Run 剩余） |
| `holdfast.quota.*` | 配额周期、默认限额、估算 token、保留期、fail-open 与临时预占有效期（默认 120 秒）、过期扫描间隔（默认 30 秒）；等待绑定的运行不调度，已受理未绑定按持久关联补绑，无法绑定且未执行时安全收口，终态提交后按运行事实补结，缺失用量保留待核对 |
| `holdfast.redis.*` | SSE 唤醒的地址、密钥、超时、重连与频道 |
| `holdfast.tracing.*` | 链路追踪开关 |
| `holdfast.sink.*` | 遥测 sink 开关与保留期 |
| `holdfast.blob.*` | 大对象转存开关与阈值 |
| `holdfast.skills.*` | 技能来源、必载、白名单与只允许显式加载 |

### 1.3 声明工具并注入门面

在业务方法上加 `@AgentTool`，它就成为模型可调用的工具；参数用 `@ToolParam` 描述。只读工具默认可重放、免确认；写工具默认需要人工确认，一期没有确认机制，需要显式声明免确认才会执行。

```java
@Component
public class DocTools {

    private final DocRepository docs;

    public DocTools(DocRepository docs) {
        this.docs = docs;
    }

    @AgentTool(name = "searchDocs", description = "按关键词检索文档")
    public List<Doc> searchDocs(@ToolParam("关键词") String keyword) {
        return docs.search(keyword);
    }
}
```

注入 `AgentClient` 之后，打开会话、发送消息就拿到运行句柄：

```java
AgentSession session = client.open(SessionSpec.of("assistant", callerRef));
RunHandle handle = session.send(Message.of("帮我查一下退款规则"));
handle.events().subscribe(event -> { /* 转发到自己的推送通道 */ });
RunOutcome outcome = handle.outcome().toCompletableFuture().join();
```

没有会话的同步能力或批处理可以用一次性运行：

```java
RunHandle handle = client.start(RunSpec.builder()
        .agent("assistant")
        .caller(callerRef)
        .input("总结这份文档")
        .build());
```

`send` 立即返回，不等待执行权；用户输入在运行获得执行权之后才落成条目，客户端要自己回显刚发出的消息。`cancel(reason)` 发起协作取消；`outcome()` 在运行进入终态时完成。

## 2. 可选能力

### 2.1 内置端点

默认关闭；`holdfast.web.enabled=true` 后按 `holdfast.web.base-path`（默认 `/agent`）注册：

| 方法 | 路径 |
| --- | --- |
| POST | `/agent/sessions` |
| GET | `/agent/sessions/{id}` |
| GET | `/agent/sessions/{id}/entries` |
| POST | `/agent/sessions/{id}/messages` |
| POST | `/agent/runs` |
| GET | `/agent/runs/{runId}` |
| POST | `/agent/runs/{runId}/cancel` |
| GET | `/agent/runs/{runId}/events` |
| POST | `/agent/runs/{runId}/input` |
| GET | `/agent/approvals` |
| POST | `/agent/approvals/decide` |
| GET | `/agent/reconciliations` |
| POST | `/agent/runs/{runId}/reconcile` |
| POST | `/agent/runs/{runId}/replay` |
| GET | `/agent/runs/{runId}/replay-report` |

回放报告与一键回放的幂等键由 `ReplayReportStore` 保存。宿主提供 JDBC 数据源时 starter 自动装配
`JdbcReplayReportStore`，报告与幂等键跨实例可读；没有该存储时退回单实例内存缓存。同一个幂等键
只保留第一个报告，预检失败没有回放运行标识、不持久化。报告按渠道列出配置来源（历史还原、显式候选、未知）
与限制说明；旧格式报告没有这些字段时按空列表读取，不补造来源。

调用者身份由 `CallerResolver` 扩展点解析。默认取 Servlet 请求主体；宿主有 Sa-Token 等登录态时实现自己的解析器，内核只拿调用者字符串，不感知令牌。

### 2.2 网关前置

内核的 SSE 端点常处在反向代理之后。部署时遵守设计 11.6：

- SSE 路由关闭代理缓冲；内核返回 `X-Accel-Buffering: no`，真实 Spring Cloud Gateway 的原样透传由 ticket 31 的端到端测试守住。
- 网关的空闲/响应超时大于内核的模型首字、空闲与总超时，并留余量。
- 网关不对受理接口做自动重试；重试只由幂等键保护。
- 网关按 `StripPrefix=1` 剥离一级路径，后端的基础路径保持稳定。
- 调用者身份在网关校验后透传，内核的 `CallerResolver` 再从请求读取。

MUSE 技术栈的样板宿主见 `samples/muse-host`，接入阻力见同目录的 `接入记录.md`。

## 3. 公开面

- 清单：`holdfast-core` 测试资源 `holdfast/public-surface.txt`，分公开类型、配置属性、REST 路径与条目类型四类。
- 守卫：各制品的 `PublicSurfaceTest` 扫描编译产物，公开包里出现未登记类型即失败；清单里的类型没有源文件也失败。`PublicSurfaceAlignmentTest` 对照门面、扩展点、配置项、路径与一期条目类型。
- 公开面之外的类全部在 `internal` 包；0.x 不承诺兼容，1.0 起语义化版本，废弃的公开接口至少保留两个次版本。
- 1.0 候选的公开面增量、独立 BOM 消费、兼容验证、已知限制与发布判定见
  [`release-gate-1.0.md`](release-gate-1.0.md)。

## 4. 三条出口标准的复跑步骤

以下命令在仓库根目录执行。Windows PowerShell 用反引号续行；Bash 把 URL 参数换成单引号即可。MySQL 地址、账号与密码按自己的环境替换。

### 4.1 杀掉持有实例后的接管，且不可重放的写不重复执行

两个内核实例共享同一个 MySQL 执行存储；子进程持有运行后被真实杀掉，另一个实例在租约过期后接管。测试同时断言不可重放的写调用不会被重新执行。

```powershell
mvn -B -pl holdfast-store-jdbc -am verify -Pslow -Dtest=KillProcessTakeoverTest -Dsurefire.failIfNoSpecifiedTests=false `
  "-Dholdfast.test.mysql.url=jdbc:mysql://127.0.0.1:3306/holdfast?useSSL=false&allowPublicKeyRetrieval=true" `
  -Dholdfast.test.mysql.user=holdfast -Dholdfast.test.mysql.password=holdfast
```

预期：`KillProcessTakeoverTest` 两个用例通过——`shouldTakeOverAfterTheHoldersProcessIsKilled` 与
`shouldNotReplayAnUnreplayableWriteWhenTheHolderIsKilled`。该用例带 `slow` 标签，默认套件不跑，所以用 `-Pslow` 并指定类名。

### 4.2 取消后立即重问，两次运行的条目不交错

```powershell
mvn -B -pl holdfast-core test -Dtest=AdmissionTest#shouldNotInterleaveWhenANewMessageIsSentRightAfterCancel
```

预期：1 个用例通过。它在工具执行中取消第一次运行并立刻发第二条消息，断言第二次运行排队到第一次收尾之后，
两次运行的条目序列各自连续、互不穿插。

### 4.3 单实例 500 个并发运行

```powershell
mvn -B -pl holdfast-core test -Dtest=CapacityBenchmarkTest
```

预期：1 个用例通过，并写出 `holdfast-core/target/benchmark-capacity.json`，其中
`"maxConcurrentRuns":500`、吞吐不低于 10 次/秒、p95 排队时延不超过 30 秒。基准只拦数量级退化。

## 5. 试行宿主 MUSE 样板

样板使用 Spring Boot 3.2.5、Spring Cloud Alibaba + Nacos、Druid、MyBatis-Plus、Sa-Token 与 Spring Cloud Gateway，
验证外部配置、表前缀、受理提交时机、调用者解析与经网关的流式输出。它不在七个发布制品内，经本地仓库依赖内核：

```powershell
mvn -B -DskipTests install
mvn -B -f samples/muse-host/pom.xml verify `
  "-Dholdfast.test.mysql.url=jdbc:mysql://127.0.0.1:3306/holdfast?useSSL=false&allowPublicKeyRetrieval=true" `
  -Dholdfast.test.mysql.user=holdfast -Dholdfast.test.mysql.password=holdfast
```

本地需要 Nacos 2.5.3（默认 `127.0.0.1:8848`，可用 `-Dmuse.nacos.server-addr` 指向隔离实例）；测试只发布/删除
测试专用配置 `muse-pilot-t12-host.yaml`（分组 `MUSE_PILOT_T12`），结束时删除配置，不要指向真实 MUSE 环境。
预期：16 个集成用例通过。其中写场景用 `TaskClient` 以 `scopeRef` 打开任务，模型先调只读 `readNote`，
再调写 `writeNote`；宿主经网关在 `/muse/approval/decide` 批准后写工具只执行一次，随后从该运行一键全量回放，
回放不重放写副作用；DAG 智能体用模型节点加写节点经同一审批入口验证节点审批、恢复不重跑已完成节点与
`node.started/finished` 条目；另有拒绝、审批超时、等待审批时取消、写后失败的失败回放、跨作用域零读写
（`tenant-b` 列表为空、跨作用域回放 403 且不新增运行与业务写）、经网关带 `Last-Event-ID` 重连后的持久序号
续传，以及匿名 401、无审批角色 403 与 `tenant-b` 负向用例；失败运行经 `TaskHandle.replay` 生成可读报告。
1.0 的 T8a 证据与 T8b 可交接验收表见 [`muse-and-staging-acceptance.md`](muse-and-staging-acceptance.md)；
T8b 没有授权预发环境时保留未跑并判 No-Go，样板通过不代替真实业务宿主预发。

## 6. 请求路由、配置版本与技能

### 6.1 场景路由与 A/B

宿主实现 `RequestRouter`，从 `RequestSignal`、调用者与 `scopeRef` 返回 `RouteDecision`；没有信号时继续用
`RunSpec.agentKey` 显式选择，内核不猜。返回的 `configVersion` 指向宿主登记的 `ConfigVersion`，内核按版本
钉住配置快照哈希（覆盖该版本实际引用的渠道有效配置，同名版本内容改变会得到不同哈希），并把 `route.decided` 条目写进运行。

```java
@Bean
RequestRouter requestRouter() {
    return (signal, caller, scope) -> new RouteDecision(
            "code".equals(signal.name()) ? "coder" : "helper", "v2", "bucket-a", "场景规则");
}

@Bean
ConfigVersion v2() {
    return new ConfigVersion("v2", AgentDefinition.builder()...build());
}
```

A/B 默认用 `HashVariantAssigner` 对同一实验与对象稳定分流；算法可实现 `VariantAssigner` 替换。指标沿用
`OperationsClient.compareRuns` 的候选对比报告（完成度、工具正确性、质量、成本、延迟），不自动发布。

### 6.2 技能

技能只来自宿主置备的目录或 classpath，不支持运行时安装。每个技能一个目录加 `SKILL.md`，元数据头含
`name` 与 `description`，可带 `references`；`tools` 声明会被拒绝。

```yaml
holdfast:
  skills:
    sources:
      - /opt/muse/skills
      - classpath:skills
    required:
      - audit-rules
    allowed:
      - order-query
    explicit-only:
      - manual-escalation
```

来源只支持裸目录、`file:` 前缀与 `classpath:` 前缀；`explicit-only` 是技能名列表。只配来源、三组策略都为空时，
扫描到的技能全部作为白名单；只要配置了其中任意一组策略，引用的技能若未扫描到会在启动时明确失败。

必载技能在运行开场写 `skill.loaded`；白名单内其余技能只给名称与描述，正文由内置加载工具按需取用。
技能正文进入独立分区、不参与压缩；预算不足按最近使用顺序卸载并写 `skill.unloaded`。描述与正文哈希进入
配置快照，接管或回放时不一致会明确失败。

### 6.3 钉住有效配置与跨实例接管

运行在受理时钉住当时的有效配置。新格式的配置快照带格式版本，除定义、技能哈希、工具结构哈希与编排信息外，还按定义实际
引用的渠道（默认渠道、路由所选版本、请求级计划、链式阶段与 DAG 模型节点）记录实际模型标识、`reasoningEffort`、
`temperature`、`maxOutputTokens` 及各自的省略状态、上下文窗口、输入字符预算与投影策略版本。等价配置（思考强度大小写与
首尾空白、温度数值写法、映射顺序）得到同一内容哈希；任一项行为字段变化得到不同哈希；省略与具体值可区分，0 温度仍是具体值。
凭据、授权头与端点地址不进入快照、哈希材料、日志或报告，轮换凭据不改哈希。

实例 A 受理的运行被默认值不同的实例 B 接管时，B 按快照里的渠道配置通过 `ModelChannelFactory` 还原模型端口与输入投影预算，
不改用 B 的当前默认值；凭据与端点仍取 B 的当前配置。原渠道已下线、工具参数结构或投影策略版本不兼容，或旧格式快照缺少
渠道字段而当前实例配置已知时，运行在发起任何外部模型调用前以 `RECOVERY_FAILED` 结束，不偷偷改用当前模型。旧格式快照保持
原哈希可读，缺失字段标为未知。需要实时调用的半量回放与只读实跑同样按钉住值还原，无法还原时预检拒绝且不创建回放运行。

宿主可以经 `OperationsClient.replay(runId, mode, scopeRef, idempotencyKey, candidateChannels)` 为半量回放或只读实跑显式
指定候选渠道配置，候选值优先于钉住值并记入报告来源为显式候选；全量回放只使用录制结果，忽略候选配置。全量回放遇到旧
快照缺少渠道有效配置时仍能完成，并在限制说明里标出未知渠道。报告与历史样例都不改写原会话、旧哈希与正文。

升级前先排空或暂停存量在途运行：旧格式快照缺少渠道有效配置时，配置已知的新实例无法证明历史值，接管会以 `RECOVERY_FAILED`
停止，实时回放会预检拒绝。无法证明能恢复的旧在途运行应在升级前等待结束、取消或停写暂停，不要依赖新实例猜测当前默认值。
旧快照、历史回放报告与原会话条目在升级和回放中只读。

模式升级与回退：已发布的 V1 到 V9 迁移不改写，1.0 以 V10 到 V12 追加并保持两个方言幂等；`holdfast.store.auto-upgrade`
默认关闭，库版本不一致时启动失败并提示当前版本、目标版本与应执行的脚本，过新库提示升级内核或回退数据库。禁止未经验证的
新旧实例混写；升级前停写、排空并完成旧配额凭据的停机核查（无法按标识关联时不按时间猜测归属），备份校验后迁移、试读、
有限验证再放量。放量后已有新增写入不得用旧备份覆盖，只能前向修复或人工对账；完整步骤与演练记录见
[`upgrade-and-rollback.md`](upgrade-and-rollback.md)。

## 7. 兼容矩阵与已知限制

- JDK 17 与 21；虚拟线程模式只在 21 上可用，且必须显式开启。
- Spring Boot 3.2.5 到当前最新 3.x；Spring Boot 4 不在承诺范围内。
- MySQL 8 为承诺存储，PostgreSQL 按实验性跑同一套契约测试。
- 内置端点只做 Servlet 栈；网关按独立服务部署。
- 1.0 起语义化版本；废弃的公开接口至少保留两个次版本。旧二进制与旧源码重编的兼容验证见
  [`release-gate-1.0.md`](release-gate-1.0.md) 与 [`compatibility/README.md`](../compatibility/README.md)。
- 已知限制：一键回放同一幂等键并发跨实例仍可能各执行一次，只保证持久报告有唯一赢家；预检失败没有回放运行标识、
  不存报告；Redis 只做跨实例 SSE 唤醒，数据库是唯一事实源；PostgreSQL 仍为实验性；候选配置对比不自动发布；
  真实业务宿主预发（T8b）未跑时发布判定为 No-Go，样板通过不代替预发。

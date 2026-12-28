# HTTP 受理回执：202/200 状态码语义与运行状态查询

收到 `202` 显示「处理中」、重发收到 `200` 就显示「已完成」，是常见的接入错误。控制器选状态码只看本次受理是否命中已有运行（`duplicate`），不查运行是否做完，也不查工具是否执行。

## 网络重试时客户端真正需要找回什么

用户在手机上提交「写一条备注」，请求已到服务端，手机进电梯断网没拿到响应；出电梯后应用把同一次发送重发一遍。此时用户要的是**找回第一次提交的进度与编号**，而不是再做一次写入。

前端若写「重试返回成功就追加一条已完成消息」，连跳了两步：HTTP 成功返回不一定是新建运行（`200` 恰恰可能是复用旧运行）；新建运行也不代表业务做完（可能刚排队，之后还会失败）。

| 已知现场 | 第二个响应可能是什么 | 客户端还该做什么 |
| --- | --- | --- |
| 原运行仍排队，原样重发（同标识同正文） | `200`，`duplicate = true` | 沿原 `runId` 继续等 |
| 原运行已经结束，原样重发 | `200`，`duplicate = true` | 查原 `runId` 的最终状态与结果 |
| 同一 `requestId` 却改了正文 | 冲突（`409`） | 核对是否把新意图误当成重试 |

## 受理回执的状态码由 duplicate() 决定

控制器组回执的方法只看 `duplicate()`：

[AgentEndpoints.admission](../../../../holdfast-web/src/main/java/io/github/ggbnffj/holdfast/web/internal/AgentEndpoints.java#L362-L366)

```java
private static ResponseEntity<AdmissionBody> admission(RunHandle handle) {
    HttpStatus status = handle.duplicate() ? HttpStatus.OK : HttpStatus.ACCEPTED;
    return ResponseEntity.status(status)
            .body(new AdmissionBody(handle.runId().value(), handle.queuePosition(), handle.duplicate()));
}
```

`handle.duplicate()` 问的是「这次受理是否命中已有运行」：为真返回 `200 OK`，否则 `202 ACCEPTED`。`AdmissionBody` 只装 `runId`、`queuePosition`、`duplicate` 三个字段，没有查最终运行状态，也没看工具是否执行。

因此第一次回执没送到，浏览器用相同请求标识和相同正文重发，旧运行还在排队时拿到 `200` 完全合理：两个回执里的 `runId` 相同，只是第二次标了重复。

```mermaid
sequenceDiagram
  participant U as 客户端
  participant C as HTTP 入口
  participant K as 内核
  U->>C: 首次提交
  C->>K: session.send
  K-->>C: 回执 R，非重复
  C-->>U: 202，R
  U->>C: 原样重发
  C->>K: session.send
  K-->>C: 回执 R，重复
  C-->>U: 200，R
```

## 真正查询运行结果的是 viewRun

按编号查状态和结果的是另一个端点：

[AgentEndpoints · viewRun 使用运行编号](../../../../holdfast-web/src/main/java/io/github/ggbnffj/holdfast/web/internal/AgentEndpoints.java#L223-L229)

```java
@GetMapping("/runs/{runId}")
public RunBody viewRun(@PathVariable("runId") String runId, HttpServletRequest request) {
    String caller = caller(request);
    RunRecord record = client.run(new RunId(runId));
    openSession(record.sessionId().value(), caller);
    return RunBody.of(record);
}
```

查结果调 `client.run(new RunId(runId))`，输入是已知的 `runId`；前面组回执的 `admission` 里没有这句查询，入参是消息正文。`viewRun` 还拿运行所属的 `record.sessionId()` 和当前请求解析出的 `caller` 调 `openSession(...)` 校验访问权限——只知道一个 `runId`，不等于有权拿到这份业务数据。

在 `admission` 处打断点也能直接看到：回执里只有运行编号、排队位置和是否重复，没有最终回答文本或终态字段。想从这份对象直接推断「写没写成功」，它本身就不提供证据。

<details>
<summary>回执上 queuePosition 为 0（前面没人排队），能否直接显示完成？</summary>

不能。前面没人排队，也可能只是轮到它、还没开始执行。回到[手动执行器的时序实验](../00-导读与概览/00-阅读指南与调试方法.md)：「无人排在我前面」是相对队列位置，「我的工作已完成」是运行终态，要分开判断。

</details>

## 受理成功、幂等命中与业务完成是三件事

「成功」在这条链路上至少有三个时刻：成功把消息交给服务端受理、成功识别出旧请求、成功生成回答并进入终态，三者可能相隔很远。

若页面只认状态码，第一次超时、第二次收到 `200` 就打绿色对勾，而原运行随后因模型不可用失败：用户点进详情看到失败，退回列表又看到成功。两边拿的都是真证据，但回答的不是同一个问题。绿色对勾应留给查询到的运行终态，回执只用来保存 `runId` 关联进度。

除了 `200`/`202`，控制器对拒绝异常也区分了原因：

[AgentEndpoints.statusOf 的拒绝原因映射](../../../../holdfast-web/src/main/java/io/github/ggbnffj/holdfast/web/internal/AgentEndpoints.java#L445-L453)

```java
private static HttpStatus statusOf(AdmissionRejectedException.Reason reason) {
    return switch (reason) {
        case INVALID_CALLER -> HttpStatus.UNAUTHORIZED;
        case PERMISSION_DENIED -> HttpStatus.FORBIDDEN;
        case IDEMPOTENCY_CONFLICT, SESSION_IDLE -> HttpStatus.CONFLICT;
        case QUEUE_FULL, SESSION_BUSY -> HttpStatus.TOO_MANY_REQUESTS;
        case RATE_LIMITED, BUDGET_EXHAUSTED -> HttpStatus.TOO_MANY_REQUESTS;
        case QUOTA_UNAVAILABLE -> HttpStatus.SERVICE_UNAVAILABLE;
        case SHUTTING_DOWN -> HttpStatus.SERVICE_UNAVAILABLE;
```

按状态码分组处理，不要无差别每秒重发原消息：
- `401` / `403`：`INVALID_CALLER`、`PERMISSION_DENIED`，先修正调用者身份或授权。
- `409`：`IDEMPOTENCY_CONFLICT` 是两次陈述对不上（重试时内容变了），先核对意图；`SESSION_IDLE` 见下方说明。
- `429`：`QUEUE_FULL`（队列满）、`SESSION_BUSY`（会话忙）、`RATE_LIMITED`（限流）、`BUDGET_EXHAUSTED`（预算耗尽）——让用户知道当前暂时排不进去或受限；预算耗尽不是等一秒重试能解决的。
- `503`：`QUOTA_UNAVAILABLE`（配额不可用）、`SHUTTING_DOWN`（正在优雅停机、停止受理）。

| 看见的迹象 | 手里已经知道什么 | 下一步先查哪里 |
| --- | --- | --- |
| 回执里有 `runId = R`，重复为真 | 定位到已有工作 R | 拿 R 查执行状态 |
| 回执始终没回来 | 不知道服务端是否已登记 | 找原请求标识与原内容确认 |
| 明确返回 `409` 冲突 | 本次请求不能按当前参数受理 | 看具体错误原因，不猜原运行终态 |

<details>
<summary>这里的 409 就一定等于「请求标识被复用」吗？</summary>

不一定。同一个 `case` 里的 `SESSION_IDLE` 也映射到 `HttpStatus.CONFLICT`：会话当前空闲，而请求的繁忙策略是「仅忙时接受」（只在忙时才受理并入），空闲时反而拒绝。状态码适合第一层分组，给用户什么提示还要看具体原因（`code`）。下一组繁忙策略里会看到，「没有正在做的事」有时确实就是拒绝条件。

</details>

## HTTP 入口和 Java 入口是两套执行逻辑吗？

不是，HTTP 入口只是内核受理路径外的一层翻译：

[AgentEndpoints.sendMessage](../../../../holdfast-web/src/main/java/io/github/ggbnffj/holdfast/web/internal/AgentEndpoints.java#L189-L192)

```java
BusyPolicy policy = busyPolicy(whenBusy);
AgentSession session = openSession(id, caller);
RunHandle handle = session.send(new Message(text, idempotencyKey, policy));
return admission(handle);
```

倒数第二行仍是 `session.send`：控制器把 `whenBusy`、正文 `text` 和幂等键 `idempotencyKey` 翻成 `Message`，再把返回的 `RunHandle` 经 `admission` 翻成 HTTP 响应。两个入口共用同一套调度逻辑。

页面要显示真正的「已完成」，下一步应拿 `runId` 去[查看运行状态](../../../../holdfast-web/src/main/java/io/github/ggbnffj/holdfast/web/internal/AgentEndpoints.java#L224-L230)。若连这个端点都找不到，先查[默认关闭的测试](../../../../holdfast-web/src/test/java/io/github/ggbnffj/holdfast/web/WebEndpointsDisabledTest.java#L28)确认内置端点是否启用，无需先排查模型。

## 一个测试同时检查「进」和「出」两个方向

下面用例既查响应字段映射，也截获传给会话的参数：

[WebEndpointsTest · 一次发送穿过控制器的往返](../../../../holdfast-web/src/test/java/io/github/ggbnffj/holdfast/web/WebEndpointsTest.java#L169-L176)

```java
assertThat(response.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
JsonNode body = json(response);
assertThat(body.path("runId").asText()).isEqualTo("r1");
assertThat(body.path("queuePosition").asInt()).isEqualTo(2);
assertThat(body.path("duplicate").asBoolean()).isFalse();
ArgumentCaptor<Message> message = ArgumentCaptor.forClass(Message.class);
verify(session).send(message.capture());
assertThat(message.getValue()).isEqualTo(new Message(QUESTION, REQUEST_ID, BusyPolicy.STEER));
```

- **由内向外**：假回执里的 `r1` 和 `2` 被送到浏览器能读的 `runId`、`queuePosition` 字段，状态码是 `202 ACCEPTED`，`duplicate` 为 `false`。
- **由外向内**：用 `ArgumentCaptor` 把传给 `session` 的 `Message` 截下来，确认正文、`REQUEST_ID` 和繁忙策略 `STEER`（插话）没丢也没改错。

若漏传请求标识，首次响应照样可能是 `202`，`r1` 和 `2` 也全对，直到网络重试因为没有幂等键新建运行时才会露馅。

## 重复受理测试：只把回执的 duplicate 改成 true

上一个用例 `duplicate` 是 `false`，这里只改成 `true`，其余条件不变：

[WebEndpointsTest · shouldReturnOkForARepeatedAdmission](../../../../holdfast-web/src/test/java/io/github/ggbnffj/holdfast/web/WebEndpointsTest.java#L181-L189)

```java
when(handle.runId()).thenReturn(RUN_ID);
when(handle.duplicate()).thenReturn(true);
when(session.send(any(Message.class))).thenReturn(handle);

ResponseEntity<String> response = post("/agent/sessions/s1/messages",
        Map.of("text", QUESTION), CALLER, REQUEST_ID);

assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
assertThat(json(response).path("duplicate").asBoolean()).isTrue();
```

这里没有真的让模型工作两次，而是用替身指定回执，单独证明控制器会把 `duplicate = true` 翻成 `200 OK` 且 JSON `duplicate` 为 `true`。要证明两次提交确实落在同一运行，得看内核层[真正比对运行编号的用例](../../../../holdfast-core/src/test/java/io/github/ggbnffj/holdfast/internal/runtime/AdmissionTest.java#L95-L113)。两个测试各回答了一半。

```bash
mvn -pl holdfast-web -am -Dsurefire.failIfNoSpecifiedTests=false "-Dtest=WebEndpointsTest#shouldReturnOkForARepeatedAdmission" test
```

<details>
<summary>假如原运行最终失败，第二次收到 200 会矛盾吗？</summary>

不会。找回旧回执这个动作成功了，原业务执行却可以失败。界面先把临时消息关联到原 `runId`，再用查到的运行状态更新它；不要先画一个绿色成功气泡，等出错后再让用户猜两条记录的关系。

</details>

## 重试时只改了一个字，为什么不能沿用旧编号？

手机以某个请求标识发出「周五」，用户马上改口要「周六」。应用保留着那张没收到回执的请求卡，若沿用旧 `requestId` 只改正文，业务意图已经变了、请求标识却没变——这不再是重试，而是冲突。

```mermaid
flowchart TB
  A["提交周五"] --> B["已有请求标识"]
  B -->|仍是周五| C["符合复用条件时返回原编号"]
  B -->|换成周六| D["冲突，不能把旧结果冒充新请求"]
```

**先判断：** 如果认为「服务端只要认得这把键，就应无条件返回旧回执」，就会猜控制器接到冲突异常时也走 `200` 分支。对应断言如下（故意写错的教学反例，不参与工程编译）：

```java
// 教学反例：下面是待检验的猜想，不是项目断言
assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
```

运行下方原测试，或查看[原测试对应位置](../../../../holdfast-web/src/test/java/io/github/ggbnffj/holdfast/web/WebEndpointsTest.java#L208-L215)中的真实断言，对比冲突异常对应的实际状态码（原测试不包含上面的反例）。

```bash
mvn -pl holdfast-web -am -Dsurefire.failIfNoSpecifiedTests=false "-Dtest=WebEndpointsTest#shouldReportAnIdempotencyConflict" test
```

<details>
<summary>核对结果：拿到冲突直接生成一把新键重发，安全吗？</summary>

[WebEndpointsTest · shouldReportAnIdempotencyConflict](../../../../holdfast-web/src/test/java/io/github/ggbnffj/holdfast/web/WebEndpointsTest.java#L209-L216)

```java
when(session.send(any(Message.class))).thenThrow(new AdmissionRejectedException(
        AdmissionRejectedException.Reason.IDEMPOTENCY_CONFLICT, "冲突"));

ResponseEntity<String> response = post("/agent/sessions/s1/messages",
        Map.of("text", QUESTION), CALLER, REQUEST_ID);

assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
assertThat(json(response).path("code").asText()).isEqualTo("IDEMPOTENCY_CONFLICT");
```

测试让会话替身明确抛出重复键内容冲突异常，直接测异常到 HTTP 的翻译：状态码是 `409 CONFLICT`，对外 `code` 是 `"IDEMPOTENCY_CONFLICT"`。页面可据此提示用户核对原意图，而不是和「服务器忙，请稍后重试」混成一句去盲目重试。

注意替身已经指定抛异常，本用例证明不了内核或存储具体怎样比较两份请求。真正作冲突判断的位置要看[换一句话的受理测试](../../../../holdfast-core/src/test/java/io/github/ggbnffj/holdfast/internal/runtime/AdmissionTest.java#L132-L143)，并看模型请求数有没有多出来。入口翻译和内核判断分开测，失败时才能快速缩小范围。

拿到冲突直接换新键**不一定安全**：用户若只想知道原「周五」有没有完成，换键可能多建一次工作；若确实要改成「周六」，应显式选择更正、追加或取消旧意图等业务动作，不能把语义交给网络重试逻辑决定。

另外，原样重发（200）与内容冲突（409）都可能发生在原运行仍在排队时，所以无论收到哪个都不能据此猜原运行执行到了哪一步。

</details>

## 哪个断言能直接推翻「200 就表示成功完成」？

<details>
<summary>展开核对</summary>

看[首次受理和重复受理的测试](../../../../holdfast-web/src/test/java/io/github/ggbnffj/holdfast/web/WebEndpointsTest.java#L160-L192)，把状态码与 `duplicate` 一起读：首次是 `202` + `false`，重复是 `200` + `true`。`admission` 只看 `duplicate()` 不查运行状态——识别出它是旧请求，和它已经做完，是两个独立判断。

</details>


## 口述总结

这篇纠正「接口回 200 就是做完了」的直觉。HTTP 入口给的是受理回执：新建运行回 202，命中幂等复用旧运行回 200，状态码只看 duplicate 标记，跟运行结局无关。查结果要用 viewRun 去读运行状态。重试时想复用旧运行，requestId 和输入内容都必须和原来一模一样，改一个字都可能报冲突或当成新意图。所以前端拿到回执只代表后台记下了这笔请求，后面该查状态就接着查，不能把回执当最终答案直接展示。

---

[← 启动装配](03-启动装配与配置校验.md)　·　[返回目录](../README.md)　·　[请求路由 →](05-请求路由与配置版本.md)

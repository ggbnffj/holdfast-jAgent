# 同一个请求，第一次回 202，第二次回 200，做完了吗？

接入时很容易写出这样的前端：202 显示「处理中」，下一次收到 200 就显示「已完成」。要判断对不对，不必先把 HTTP 规范背一遍。看看项目拿什么决定这个状态码。

## 先写出你最担心的一次重试

假设用户在手机上发出「写一条备注」，刚好走进电梯。服务器已经收到了，手机却没等到响应。用户走出电梯，应用把本次发送重试了一遍。这时人真正需要的是找回第一次的进度，而不是启动第二次写入。

想象你在审查前端代码，看见一句「返回成功就追加一条新的已完成消息」。这句话里有两次跳跃：服务器接收了一次 HTTP 请求，就一定新建了一条工作吗？即使真的新建了，用户想要的那件事现在就做好了吗？

| 已知现场 | 第二个响应可能是什么 | 客户端还该做什么 |
| --- | --- | --- |
| 原运行仍排队，原样重发 | 200，重复 | 沿原编号继续等 |
| 原运行已经结束，原样重发 | 200，重复 | 查原编号的最终状态 |
| 同一请求标识却改了正文 | 冲突 | 先核对是否把新意图误发成重试 |

## 把控制器翻到返回的地方

[AgentEndpoints.admission](../../../../holdfast-web/src/main/java/io/github/ggbnffj/holdfast/web/internal/AgentEndpoints.java#L362-L366)

```java
private static ResponseEntity<AdmissionBody> admission(RunHandle handle) {
    HttpStatus status = handle.duplicate() ? HttpStatus.OK : HttpStatus.ACCEPTED;
    return ResponseEntity.status(status)
            .body(new AdmissionBody(handle.runId().value(), handle.queuePosition(), handle.duplicate()));
}
```

条件只有一个：`duplicate()`。它在问「这次受理是不是命中了已有的运行」。没有查最终结果，也没看工具是不是已经执行。

假设第一次回执没送到，浏览器用相同请求标识和相同内容重发。旧运行还在排队，这时拿到 200 完全合理。两个回执里都可以是同一个 `runId`。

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

## 找那一段真正查询结果的代码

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

这次调用的是 `client.run`。前面组回执的时候，有没有这句查询？没有。输入也换了，原来需要正文，现在要的是已知的编号。接着还拿运行所属的会话和调用者去打开会话。只知道一个编号，并不意味着这份业务数据就应当交给你。

在调试器里做一个很快的检查：先在返回受理信息的位置停住，展开响应里有哪些值。能看到运行编号、排队位置和是否重复，看不到最后一句助手回答。也就是说，即使你想从这份对象里直接推断写没写成功，当前就没提供这份证据。

<details>
<summary>如果回执上前面排着零条工作，能否直接显示完成？</summary>

即使前面确实没有人，也可能只是轮到它、还没有开始做。回到 [手动执行器实验](../00-起步/00-怎么学.md)，把「无人排在我前面」和「我的工作已经交卷」写在不同的格子里。前者是相对位置，后者是运行状态。

</details>

## 把一次重试的前端状态画完整

假如你要把这条接口交给同事，最容易误导人的字段名是「成功」。到底是谁成功，成功做了什么？在这条链路里，成功把消息交给服务端、成功识别旧请求、成功生成回答，三个时刻都可以相隔很远。

先写一个只会处理两种成功状态的页面。第一次超时，第二次收到 200，前端立刻画上绿色对勾。这时原运行可能由于模型不可用而失败。用户点进详情看到失败，返回列表又看到成功。两个页面都能拿出自己收到的证据，却在回答不同的问题。

[AgentEndpoints · 同样没有新回执，控制器还区分了哪些原因](../../../../holdfast-web/src/main/java/io/github/ggbnffj/holdfast/web/internal/AgentEndpoints.java#L445-L453)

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

重新设计界面时，把那枚绿色对勾留给终态。回执回来只保存运行编号，下一次用它查进度。上面出现的拒绝分支走另一条路。比如收到冲突，先查请求是不是在重试时变了；收到繁忙，先让用户知道当前工作暂时排不进去。一个是两次陈述对不起来，另一个是此时不能再接。无差别地把原消息每秒重发一次，都不能真正解决问题。

| 看见的迹象 | 手里已经知道什么 | 下一步先查哪里 |
| --- | --- | --- |
| 回执里有 R，重复为真 | 定位到已有工作 | 拿 R 查执行状态 |
| 回执始终没回来 | 不知道服务端是否已登记 | 找原请求标识与原内容 |
| 明确返回冲突 | 本次请求不能按原意受理 | 看错误原因，不猜测原运行终态 |

<details>
<summary>这里 409 就一定等于「请求标识被复用了」吗？</summary>

读同一个 case 里的第二个名字，会话空闲而请求只允许忙时接受，也可能映射到 409。状态码适合做第一层分组，提示用户怎么修改，仍然需要知道具体理由。等到下一组讲繁忙策略，你会看到「没有正在做的事」有时也确实值得拒绝。

</details>

## HTTP 和 Java 是两套执行逻辑吗？

[AgentEndpoints.sendMessage](../../../../holdfast-web/src/main/java/io/github/ggbnffj/holdfast/web/internal/AgentEndpoints.java#L189-L192)

```java
BusyPolicy policy = busyPolicy(whenBusy);
AgentSession session = openSession(id, caller);
RunHandle handle = session.send(new Message(text, idempotencyKey, policy));
return admission(handle);
```

看倒数第二行，还是前面学过的 `session.send`。控制器把请求里的内容和策略翻成 Java 消息，再把同一份回执翻译成 HTTP。两个入口共用一套调度逻辑。

如果你的页面真的要显示「已完成」，下一步应该用回执里的运行编号去 [查看运行状态](../../../../holdfast-web/src/main/java/io/github/ggbnffj/holdfast/web/internal/AgentEndpoints.java#L224-L230)。要是项目连这个端点都找不到，先查 [默认关闭的测试](../../../../holdfast-web/src/test/java/io/github/ggbnffj/holdfast/web/WebEndpointsDisabledTest.java#L28)，别急着查模型。

## 一个测试里其实有两个方向要查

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

上半截由内向外：把假回执里的 r1 和 2 送到浏览器能读的字段。下半截由外向内：把传给会话的消息截下来，看正文、请求标识和繁忙策略有没有丢。若把请求标识漏掉，首次响应照样可能是 202，直到网络重试才会露馅。

## 只换一个回执字段

先找到准备替身的语句。上一个用例里 duplicate 返回 false，这里改成 true。还没看断言之前，试着给状态码和响应正文各写一个期望。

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

这里没有真的让模型工作两次。测试用替身直接指定回执，让你能单独证明控制器会怎样翻译它。如果还想证明两次提交确实落在同一运行，去看 [真正比对运行编号的用例](../../../../holdfast-core/src/test/java/io/github/ggbnffj/holdfast/internal/runtime/AdmissionTest.java#L95-L113)。这两个测试各回答了一半。

```bash
mvn -pl holdfast-web -am -Dsurefire.failIfNoSpecifiedTests=false "-Dtest=WebEndpointsTest#shouldReturnOkForARepeatedAdmission" test
```

<details>
<summary>假如原运行最终失败，第二次收到 200 会矛盾吗？</summary>

不会。找回旧回执这个动作成功了，原业务执行却可以失败。界面可以先把临时消息关联到原编号，再用运行状态更新它。不要先创建一条绿色成功气泡，等出错后再让用户猜两条记录有什么关系。

</details>

## 重试时只改了一个字，为什么界面不能再沿用旧编号？

手机发出「周五」，用户马上发现应该是「周六」。应用还保留着那张没收到回执的请求卡。开发者想了一下：「反正是重试按钮，就沿用之前的编号。」这个操作改变了意图，却没改变请求标识。

```mermaid
flowchart TB
  A["提交周五"] --> B["已有请求标识"]
  B -->|仍是周五| C["符合复用条件时返回原编号"]
  B -->|换成周六| D["冲突，不能把旧结果冒充新请求"]
```

**先预测。** 如果服务端知道这把键，就应该无条件返回旧回执。先猜控制器接到冲突异常时是否也会走 200 分支。

```java
// 教学反例：下面是待检验的猜想，不是项目断言
assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
```

在仓库根目录复跑下方命令对应的原用例，或[在测试里定位这一步](../../../../holdfast-web/src/test/java/io/github/ggbnffj/holdfast/web/WebEndpointsTest.java#L208-L215)。在第 215 行附近停下，先算实际值。命令运行原测试，不含上面的反例。

```bash
mvn -pl holdfast-web -am -Dsurefire.failIfNoSpecifiedTests=false "-Dtest=WebEndpointsTest#shouldReportAnIdempotencyConflict" test
```

<details>
<summary>核对结果：拿到冲突直接生成一把新键，安全吗？</summary>

[WebEndpointsTest · shouldReportAnIdempotencyConflict](../../../../holdfast-web/src/test/java/io/github/ggbnffj/holdfast/web/WebEndpointsTest.java#L209-L216)

```java
when(session.send(any(Message.class))).thenThrow(new AdmissionRejectedException(
        AdmissionRejectedException.Reason.IDEMPOTENCY_CONFLICT, "冲突"));

ResponseEntity<String> response = post("/agent/sessions/s1/messages",
        Map.of("text", QUESTION), CALLER, REQUEST_ID);

assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
assertThat(json(response).path("code").asText()).isEqualTo("IDEMPOTENCY_CONFLICT");
```

往上看，测试让会话替身明确抛出重复键内容冲突。这里直接测异常怎么变成 HTTP 响应。状态码是冲突，对外原因也指出了是哪一种冲突。这使页面可以提示用户核对原意图，而不是把这次失败和「服务器忙，请稍后重试」混成一句话。

一个容易忽略的分界：替身已经指定会抛出异常，所以这个测试本身并不能证明具体存储如何比较两份请求。要找到真正作出冲突判断的那个位置，还得走进 [换一句话的受理测试](../../../../holdfast-core/src/test/java/io/github/ggbnffj/holdfast/internal/runtime/AdmissionTest.java#L132-L143)，看模型请求数有没有多出来。入口翻译和内核判断分开做实验，失败时才能快速缩小范围。

不一定。若用户只想知道原来那笔有没有完成，换键就可能多建一次工作。若他确实要把周五改成周六，应显式选择更正、追加或取消旧意图，不能把语义交给网络重试逻辑决定。

把两张回执放在一起：原样重发和内容冲突可能发生在同一笔工作仍在排队的时候，所以无论返回 200 还是冲突，都不能据此猜原任务已经执行到哪里。

</details>

## 哪个断言能直接推翻「200 就表示成功完成」？

<details>
<summary>展开核对</summary>

看 [首次受理和重复受理](../../../../holdfast-web/src/test/java/io/github/ggbnffj/holdfast/web/WebEndpointsTest.java#L160-L192)，把状态码旁边的 duplicate 字段一起读。再想起开篇那个还没开始的运行：识别出它是旧的，和它做完了，是两个判断。

</details>

---

[← 启动装配](03-启动装配.md)　·　[课程目录](../README.md)　·　[按场景路由 →](05-按场景路由.md)

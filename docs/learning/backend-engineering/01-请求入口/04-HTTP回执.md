# 同一个请求，第一次回 202，第二次回 200，做完了吗？

接入时很容易写出这样的前端：202 显示「处理中」，下一次收到 200 就显示「已完成」。要判断对不对，不必先把 HTTP 规范背一遍。看看项目拿什么决定这个状态码。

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

**哪个断言能直接推翻「200 就表示成功完成」？**

<details>
<summary>展开核对</summary>

看 [首次受理和重复受理](../../../../holdfast-web/src/test/java/io/github/ggbnffj/holdfast/web/WebEndpointsTest.java#L160-L192)，把状态码旁边的 duplicate 字段一起读。再想起开篇那个还没开始的运行：识别出它是旧的，和它做完了，是两个判断。

</details>

---

[← 启动装配](03-启动装配.md)　·　[课程目录](../README.md)　·　[按场景路由 →](05-按场景路由.md)

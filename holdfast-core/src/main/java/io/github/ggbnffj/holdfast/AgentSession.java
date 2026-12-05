package io.github.ggbnffj.holdfast;

import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.SessionId;

import java.util.List;

/**
 * 门面：一个会话，运行的容器。
 *
 * 职责说明：
 * 宿主通过它向会话发送消息、按序号增量读取条目。同一会话同一时刻只有一个运行在执行，
 * 后到的消息排队，等当前运行结束后依次执行。
 *
 * @author liushuo
 * @date 2026/12/05
 */
public interface AgentSession {

    /**
     * 会话标识，之后可以用它重新打开这个会话。
     *
     * @return 会话标识
     */
    SessionId sessionId();

    /**
     * 发送一条消息：内核把它受理为排队中的运行，立即返回运行句柄，不等待执行权。
     * 用户输入在持有者获得执行权之后才落成条目，所以受理后立刻读条目读不到它；客户端要自己回显刚发出的消息。
     *
     * @param message 消息
     * @return 运行句柄
     * @throws IllegalArgumentException 消息不合法
     */
    RunHandle send(Message message);

    /**
     * 按序号增量读取条目：返回顺序号大于 afterSeq 的全部条目。
     *
     * @param afterSeq 已读到的顺序号，从头读时传 0
     * @return 条目列表，按顺序号升序
     */
    List<Entry> entries(long afterSeq);
}

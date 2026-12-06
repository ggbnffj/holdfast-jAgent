package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.AgentSession;
import io.github.ggbnffj.holdfast.Message;
import io.github.ggbnffj.holdfast.RunHandle;
import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.SessionId;
import io.github.ggbnffj.holdfast.port.SessionRecord;

import java.util.List;
import java.util.Objects;

/**
 * 会话的默认实现：绑着一个会话记录，受理与读取都转给内核。
 *
 * 职责说明：
 * 会话记录在打开或创建时读出，之后不再变：会话标识、智能体键与归属引用都是创建时定下的。
 * 发消息只是受理，立即返回句柄；读条目按顺序号增量读取已经落库的部分。
 *
 * @author liushuo
 * @date 2026/12/05
 */
final class DefaultAgentSession implements AgentSession {

    /** 受理与读取经过的内核。 */
    private final Kernel kernel;

    /** 打开时读到的会话记录。 */
    private final SessionRecord record;

    /**
     * 用内核与会话记录构造。
     *
     * @param kernel 内核
     * @param record 会话记录
     */
    DefaultAgentSession(Kernel kernel, SessionRecord record) {
        this.kernel = Objects.requireNonNull(kernel, "内核不能为空");
        this.record = Objects.requireNonNull(record, "会话记录不能为空");
    }

    /**
     * 会话标识。
     *
     * @return 会话标识
     */
    @Override
    public SessionId sessionId() {
        return record.sessionId();
    }

    /**
     * 发一条消息：受理为排队中的运行，不等待执行权。
     *
     * @param message 消息
     * @return 运行句柄
     */
    @Override
    public RunHandle send(Message message) {
        Objects.requireNonNull(message, "消息不能为空");
        return kernel.admit(record, message.text(), message.requestId(), message.whenBusy());
    }

    /**
     * 按顺序号增量读取条目。
     *
     * @param afterSeq 顺序号下界，只返回比它大的条目
     * @return 条目列表，按顺序号升序
     */
    @Override
    public List<Entry> entries(long afterSeq) {
        return kernel.store().entries(record.sessionId(), afterSeq);
    }
}

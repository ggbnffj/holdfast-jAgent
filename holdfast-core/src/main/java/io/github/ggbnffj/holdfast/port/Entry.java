package io.github.ggbnffj.holdfast.port;

import java.util.Objects;

/**
 * 条目：会话里一条只追加的事实记录。
 *
 * 职责说明：
 * 条目的全体是事实源。顺序号由当前持有者在会话内分配，连续且没有空洞，可以直接当事件流的续传游标。
 * 回合序号标明这条事实属于第几个回合，不属于任何回合的生命周期条目记为 0。
 *
 * 约束说明：
 * 条目只追加，从不原地修改。要表达某段历史不再给模型看，用摘要条目、编辑条目或重置。
 *
 * @param sessionId 所属会话
 * @param runId     产生它的运行
 * @param seq       会话内的顺序号，从 1 起
 * @param turnNo    回合序号，不属于任何回合时为 0
 * @param nodeId    所属的编排节点或阶段标识，非编排条目为空
 * @param payload   内容
 * @author liushuo
 * @date 2026/12/05
 */
public record Entry(SessionId sessionId, RunId runId, long seq, int turnNo, String nodeId, EntryPayload payload) {

    /** 顺序号从 1 起，没有 0 号条目。 */
    private static final long FIRST_SEQ = 1L;
    /** 不属于任何回合的条目所用的回合序号。 */
    private static final int NO_TURN = 0;
    /** 顺序号小于 1 时报告的原因。 */
    private static final String BAD_SEQ = "顺序号从 1 起，实际是 ";
    /** 回合序号为负数时报告的原因。 */
    private static final String BAD_TURN = "回合序号不能为负数，实际是 ";
    /** 节点标识为空白时报告的原因。 */
    private static final String BLANK_NODE = "节点标识不能为空白";

    /**
     * 校验各组成部分存在，顺序号与回合序号不越界，节点标识非空白。
     */
    public Entry {
        Objects.requireNonNull(sessionId, "会话标识不能为空");
        Objects.requireNonNull(runId, "运行标识不能为空");
        Objects.requireNonNull(payload, "条目内容不能为空");
        if (seq < FIRST_SEQ) {
            throw new IllegalArgumentException(BAD_SEQ + seq);
        }
        if (turnNo < NO_TURN) {
            throw new IllegalArgumentException(BAD_TURN + turnNo);
        }
        if (nodeId != null && nodeId.isBlank()) {
            throw new IllegalArgumentException(BLANK_NODE);
        }
    }

    /**
     * 一条不属于任何编排节点或阶段的条目。
     *
     * @param sessionId 所属会话
     * @param runId     产生它的运行
     * @param seq       会话内的顺序号，从 1 起
     * @param turnNo    回合序号，不属于任何回合时为 0
     * @param payload   内容
     */
    public Entry(SessionId sessionId, RunId runId, long seq, int turnNo, EntryPayload payload) {
        this(sessionId, runId, seq, turnNo, null, payload);
    }

    /**
     * 条目类型，由内容决定。
     *
     * @return 条目类型
     */
    public EntryType type() {
        return payload.type();
    }
}

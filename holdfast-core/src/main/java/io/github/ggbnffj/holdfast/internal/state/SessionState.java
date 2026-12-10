package io.github.ggbnffj.holdfast.internal.state;

import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.EntryPayload;
import io.github.ggbnffj.holdfast.port.EntryType;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.SessionId;

import java.util.ArrayList;
import java.util.List;

/**
 * 持有者的会话状态：获权时读一次条目，之后在内存里维护。
 *
 * 职责说明：
 * 顺序号由持有者在内存里分配：从已落库的最大顺序号起逐个加一，提交顺序就是顺序号顺序，没有空洞。
 * 条目先提出、后确认：提出的条目带着拟定的顺序号进过闸提交，提交成功才确认进内存视图；
 * 提交不成功就随持有者一起作废，所以内存视图与落库的事实始终一致。
 *
 * 约束说明：
 * 属于内核内部，不在公开面上，供运行层使用。
 *
 * @author liushuo
 * @date 2026/12/05
 */
public final class SessionState {

    /** 一问一答一次最多提出三个条目，待确认列表按这个容量起步。 */
    private static final int PROPOSED_CAPACITY = 4;

    /** 顺序号逐个加一的步长。 */
    private static final long FIRST_SEQ = 1L;

    /** 会话标识。 */
    private final SessionId sessionId;

    /** 已落库并确认的条目，按顺序号升序。 */
    private final List<Entry> entries;

    /** 已提出但还没有确认的条目。 */
    private final List<Entry> proposed;

    /** 已提出的最大顺序号，没有提出时等于已落库的最大顺序号。 */
    private long proposedSeq;

    /**
     * 用会话标识与已落库的条目构造。
     *
     * @param sessionId 会话标识
     * @param stored    获权时读到的条目
     */
    private SessionState(SessionId sessionId, List<Entry> stored) {
        this.sessionId = sessionId;
        this.entries = new ArrayList<>(stored);
        this.proposed = new ArrayList<>(PROPOSED_CAPACITY);
        for (Entry entry : stored) {
            proposedSeq = Math.max(proposedSeq, entry.seq());
        }
    }

    /**
     * 获权时读一次条目存储，建立内存视图。
     *
     * @param sessionId 会话标识
     * @param stored    条目存储里的全部条目
     * @return 会话状态
     */
    public static SessionState load(SessionId sessionId, List<Entry> stored) {
        return new SessionState(sessionId, stored);
    }

    /**
     * 会话创建条目是否已经落库。
     *
     * @return 已落库时为 true
     */
    public boolean sessionCreated() {
        return entries.stream().anyMatch(entry -> entry.type() == EntryType.SESSION_CREATED);
    }

    /**
     * 已确认的条目。
     *
     * @return 条目的不可变副本，按顺序号升序
     */
    public List<Entry> entries() {
        return List.copyOf(entries);
    }

    /**
     * 提出一条条目：分配下一个顺序号，但还不进内存视图。
     *
     * @param runId   产生它的运行
     * @param turnNo  回合序号，不属于任何回合时传 0
     * @param payload 内容
     * @return 带拟定顺序号的条目
     */
    public Entry propose(RunId runId, int turnNo, EntryPayload payload) {
        return propose(runId, turnNo, null, payload);
    }

    /**
     * 提出一条属于某个编排阶段或节点的条目：分配下一个顺序号，但还不进内存视图。
     *
     * @param runId   产生它的运行
     * @param turnNo  回合序号，不属于任何回合时传 0
     * @param nodeId  阶段或节点标识，普通条目为空
     * @param payload 内容
     * @return 带拟定顺序号与阶段标识的条目
     */
    public Entry propose(RunId runId, int turnNo, String nodeId, EntryPayload payload) {
        proposedSeq += FIRST_SEQ;
        Entry entry = new Entry(sessionId, runId, proposedSeq, turnNo, nodeId, payload);
        proposed.add(entry);
        return entry;
    }

    /**
     * 确认提出的全部条目：进内存视图，拟定的顺序号成为事实。在过闸提交成功之后调用。
     */
    public void confirm() {
        entries.addAll(proposed);
        proposed.clear();
    }
}

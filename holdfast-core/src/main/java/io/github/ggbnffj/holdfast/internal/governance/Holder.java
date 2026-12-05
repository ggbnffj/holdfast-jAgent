package io.github.ggbnffj.holdfast.internal.governance;

import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.HolderToken;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.SessionId;

import java.time.Duration;
import java.util.List;
import java.util.Objects;

/**
 * 持有者：当前握有会话执行权的运行实例在这一个实例里的化身，也是唯一的写入口。
 *
 * 职责说明：
 * 拿到执行权之后由运行内核创建，之后这个运行的全部写入都经它提交。令牌只存在这里，
 * 编排策略与状态代码都碰不到它，所以不存在绕过令牌的写法。每次提交的第一句由存储做过闸并顺带续租。
 *
 * 约束说明：
 * 属于内核内部，不在公开面上，供运行层使用。
 *
 * @author liushuo
 * @date 2026/12/05
 */
public final class Holder {

    /** 执行存储。 */
    private final ExecutionStore store;

    /** 执行权所属的会话。 */
    private final SessionId sessionId;

    /** 持有者对应的运行。 */
    private final RunId runId;

    /** 获取执行权时写入会话行的令牌。 */
    private final HolderToken token;

    /** 每次提交顺带续租的时长。 */
    private final Duration lease;

    /**
     * 用存储、会话、运行、令牌与租约时长构造。
     *
     * @param store     执行存储
     * @param sessionId 会话标识
     * @param runId     运行标识
     * @param token     获取执行权时写入的令牌
     * @param lease     续租的时长
     */
    public Holder(ExecutionStore store, SessionId sessionId, RunId runId, HolderToken token, Duration lease) {
        this.store = Objects.requireNonNull(store, "执行存储不能为空");
        this.sessionId = Objects.requireNonNull(sessionId, "会话标识不能为空");
        this.runId = Objects.requireNonNull(runId, "运行标识不能为空");
        this.token = Objects.requireNonNull(token, "持有者令牌不能为空");
        this.lease = Objects.requireNonNull(lease, "租约时长不能为空");
    }

    /**
     * 过闸提交：存储先校验令牌并续租，再应用全部写入。
     *
     * @param writes 按顺序应用的写入
     * @return 过闸通过并全部写入时为 true；过闸不通过时为 false，写入全部作废
     */
    public boolean commit(List<ExecutionStore.Write> writes) {
        return store.commit(sessionId, runId, token, lease, writes);
    }
}

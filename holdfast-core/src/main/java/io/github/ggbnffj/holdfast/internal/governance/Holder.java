package io.github.ggbnffj.holdfast.internal.governance;

import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.HolderToken;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.SessionId;

import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.function.Consumer;

/**
 * 持有者：当前握有会话执行权的运行实例在这一个实例里的化身，也是唯一的写入口。
 *
 * 职责说明：
 * 拿到执行权之后由运行内核创建，之后这个运行的全部写入都经它提交。令牌只存在这里，
 * 编排策略与状态代码都碰不到它，所以不存在绕过令牌的写法。每次提交的第一句由存储做过闸并顺带续租；
 * 提交成功后再读一次运行行上的取消标志，跨实例取消即使广播丢失，也会在这一次提交上被发现。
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

    /** 提交成功后发现取消标志时的回调，没有回调时是空操作。 */
    private final Consumer<String> onCancelRequested;

    /** 运行遥测，用于记录提交耗时。 */
    private final CommitObserver observer;

    /** 纳秒到毫秒的换算。 */
    private static final long NANOS_PER_MILLI = 1_000_000L;

    /**
     * 用存储、会话、运行、令牌与租约时长构造，不关心取消标志。
     *
     * @param store     执行存储
     * @param sessionId 会话标识
     * @param runId     运行标识
     * @param token     获取执行权时写入的令牌
     * @param lease     续租的时长
     */
    public Holder(ExecutionStore store, SessionId sessionId, RunId runId, HolderToken token, Duration lease) {
        this(store, sessionId, runId, token, lease, reason -> {
        }, CommitObserver.NONE);
    }

    /**
     * 用存储、会话、运行、令牌、租约时长与取消回调构造。
     *
     * @param store             执行存储
     * @param sessionId         会话标识
     * @param runId             运行标识
     * @param token             获取执行权时写入的令牌
     * @param lease             续租的时长
     * @param onCancelRequested 提交成功后发现取消标志时的回调
     */
    public Holder(ExecutionStore store, SessionId sessionId, RunId runId, HolderToken token, Duration lease,
            Consumer<String> onCancelRequested) {
        this(store, sessionId, runId, token, lease, onCancelRequested, CommitObserver.NONE);
    }

    /**
     * 用存储、会话、运行、令牌、租约时长、取消回调与提交观察者构造。
     *
     * @param store             执行存储
     * @param sessionId         会话标识
     * @param runId             运行标识
     * @param token             获取执行权时写入的令牌
     * @param lease             续租的时长
     * @param onCancelRequested 提交成功后发现取消标志时的回调
     * @param observer          提交观察者
     */
    public Holder(ExecutionStore store, SessionId sessionId, RunId runId, HolderToken token, Duration lease,
            Consumer<String> onCancelRequested, CommitObserver observer) {
        this.store = Objects.requireNonNull(store, "执行存储不能为空");
        this.sessionId = Objects.requireNonNull(sessionId, "会话标识不能为空");
        this.runId = Objects.requireNonNull(runId, "运行标识不能为空");
        this.token = Objects.requireNonNull(token, "持有者令牌不能为空");
        this.lease = Objects.requireNonNull(lease, "租约时长不能为空");
        this.onCancelRequested = Objects.requireNonNull(onCancelRequested, "取消回调不能为空");
        this.observer = Objects.requireNonNull(observer, "提交观察者不能为空");
    }

    /**
     * 过闸提交：存储先校验令牌并续租，再应用全部写入；提交成功后再读一次取消标志。
     *
     * @param writes 按顺序应用的写入
     * @return 过闸通过并全部写入时为 true；过闸不通过时为 false，写入全部作废
     */
    public boolean commit(List<ExecutionStore.Write> writes) {
        long started = System.nanoTime();
        boolean committed;
        try {
            committed = store.commit(sessionId, runId, token, lease, writes);
        } catch (RuntimeException exception) {
            observer.observe(elapsedMillis(started), false);
            throw exception;
        }
        observer.observe(elapsedMillis(started), committed);
        if (committed) {
            publishAppends(writes);
            if (store.cancelRequested(runId)) {
                onCancelRequested.accept(null);
            }
        }
        return committed;
    }

    /**
     * 把已经提交的条目顺序号交给观察者，供跨实例唤醒使用。单条的失败不影响其他条目与后续逻辑。
     *
     * @param writes 已经提交的写入
     */
    private void publishAppends(List<ExecutionStore.Write> writes) {
        for (ExecutionStore.Write write : writes) {
            if (write instanceof ExecutionStore.AppendEntry append) {
                try {
                    observer.appended(sessionId, append.entry().seq());
                } catch (RuntimeException exception) {
                    // 唤醒只是加速器，失败不影响提交结果与后续条目。
                }
            }
        }
    }

    /**
     * 从单调时钟读出的纳秒间隔换算成毫秒，负数按 0 处理。
     *
     * @param startedNanos 开始时的纳秒读数
     * @return 耗时毫秒数
     */
    private static long elapsedMillis(long startedNanos) {
        long elapsed = System.nanoTime() - startedNanos;
        return elapsed <= 0L ? 0L : elapsed / NANOS_PER_MILLI;
    }
}

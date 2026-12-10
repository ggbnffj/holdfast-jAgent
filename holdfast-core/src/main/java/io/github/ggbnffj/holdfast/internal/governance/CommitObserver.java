package io.github.ggbnffj.holdfast.internal.governance;

import io.github.ggbnffj.holdfast.port.SessionId;

/**
 * 提交观察者：持有者在每次过闸提交后报告耗时、结果与新增条目的顺序号。
 *
 * 职责说明：
 * 由运行层注入，把存储提交延迟送给遥测，并在提交成功后驱动跨实例唤醒信号。没有接入遥测时用 NONE，
 * 不产生任何开销。放在治理层内部，避免治理层反向依赖运行层。
 *
 * 约束说明：
 * 实现必须立即返回，不得阻塞提交线程，也不得抛异常。
 *
 * @author liushuo
 * @date 2026/12/06
 */
@FunctionalInterface
public interface CommitObserver {

    /** 什么也不做的观察者。 */
    CommitObserver NONE = (durationMillis, committed) -> {
    };

    /**
     * 报告一次提交的结果。
     *
     * @param durationMillis 提交耗时毫秒数
     * @param committed      是否过闸成功
     */
    void observe(long durationMillis, boolean committed);

    /**
     * 报告一条已经提交的条目。默认什么也不做。
     *
     * @param sessionId 会话标识
     * @param seq       条目顺序号
     */
    default void appended(SessionId sessionId, long seq) {
    }
}

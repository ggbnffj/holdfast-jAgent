package io.github.ggbnffj.holdfast.internal.orchestration;

/**
 * 模型流的观察者：编排层把实时文本增量与空闲时刻交给运行层。
 *
 * 职责说明：
 * 模型每吐出一段文本就回调一次增量，模型暂时没有输出时按空闲周期回调一次。运行层在增量上推送事件、
 * 累积进度，在空闲时刻检查是否需要把进度落库，所以延迟落库不需要另建计时线程。
 *
 * 约束说明：
 * 回调在运行的线程上执行，实现不要阻塞。空闲周期为零表示不需要定时唤醒。
 *
 * @author liushuo
 * @date 2026/12/05
 */
public interface ModelStreamObserver {

    /**
     * 收到一段文本增量。
     *
     * @param text 文本增量
     */
    void onDelta(String text);

    /**
     * 距离下一次检查进度最久可以等多少毫秒。为零表示不需要定时唤醒。
     *
     * @return 空闲周期，毫秒
     */
    long idleMillis();

    /**
     * 模型暂时没有输出，给进度一次落库的机会。
     */
    void onIdle();

    /**
     * 运行是否已经请求取消。默认未取消；运行层实现返回真实令牌。
     *
     * @return 已请求取消时为 true
     */
    default boolean cancelled() {
        return false;
    }
}

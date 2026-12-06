package io.github.ggbnffj.holdfast.model.openai.internal;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * 延迟调度接缝：退避重试与等待许可的超时都经它安排。
 *
 * 职责说明：
 * 生产环境用 JDK 自带的延迟执行器；测试注入手动调度器，把时长记录下来并按需执行，
 * 这样退避与熔断的测试不依赖真实时延。
 *
 * 约束说明：
 * 属于内核内部，不在公开面上。零延迟的任务可以直接执行，也可以异步执行。
 *
 * @author liushuo
 * @date 2026/12/06
 */
@FunctionalInterface
public interface DelayScheduler {

    /**
     * 在延迟之后执行一个任务。
     *
     * @param delayMillis 延迟毫秒数
     * @param task        任务
     */
    void schedule(long delayMillis, Runnable task);

    /**
     * JDK 自带的延迟执行器实现。
     *
     * @return 调度器
     */
    static DelayScheduler system() {
        return (delayMillis, task) -> {
            if (delayMillis <= 0L) {
                task.run();
                return;
            }
            CompletableFuture.delayedExecutor(delayMillis, TimeUnit.MILLISECONDS).execute(task);
        };
    }
}

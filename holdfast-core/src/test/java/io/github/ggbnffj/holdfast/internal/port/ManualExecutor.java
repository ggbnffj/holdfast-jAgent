package io.github.ggbnffj.holdfast.internal.port;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.concurrent.Executor;

/**
 * 手动执行器：把任务攒起来，等测试显式调用时才在测试线程上执行。
 *
 * 职责说明：
 * 运行在后台执行，测试要拿到确定性的时机点。这个执行器不建线程，execute 只入队；
 * 测试在需要的时刻调用 runNext 或 runAll，于是受理、获权、提交的先后顺序完全由测试掌握。
 *
 * @author liushuo
 * @date 2026/12/05
 */
public final class ManualExecutor implements Executor {

    private final Deque<Runnable> tasks = new ArrayDeque<>();

    /**
     * 入队，不执行。
     *
     * @param command 任务
     */
    @Override
    public void execute(Runnable command) {
        tasks.addLast(command);
    }

    /**
     * 执行最早入队的一个任务。任务执行中又入队的任务排在后面。
     */
    public void runNext() {
        Runnable task = tasks.pollFirst();
        if (task != null) {
            task.run();
        }
    }

    /**
     * 反复执行，直到队列清空，包括执行过程中新入队的任务。
     */
    public void runAll() {
        while (!tasks.isEmpty()) {
            runNext();
        }
    }

    /**
     * 还有多少任务没执行。
     *
     * @return 待执行的任务数
     */
    public int pendingCount() {
        return tasks.size();
    }
}

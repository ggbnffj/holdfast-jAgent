package io.github.ggbnffj.holdfast.internal.governance;

import java.util.concurrent.Callable;
import java.util.concurrent.Future;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

/**
 * 工具执行器：把一次工具方法调用放到独立线程上，让运行的线程可以带超时等待。
 *
 * 职责说明：
 * 工具方法可能阻塞，运行线程无法自己中断它，所以每次调用交给一个守护线程，运行线程用限时等待收结果。
 * 每个运行同一时刻最多一个在途工具调用，所以线程数上限与每实例并发运行上限一致，不设等待队列；
 * 取不到线程时调用按失败回传模型，不阻塞运行。
 *
 * 约束说明：
 * 只用于工具方法本身；工具参数的解析、校验与结果规范化都在调用方完成。线程是守护线程，不阻止宿主进程退出。
 *
 * @author liushuo
 * @date 2026/12/06
 */
public final class ToolExecutor {

    /** 空闲线程保留的时长。 */
    private static final long KEEP_ALIVE_SECONDS = 60L;

    /** 工具线程名的前缀，出错时据此回溯。 */
    private static final String THREAD_NAME_PREFIX = "holdfast-tool-";

    /** 工具线程名的序号。 */
    private static final AtomicInteger THREAD_SEQUENCE = new AtomicInteger();

    /** 构造线程的方法引用，线程命名统一交给下面的工厂。 */
    private static final Function<Runnable, Thread> THREAD_CREATOR = Thread::new;

    /** 工具线程工厂：守护线程，带可回溯的名字。 */
    private static final ThreadFactory THREAD_FACTORY = runnable -> {
        Thread thread = THREAD_CREATOR.apply(runnable);
        thread.setName(THREAD_NAME_PREFIX + THREAD_SEQUENCE.incrementAndGet());
        thread.setDaemon(true);
        return thread;
    };

    /** 工具线程池，线程数上限就是同时可等待的工具调用数。 */
    private final ThreadPoolExecutor pool;

    /**
     * 用线程数上限构造。
     *
     * @param capacity 同时等待的工具调用数上限
     * @throws IllegalArgumentException 上限不是正数
     */
    public ToolExecutor(int capacity) {
        if (capacity < 1) {
            throw new IllegalArgumentException("工具线程数上限必须为正数");
        }
        this.pool = new ThreadPoolExecutor(0, capacity, KEEP_ALIVE_SECONDS, TimeUnit.SECONDS,
                new SynchronousQueue<>(), THREAD_FACTORY);
    }

    /**
     * 提交一次工具方法调用。
     *
     * @param task 调用任务
     * @param <T>  结果类型
     * @return 可以限时等待或取消的凭据
     * @throws java.util.concurrent.RejectedExecutionException 线程已用完
     */
    public <T> Future<T> submit(Callable<T> task) {
        return pool.submit(task);
    }
}

package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.port.RunId;

import java.lang.reflect.InvocationTargetException;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

/**
 * 实例级运行执行器：用信号量限制本实例同时执行的运行数，排队状态只留在存储里。
 *
 * 职责说明：
 * 平台线程模式是默认模式，用不带等待队列的线程池执行；虚拟线程模式必须显式开启，只在 JDK 21 及以上可用，
 * 配了却跑在 JDK 17 上时构造失败。两种模式共用同一个信号量，许可数就是每实例并发上限。
 * 受理调度时先取许可，取不到就不执行，运行保持排队中，等容量空出后由接力推进。
 *
 * 约束说明：
 * 执行器内部不保留等待队列：平台线程用 SynchronousQueue 直接交给空闲线程，虚拟线程每个任务一个线程，
 * 两者都不囤积任务，排队只发生在数据库里。平台线程池的上限不设固定值，因为归还许可发生在任务结束之前，
 * 固定上限会在这一刻拒绝新任务；真正的并发上限由信号量承担。
 * 许可由调用方在运行进入终态并释放执行权之后归还，同一个运行重复归还不产生多余许可。
 *
 * @author liushuo
 * @date 2026/12/05
 */
final class RunExecutor {

    /** 每实例并发运行上限的默认值。 */
    static final int DEFAULT_CAPACITY = 500;

    /** 虚拟线程模式要求的最低 JDK 版本。 */
    private static final int MIN_VIRTUAL_JDK = 21;

    /** 空闲的平台线程保留的时长。 */
    private static final long KEEP_ALIVE_SECONDS = 60L;

    /** 虚拟线程工厂在 JDK 21 里的方法名。 */
    private static final String VIRTUAL_FACTORY_METHOD = "newVirtualThreadPerTaskExecutor";

    /** 平台线程名的前缀，出错时据此回溯到执行器。 */
    private static final String THREAD_NAME_PREFIX = "holdfast-run-";

    /** 平台线程名的序号。 */
    private static final AtomicInteger THREAD_SEQUENCE = new AtomicInteger();

    /** 构造平台线程的方法引用，线程命名统一交给下面的工厂，不在别处自行创建线程。 */
    private static final Function<Runnable, Thread> THREAD_CREATOR = Thread::new;

    /** 平台线程工厂，给池里的每个线程一个可回溯的名字。 */
    private static final ThreadFactory THREAD_FACTORY = runnable -> {
        Thread thread = THREAD_CREATOR.apply(runnable);
        thread.setName(THREAD_NAME_PREFIX + THREAD_SEQUENCE.incrementAndGet());
        return thread;
    };

    /** 并发上限不是正数。 */
    private static final String CAPACITY_INVALID = "每实例并发运行上限必须为正数";

    /** 虚拟线程模式跑在 JDK 17 上。 */
    private static final String VIRTUAL_UNAVAILABLE = "虚拟线程模式需要 JDK " + MIN_VIRTUAL_JDK
            + " 及以上，当前运行在 JDK ";

    /** 平台线程池找不到虚拟线程工厂时记录的说明。 */
    private static final String VIRTUAL_FACTORY_FAILED = "当前 JDK 没有可用的虚拟线程工厂";

    /** 线程模式。 */
    private final ThreadMode mode;

    /** 并发上限，即信号量的许可数。 */
    private final int capacity;

    /** 任务的真实执行者，平台线程池或虚拟线程工厂，测试里可以是手动执行器。 */
    private final Executor delegate;

    /** 并发许可，取不到就表示本实例已经取满，不再取新运行。 */
    private final Semaphore permits;

    /** 已经取到许可、还没归还的运行。 */
    private final Set<RunId> holding = ConcurrentHashMap.newKeySet();

    /**
     * 按线程模式与并发上限构造，可以指定真实的执行者。
     *
     * @param mode            线程模式
     * @param maxConcurrentRuns 每实例并发运行上限
     * @param delegate        真实的执行者，为空时按线程模式创建
     * @throws IllegalArgumentException 并发上限不是正数
     * @throws IllegalStateException    虚拟线程模式跑在不支持的 JDK 上
     */
    RunExecutor(ThreadMode mode, int maxConcurrentRuns, Executor delegate) {
        this.mode = Objects.requireNonNull(mode, "线程模式不能为空");
        if (maxConcurrentRuns < 1) {
            throw new IllegalArgumentException(CAPACITY_INVALID);
        }
        if (mode == ThreadMode.VIRTUAL) {
            requireVirtualSupport();
        }
        this.capacity = maxConcurrentRuns;
        this.permits = new Semaphore(maxConcurrentRuns);
        this.delegate = delegate == null ? create(mode) : delegate;
    }

    /**
     * 取一个并发许可并把任务交给执行者，取不到许可时任务不执行。
     *
     * @param runId 运行标识，用来在归还许可时配对
     * @param task  运行尝试
     * @return 取到许可并交给执行者时为 true，实例已经取满时为 false
     * @throws RuntimeException 执行者拒绝任务时原样抛出，许可已经归还
     */
    boolean execute(RunId runId, Runnable task) {
        Objects.requireNonNull(runId, "运行标识不能为空");
        Objects.requireNonNull(task, "任务不能为空");
        if (!permits.tryAcquire()) {
            return false;
        }
        if (!holding.add(runId)) {
            permits.release();
            return false;
        }
        try {
            delegate.execute(task);
            return true;
        } catch (RuntimeException exception) {
            holding.remove(runId);
            permits.release();
            throw exception;
        }
    }

    /**
     * 归还一个运行占用的并发许可，同一个运行只归还一次。
     *
     * @param runId 运行标识
     */
    void release(RunId runId) {
        if (holding.remove(runId)) {
            permits.release();
        }
    }

    /**
     * 线程模式。
     *
     * @return 线程模式
     */
    ThreadMode mode() {
        return mode;
    }

    /**
     * 每实例并发运行上限。
     *
     * @return 并发上限
     */
    int capacity() {
        return capacity;
    }

    /**
     * 关闭真实的执行者。手动执行器这类测试替身不占线程，调用后什么也不做。
     */
    void shutdown() {
        if (delegate instanceof ExecutorService service) {
            service.shutdownNow();
        }
    }

    /**
     * 按线程模式创建真实的执行者。
     *
     * @param mode 线程模式
     * @return 平台线程池或虚拟线程工厂
     */
    private static Executor create(ThreadMode mode) {
        if (mode == ThreadMode.VIRTUAL) {
            return virtualThreads();
        }
        return new ThreadPoolExecutor(0, Integer.MAX_VALUE, KEEP_ALIVE_SECONDS, TimeUnit.SECONDS,
                new SynchronousQueue<>(), THREAD_FACTORY);
    }

    /**
     * 反射取虚拟线程工厂，这样内核仍然可以编译到 Java 17。
     *
     * @return 每个任务一个虚拟线程的执行者
     */
    private static Executor virtualThreads() {
        try {
            return (Executor) Executors.class.getMethod(VIRTUAL_FACTORY_METHOD).invoke(null);
        } catch (NoSuchMethodException | IllegalAccessException | InvocationTargetException exception) {
            throw new IllegalStateException(VIRTUAL_FACTORY_FAILED, exception);
        }
    }

    /**
     * 校验当前 JDK 支持虚拟线程模式。
     *
     * @throws IllegalStateException 当前 JDK 低于 21
     */
    private static void requireVirtualSupport() {
        int feature = Runtime.version().feature();
        if (feature < MIN_VIRTUAL_JDK) {
            throw new IllegalStateException(VIRTUAL_UNAVAILABLE + feature + "；请改用平台线程模式");
        }
    }
}

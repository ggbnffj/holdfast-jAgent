package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.internal.port.Clock;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.HolderToken;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.SessionId;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

/**
 * 租约心跳：实例内一个调度器巡检本实例持有的全部运行，逐个发带令牌条件的续租。
 *
 * 职责说明：
 * 运行尝试获权后登记，结束（终态、失去执行权或停机写回排队）后注销。调度器按配置周期取一份快照，
 * 把一个周期内要发的续租均匀摊开，交给少量工作线程执行。续租与模型输出无关：模型长时间没有输出时照常进行。
 * 影响行数为 0 说明令牌已经不属于本实例，立即发遥测并通知运行尝试自停。
 *
 * 约束说明：
 * 属于内核内部，不在公开面上。周期为零时只提供一次性的巡检方法，供测试或宿主手动驱动，不起线程。
 * 续租失败但抛出存储异常时只发遥测并记日志，不在这里重试，下一轮继续；是否停手由存储错误的姿态决定。
 *
 * @author liushuo
 * @date 2026/12/06
 */
final class LeaseHeartbeat {

    /** 心跳调度日志记录器，记录续租调用自身出错。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(LeaseHeartbeat.class);

    /** 续租调用放在少量工作线程上；所有内核实例共用这一组线程，按需创建。 */
    private static final int THREADS = 2;

    /** 心跳线程名前缀。 */
    private static final String THREAD_NAME_PREFIX = "holdfast-lease-";

    /** 心跳线程名的序号。 */
    private static final AtomicInteger THREAD_SEQUENCE = new AtomicInteger();

    /** 构造心跳线程的方法引用，线程命名统一交给下面的工厂。 */
    private static final Function<Runnable, Thread> THREAD_CREATOR = Thread::new;

    /** 心跳线程工厂：守护线程，带可回溯的名字。 */
    private static final ThreadFactory THREAD_FACTORY = runnable -> {
        Thread thread = THREAD_CREATOR.apply(runnable);
        thread.setName(THREAD_NAME_PREFIX + THREAD_SEQUENCE.incrementAndGet());
        thread.setDaemon(true);
        return thread;
    };

    /** 全进程共用的心跳调度器，线程在第一次排任务时才创建。 */
    private static final ScheduledThreadPoolExecutor SCHEDULER = sharedScheduler();

    /** 续租调用本身出错时记录的说明。 */
    private static final String RENEW_CRASHED = "续租调用出错，下一轮继续";

    /** 执行存储。 */
    private final ExecutionStore store;

    /** 时钟，只用于遥测事件的时刻。 */
    private final Clock clock;

    /** 每次续租的时长。 */
    private final Duration lease;

    /** 巡检周期。 */
    private final Duration interval;

    /** 运行遥测。 */
    private final RunTelemetry telemetry;

    /** 本实例当前持有的运行。 */
    private final ConcurrentHashMap<RunId, Hold> holds = new ConcurrentHashMap<>();

    /** 是否已经停止。 */
    private final AtomicBoolean stopped = new AtomicBoolean();

    /** 本实例的周期任务，周期为零时为空。 */
    private volatile ScheduledFuture<?> ticker;

    /**
     * 用存储、时钟、租约时长、巡检周期与遥测构造；周期为零时不起调度线程。
     *
     * @param store     执行存储
     * @param clock     时钟
     * @param lease     每次续租的时长
     * @param interval  巡检周期，零表示不自动巡检
     * @param telemetry 运行遥测
     */
    LeaseHeartbeat(ExecutionStore store, Clock clock, Duration lease, Duration interval, RunTelemetry telemetry) {
        this.store = Objects.requireNonNull(store, "执行存储不能为空");
        this.clock = Objects.requireNonNull(clock, "时钟不能为空");
        this.lease = Objects.requireNonNull(lease, "租约时长不能为空");
        this.interval = Objects.requireNonNull(interval, "续租周期不能为空");
        this.telemetry = Objects.requireNonNull(telemetry, "运行遥测不能为空");
    }

    /**
     * 登记一个持有的运行。心跳已经停止时立即通知调用方自停。
     *
     * @param runId     运行标识
     * @param sessionId 会话标识
     * @param token     持有者令牌
     * @param onLost    失去执行权时的回调，在心跳线程上执行
     */
    void hold(RunId runId, SessionId sessionId, HolderToken token, Runnable onLost) {
        Objects.requireNonNull(runId, "运行标识不能为空");
        Objects.requireNonNull(sessionId, "会话标识不能为空");
        Objects.requireNonNull(token, "持有者令牌不能为空");
        Objects.requireNonNull(onLost, "失权回调不能为空");
        if (stopped.get()) {
            onLost.run();
            return;
        }
        holds.put(runId, new Hold(runId, sessionId, token, onLost));
        ensureTicker();
    }

    /**
     * 注销一个运行。重复注销无副作用。
     *
     * @param runId 运行标识
     */
    void release(RunId runId) {
        holds.remove(runId);
    }

    /**
     * 显式巡检一次：逐个续租本实例持有的运行。
     *
     * @return 续租失败的运行数，即已经失去执行权的运行数
     */
    int renewHeld() {
        int failures = 0;
        for (Hold hold : List.copyOf(holds.values())) {
            if (renew(hold)) {
                failures++;
            }
        }
        return failures;
    }

    /**
     * 本实例当前持有的运行标识。
     *
     * @return 运行标识集合的快照
     */
    Set<RunId> held() {
        return Set.copyOf(holds.keySet());
    }

    /**
     * 停止调度。重复调用无副作用。
     */
    void stop() {
        if (!stopped.compareAndSet(false, true)) {
            return;
        }
        ScheduledFuture<?> current = ticker;
        if (current != null) {
            current.cancel(false);
        }
        holds.clear();
    }

    /**
     * 确保本实例的周期任务已经排上；周期为零时不排，只保留显式巡检。
     */
    private synchronized void ensureTicker() {
        if (ticker != null || interval.isZero() || stopped.get()) {
            return;
        }
        long millis = Math.max(1L, interval.toMillis());
        ticker = SCHEDULER.scheduleWithFixedDelay(this::tick, millis, millis, TimeUnit.MILLISECONDS);
    }

    /**
     * 共享调度器：两个守护线程，排任务时才创建，取消任务时立即移除。
     *
     * @return 共享调度器
     */
    private static ScheduledThreadPoolExecutor sharedScheduler() {
        ScheduledThreadPoolExecutor executor = new ScheduledThreadPoolExecutor(THREADS, THREAD_FACTORY);
        executor.setRemoveOnCancelPolicy(true);
        return executor;
    }

    /**
     * 一个周期：把快照里的续租摊到半个周期内，避免同一时刻集中写库。
     */
    private void tick() {
        if (stopped.get()) {
            return;
        }
        List<Hold> snapshot = List.copyOf(holds.values());
        long spread = Math.max(1L, interval.toMillis() / 2L);
        long step = Math.max(1L, spread / Math.max(1, snapshot.size()));
        for (int index = 0; index < snapshot.size(); index++) {
            Hold hold = snapshot.get(index);
            long delay = index * step;
            SCHEDULER.schedule(() -> renewOne(hold), delay, TimeUnit.MILLISECONDS);
        }
    }

    /**
     * 续租仍登记在册的那份持有关系；登记已经换人或注销时什么也不做。
     *
     * @param hold 持有关系快照
     */
    private void renewOne(Hold hold) {
        if (holds.get(hold.runId()) != hold) {
            return;
        }
        renew(hold);
    }

    /**
     * 续租一次。存储返回 false 或抛出异常都发遥测；返回 false 时若持有关系仍在册则注销并通知自停。
     * 持有关系已经被注销或换成新的令牌时，这次续租结果已经过期，忽略而不触发失权回调。
     *
     * @param hold 持有关系
     * @return 已经失去执行权时为 true
     */
    private boolean renew(Hold hold) {
        if (stopped.get()) {
            return false;
        }
        try {
            if (store.renew(hold.sessionId(), hold.runId(), hold.token(), lease)) {
                return false;
            }
        } catch (RuntimeException exception) {
            telemetry.leaseRenewalFailed(hold.runId(), clock.now());
            LOGGER.warn(RENEW_CRASHED, exception);
            return false;
        }
        if (!holds.remove(hold.runId(), hold)) {
            return false;
        }
        telemetry.leaseRenewalFailed(hold.runId(), clock.now());
        hold.onLost().run();
        return true;
    }

    /**
     * 一份持有关系：运行、会话、令牌与失权回调。
     *
     * @param runId     运行标识
     * @param sessionId 会话标识
     * @param token     持有者令牌
     * @param onLost    失去执行权时的回调
     * @author liushuo
     * @date 2026/12/06
     */
    private record Hold(RunId runId, SessionId sessionId, HolderToken token, Runnable onLost) {
    }
}

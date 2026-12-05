package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.internal.port.ManualExecutor;
import io.github.ggbnffj.holdfast.port.RunId;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledForJreRange;
import org.junit.jupiter.api.condition.JRE;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 实例级运行执行器的规则测试：并发许可、线程模式与 JDK 版本门槛。
 *
 * 测试接缝说明：
 * 并发许可用手动执行器验证，执行时机完全由测试掌握；线程模式用真实的平台线程与虚拟线程验证，
 * 用倒计时门闩作为显式同步点，不依赖真实时延。虚拟线程相关的用例按运行中的 JDK 版本启用或跳过，
 * 与 CI 的 17 与 21 矩阵合起来覆盖四种组合。
 *
 * @author liushuo
 * @date 2026/12/05
 */
class RunExecutorTest {

    private static final RunId FIRST = new RunId("r1");
    private static final RunId SECOND = new RunId("r2");
    private static final RunId THIRD = new RunId("r3");
    private static final int ONE_PERMIT = 1;
    private static final long TIMEOUT_SECONDS = 10L;
    private static final String VIRTUAL_THREAD_PREFIX = "VirtualThread";

    @Test
    void shouldRejectANewRunWhenTheOnlyPermitIsHeld() {
        ManualExecutor manual = new ManualExecutor();
        RunExecutor executor = new RunExecutor(ThreadMode.PLATFORM, ONE_PERMIT, manual);
        assertThat(executor.execute(FIRST, () -> { })).isTrue();
        assertThat(executor.execute(SECOND, () -> { })).isFalse();

        manual.runAll();
        assertThat(executor.execute(SECOND, () -> { })).isFalse();

        executor.release(FIRST);
        assertThat(executor.execute(SECOND, () -> { })).isTrue();
        executor.release(SECOND);
    }

    @Test
    void shouldReturnOnlyOnePermitWhenReleasedRepeatedly() {
        ManualExecutor manual = new ManualExecutor();
        RunExecutor executor = new RunExecutor(ThreadMode.PLATFORM, ONE_PERMIT, manual);
        executor.execute(FIRST, () -> { });
        executor.release(FIRST);
        executor.release(FIRST);

        assertThat(executor.execute(SECOND, () -> { })).isTrue();
        assertThat(executor.execute(THIRD, () -> { })).isFalse();
        executor.release(SECOND);
    }

    @Test
    void shouldRunTasksOnPlatformThreads() throws InterruptedException {
        RunExecutor executor = new RunExecutor(ThreadMode.PLATFORM, ONE_PERMIT, null);
        try {
            CountDownLatch done = new CountDownLatch(1);
            AtomicBoolean ran = new AtomicBoolean(false);
            boolean accepted = executor.execute(FIRST, () -> {
                ran.set(true);
                done.countDown();
            });

            assertThat(accepted).isTrue();
            assertThat(done.await(TIMEOUT_SECONDS, TimeUnit.SECONDS)).isTrue();
            assertThat(ran).isTrue();
            executor.release(FIRST);
        } finally {
            executor.shutdown();
        }
    }

    @Test
    void shouldHoldThePermitUntilTheCallerReleasesIt() throws InterruptedException {
        RunExecutor executor = new RunExecutor(ThreadMode.PLATFORM, ONE_PERMIT, null);
        try {
            assertPermitHeldUntilRelease(executor);
        } finally {
            executor.shutdown();
        }
    }

    @Test
    @EnabledForJreRange(max = JRE.JAVA_17)
    void shouldRefuseVirtualModeOnJdk17() {
        assertThatThrownBy(() -> new RunExecutor(ThreadMode.VIRTUAL, ONE_PERMIT, null))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("JDK 21");
    }

    @Test
    @EnabledForJreRange(min = JRE.JAVA_21)
    void shouldRunTasksOnVirtualThreadsOnJdk21() throws InterruptedException {
        RunExecutor executor = new RunExecutor(ThreadMode.VIRTUAL, ONE_PERMIT, null);
        try {
            CountDownLatch done = new CountDownLatch(1);
            AtomicReference<String> thread = new AtomicReference<>("");
            boolean accepted = executor.execute(FIRST, () -> {
                thread.set(Thread.currentThread().toString());
                done.countDown();
            });

            assertThat(accepted).isTrue();
            assertThat(done.await(TIMEOUT_SECONDS, TimeUnit.SECONDS)).isTrue();
            assertThat(thread.get()).startsWith(VIRTUAL_THREAD_PREFIX);
            executor.release(FIRST);
        } finally {
            executor.shutdown();
        }
    }

    @Test
    @EnabledForJreRange(min = JRE.JAVA_21)
    void shouldCapVirtualRunsWithTheSameSemaphore() throws InterruptedException {
        RunExecutor executor = new RunExecutor(ThreadMode.VIRTUAL, ONE_PERMIT, null);
        try {
            assertPermitHeldUntilRelease(executor);
        } finally {
            executor.shutdown();
        }
    }

    /**
     * 断言许可在任务返回之后仍由调用方持有，直到显式归还才能取新运行。
     *
     * @param executor 已经创建一个任务的执行器
     * @throws InterruptedException 等待同步点时被中断
     */
    private static void assertPermitHeldUntilRelease(RunExecutor executor) throws InterruptedException {
        CountDownLatch running = new CountDownLatch(1);
        CountDownLatch finish = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(1);
        assertThat(executor.execute(FIRST, () -> {
            running.countDown();
            await(finish);
            done.countDown();
        })).isTrue();

        assertThat(running.await(TIMEOUT_SECONDS, TimeUnit.SECONDS)).isTrue();
        assertThat(executor.execute(SECOND, () -> { })).isFalse();
        finish.countDown();
        assertThat(done.await(TIMEOUT_SECONDS, TimeUnit.SECONDS)).isTrue();
        assertThat(executor.execute(SECOND, () -> { })).isFalse();

        executor.release(FIRST);
        assertThat(executor.execute(SECOND, () -> { })).isTrue();
        executor.release(SECOND);
    }

    /**
     * 等待一个同步点，被中断时保留中断标记。
     *
     * @param latch 同步点
     */
    private static void await(CountDownLatch latch) {
        try {
            latch.await(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
        }
    }
}

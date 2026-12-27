package io.github.ggbnffj.holdfast.store.jdbc.internal;

import io.github.ggbnffj.holdfast.AgentClient;
import io.github.ggbnffj.holdfast.AgentSession;
import io.github.ggbnffj.holdfast.Message;
import io.github.ggbnffj.holdfast.RunHandle;
import io.github.ggbnffj.holdfast.RunOutcome;
import io.github.ggbnffj.holdfast.SessionSpec;
import io.github.ggbnffj.holdfast.internal.port.ScriptedFakeModel;
import io.github.ggbnffj.holdfast.internal.runtime.KernelFixture;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.HolderToken;
import io.github.ggbnffj.holdfast.port.IdempotencyKey;
import io.github.ggbnffj.holdfast.port.QuotaBindingState;
import io.github.ggbnffj.holdfast.port.QuotaPolicy;
import io.github.ggbnffj.holdfast.port.QuotaUsage;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.SessionId;
import io.github.ggbnffj.holdfast.port.Usage;
import io.github.ggbnffj.holdfast.store.jdbc.JdbcQuotaStore;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 跨进程中断恢复的慢测试：子进程在受理写库提交之后、绑定确认之前退出，父进程用独立的执行与配额存储实例补绑并跑完。
 *
 * 测试接缝说明：
 * 子进程走真实的 JDBC 执行存储与配额存储，只通过数据库留下事实，父子之间不共享任何内存；父进程只通过存储观察，
 * 在另一个进程里核对持久关联、补绑并调度。地址由 holdfast.test.mysql.url 提供，未配置时整类跳过。
 * 不使用租约过期等待：子进程从未取得执行权，恢复只依赖运行行上的持久关联与临时预占凭据。
 *
 * @author liushuo
 * @date 2026/12/27
 */
@Timeout(60)
class QuotaRecoveryCrashTest {

    private static final String PROPERTY_PREFIX = "holdfast.test.mysql";
    private static final String DEFAULT_USER = "root";
    private static final String TABLE_PREFIX = "hfqr";
    private static final Duration START_WAIT = Duration.ofSeconds(20L);
    private static final Duration COMPLETE_WAIT = Duration.ofSeconds(15L);
    private static final Duration POLL = Duration.ofMillis(50L);
    private static final Duration LEASE = Duration.ofSeconds(30);
    private static final Duration RETENTION = Duration.ofDays(365);

    private JdbcTestDatabase database;
    private Path ready;
    private Path childLog;
    private Process child;
    private AgentClient client;

    @BeforeEach
    void openDatabase() throws IOException {
        database = JdbcTestDatabase.open(PROPERTY_PREFIX, TABLE_PREFIX, DEFAULT_USER);
        database.drop(TABLE_PREFIX);
        ready = Files.createTempFile("holdfast-quota-recovery-ready", ".txt");
        childLog = Files.createTempFile("holdfast-quota-recovery-child", ".log");
    }

    @AfterEach
    void cleanUp() {
        if (client != null) {
            KernelFixture.shutdown(client);
        }
        if (child != null && child.isAlive()) {
            child.destroyForcibly();
        }
        if (database != null) {
            database.drop(TABLE_PREFIX);
        }
        deleteQuietly(ready);
        deleteQuietly(childLog);
    }

    @Test
    void shouldRecoverAcrossProcessesAfterTheChildDiesBetweenAdmissionAndBinding() throws Exception {
        ExecutionStore store = database.store(TABLE_PREFIX, true);
        JdbcQuotaStore quota = new JdbcQuotaStore(database.dataSource(), TABLE_PREFIX);
        child = launch();
        String content = awaitReady();
        assertThat(child.waitFor(START_WAIT.toSeconds(), TimeUnit.SECONDS)).as("子进程已经退出").isTrue();

        String sessionId = valueOf(content, QuotaRecoveryChildMain.SESSION_PREFIX);
        String runId = valueOf(content, QuotaRecoveryChildMain.RUN_PREFIX);
        String reservationId = valueOf(content, QuotaRecoveryChildMain.RESERVATION_PREFIX);
        RunRecord pending = store.run(new RunId(runId)).orElseThrow();
        assertThat(pending.status()).isEqualTo(RunStatus.QUEUED);
        assertThat(pending.quotaBinding()).isEqualTo(QuotaBindingState.PENDING);
        assertThat(pending.quotaReservationId()).isEqualTo(reservationId);
        assertThat(store.runsPendingQuotaBinding(10)).extracting(RunRecord::runId).containsExactly(pending.runId());
        assertThat(store.queuedRuns(10)).as("绑定前不参与调度").isEmpty();
        assertThat(store.acquire(new SessionId(sessionId), pending.runId(), HolderToken.issue(), LEASE))
                .as("绑定前拿不到执行权").isFalse();
        assertThat(store.findRun(IdempotencyKey.of(QuotaRecoveryChildMain.CALLER, QuotaRecoveryChildMain.REQUEST_ID)))
                .map(RunRecord::runId).contains(pending.runId());

        QuotaPolicy policy = QuotaRecoveryChildMain.policy();
        Instant period = policy.periodStart(pending.createdAt());
        ScriptedFakeModel model = new ScriptedFakeModel().willReply(QuotaRecoveryChildMain.ANSWER, new Usage(3, 5));
        client = KernelFixture.client(store, quota, policy, model, QuotaRecoveryChildMain.definition(), LEASE,
                Duration.ZERO);
        AgentSession session = client.open(SessionSpec.resume(new SessionId(sessionId), QuotaRecoveryChildMain.CALLER));
        RunHandle duplicate = session.send(Message.of(QuotaRecoveryChildMain.INPUT, QuotaRecoveryChildMain.REQUEST_ID));
        assertThat(duplicate.runId()).as("同键返回原运行").isEqualTo(pending.runId());
        assertThat(model.requests()).as("绑定前零派发").isEmpty();

        KernelFixture.sweep(client);
        RunStatus status = awaitTerminal(store, pending.runId());
        assertThat(status).isEqualTo(RunStatus.COMPLETED);
        RunOutcome outcome = duplicate.outcome().toCompletableFuture().get(COMPLETE_WAIT.toSeconds(), TimeUnit.SECONDS);
        assertThat(outcome.status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(model.requests()).hasSize(1);

        RunRecord done = store.run(pending.runId()).orElseThrow();
        assertThat(done.quotaBinding()).isEqualTo(QuotaBindingState.BOUND);
        assertThat(store.runsPendingQuotaBinding(10)).isEmpty();
        QuotaUsage usage = awaitSettled(quota, QuotaRecoveryChildMain.CALLER, period, 8L);
        assertThat(usage.runs()).isEqualTo(1);
        assertThat(usage.tokens()).isEqualTo(8L);
        assertThat(quota.deleteUsageBefore(pending.createdAt().plus(RETENTION)))
                .as("预占已经结算，没有遗留凭据").isGreaterThanOrEqualTo(1);
        assertThat(quota.usage(QuotaRecoveryChildMain.CALLER, period)).isEmpty();
    }

    private QuotaUsage awaitSettled(JdbcQuotaStore quota, String scopeRef, Instant period, long expectedTokens)
            throws InterruptedException {
        long deadline = System.nanoTime() + COMPLETE_WAIT.toNanos();
        QuotaUsage usage = quota.usage(scopeRef, period).orElseThrow();
        while (System.nanoTime() < deadline && usage.tokens() != expectedTokens) {
            Thread.sleep(POLL.toMillis());
            usage = quota.usage(scopeRef, period).orElseThrow();
        }
        return usage;
    }

    private RunStatus awaitTerminal(ExecutionStore store, RunId runId) throws InterruptedException {
        long deadline = System.nanoTime() + COMPLETE_WAIT.toNanos();
        RunRecord record = store.run(runId).orElseThrow();
        while (System.nanoTime() < deadline && !record.status().terminal()) {
            Thread.sleep(POLL.toMillis());
            record = store.run(runId).orElseThrow();
        }
        return record.status();
    }

    private String awaitReady() throws InterruptedException {
        long deadline = System.nanoTime() + START_WAIT.toNanos();
        String content = read(ready);
        while (System.nanoTime() < deadline && !isReady(content)) {
            Thread.sleep(POLL.toMillis());
            content = read(ready);
        }
        assertThat(isReady(content)).withFailMessage("子进程就绪文件：%s%n子进程输出：%s", content, read(childLog))
                .isTrue();
        return content;
    }

    private static boolean isReady(String content) {
        return content.contains(QuotaRecoveryChildMain.SESSION_PREFIX)
                && content.contains(QuotaRecoveryChildMain.RUN_PREFIX)
                && content.contains(QuotaRecoveryChildMain.RESERVATION_PREFIX);
    }

    private static String valueOf(String content, String prefix) {
        for (String line : content.split("\n")) {
            if (line.startsWith(prefix)) {
                return line.substring(prefix.length()).strip();
            }
        }
        throw new IllegalStateException("就绪文件里没有 " + prefix + "，实际是：" + content);
    }

    private Process launch() throws IOException {
        String java = ProcessHandle.current().info().command().orElse("java");
        String classpath = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
        ProcessBuilder builder = new ProcessBuilder(java, "-cp", classpath, QuotaRecoveryChildMain.class.getName(),
                System.getProperty(PROPERTY_PREFIX + ".url"),
                System.getProperty(PROPERTY_PREFIX + ".user", DEFAULT_USER),
                System.getProperty(PROPERTY_PREFIX + ".password", ""),
                TABLE_PREFIX, ready.toString());
        builder.redirectErrorStream(true);
        builder.redirectOutput(childLog.toFile());
        return builder.start();
    }

    private static String read(Path path) {
        try {
            return Files.readString(path, StandardCharsets.UTF_8);
        } catch (IOException exception) {
            return "";
        }
    }

    private static void deleteQuietly(Path path) {
        try {
            if (path != null) {
                Files.deleteIfExists(path);
            }
        } catch (IOException exception) {
            // 临时文件删除失败不影响用例结论。
        }
    }
}

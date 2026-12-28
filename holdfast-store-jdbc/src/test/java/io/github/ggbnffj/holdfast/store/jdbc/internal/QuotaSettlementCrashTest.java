package io.github.ggbnffj.holdfast.store.jdbc.internal;

import io.github.ggbnffj.holdfast.AgentClient;
import io.github.ggbnffj.holdfast.internal.port.ScriptedFakeModel;
import io.github.ggbnffj.holdfast.internal.runtime.KernelFixture;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.QuotaBindingState;
import io.github.ggbnffj.holdfast.port.QuotaUsage;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.RunStatus;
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
 * 终态补结跨进程中断的慢测试：子进程在终态提交之后退出，父进程用独立存储实例核对并补结一次。
 *
 * 测试接缝说明：
 * 子进程走真实 JDBC 执行存储与配额存储，只通过数据库留下事实，父子之间不共享任何内存。before 模式在结算落库前
 * 终止进程，父进程扫描后应补结一次；after 模式在结算落库后终止进程，父进程扫描不应重复结算。
 * 地址由 holdfast.test.mysql.url 提供，未配置时整类跳过。
 *
 * @author liushuo
 * @date 2026/12/27
 */
@Timeout(90)
class QuotaSettlementCrashTest {

    private static final String PROPERTY_PREFIX = "holdfast.test.mysql";
    private static final String DEFAULT_USER = "root";
    private static final String TABLE_PREFIX = "hfqs";
    private static final Duration START_WAIT = Duration.ofSeconds(60L);
    private static final Duration LEASE = Duration.ofSeconds(30);

    private JdbcTestDatabase database;
    private Path ready;
    private Path childLog;
    private Process child;
    private AgentClient client;

    @BeforeEach
    void openDatabase() throws IOException {
        database = JdbcTestDatabase.open(PROPERTY_PREFIX, TABLE_PREFIX, DEFAULT_USER);
        database.drop(TABLE_PREFIX);
        ready = Files.createTempFile("holdfast-quota-settlement-ready", ".txt");
        childLog = Files.createTempFile("holdfast-quota-settlement-child", ".log");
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
    void shouldSettleAcrossProcessesAfterTheChildDiesBeforeTheSettlementLanded() throws Exception {
        String runId = runChild(QuotaSettlementChildMain.MODE_BEFORE);
        ExecutionStore store = database.store(TABLE_PREFIX, true);
        JdbcQuotaStore quota = new JdbcQuotaStore(database.dataSource(), TABLE_PREFIX);
        RunRecord terminal = store.run(new RunId(runId)).orElseThrow();
        assertThat(terminal.status()).isEqualTo(RunStatus.COMPLETED);
        assertThat(terminal.quotaBinding()).isEqualTo(QuotaBindingState.BOUND);
        assertThat(terminal.usage()).isEqualTo(QuotaSettlementChildMain.USAGE);
        Instant period = QuotaSettlementChildMain.policy().periodStart(terminal.createdAt());
        assertThat(quota.unsettledBoundLeases(10)).containsExactly(runId);
        QuotaUsage pending = quota.usage(QuotaSettlementChildMain.CALLER, period).orElseThrow();
        assertThat(pending.runs()).isEqualTo(1);
        assertThat(pending.tokens()).isEqualTo(QuotaSettlementChildMain.ESTIMATE);

        ScriptedFakeModel model = new ScriptedFakeModel();
        client = KernelFixture.client(store, quota, QuotaSettlementChildMain.policy(), model,
                QuotaSettlementChildMain.definition(), LEASE, Duration.ZERO);
        KernelFixture.sweep(client);

        QuotaUsage settled = quota.usage(QuotaSettlementChildMain.CALLER, period).orElseThrow();
        assertThat(settled.runs()).isEqualTo(1);
        assertThat(settled.tokens()).isEqualTo(8L);
        assertThat(quota.unsettledBoundLeases(10)).isEmpty();
        assertThat(model.requests()).as("补结不重跑模型").isEmpty();
        KernelFixture.sweep(client);
        assertThat(quota.usage(QuotaSettlementChildMain.CALLER, period).orElseThrow().tokens()).isEqualTo(8L);
    }

    @Test
    void shouldNotDoubleSettleAcrossProcessesAfterTheResponseWasLost() throws Exception {
        String runId = runChild(QuotaSettlementChildMain.MODE_AFTER);
        ExecutionStore store = database.store(TABLE_PREFIX, true);
        JdbcQuotaStore quota = new JdbcQuotaStore(database.dataSource(), TABLE_PREFIX);
        RunRecord terminal = store.run(new RunId(runId)).orElseThrow();
        assertThat(terminal.status()).isEqualTo(RunStatus.COMPLETED);
        Instant period = QuotaSettlementChildMain.policy().periodStart(terminal.createdAt());
        assertThat(quota.unsettledBoundLeases(10)).as("结算已经落库").isEmpty();
        QuotaUsage settled = quota.usage(QuotaSettlementChildMain.CALLER, period).orElseThrow();
        assertThat(settled.runs()).isEqualTo(1);
        assertThat(settled.tokens()).isEqualTo(8L);

        ScriptedFakeModel model = new ScriptedFakeModel();
        client = KernelFixture.client(store, quota, QuotaSettlementChildMain.policy(), model,
                QuotaSettlementChildMain.definition(), LEASE, Duration.ZERO);
        KernelFixture.sweep(client);

        QuotaUsage afterRecovery = quota.usage(QuotaSettlementChildMain.CALLER, period).orElseThrow();
        assertThat(afterRecovery.runs()).isEqualTo(1);
        assertThat(afterRecovery.tokens()).isEqualTo(8L);
        assertThat(quota.unsettledBoundLeases(10)).isEmpty();
        assertThat(model.requests()).as("补结不重跑模型").isEmpty();
    }

    /**
     * 启动子进程并等待它退出，返回就绪文件里写下的运行标识。
     *
     * @param mode 中断模式
     * @return 运行标识
     * @throws Exception 启动或等待失败
     */
    private String runChild(String mode) throws Exception {
        child = launch(mode);
        assertThat(child.waitFor(START_WAIT.toSeconds(), TimeUnit.SECONDS)).as("子进程已经退出").isTrue();
        String content = read(ready);
        assertThat(content).as("就绪文件应有运行标识，子进程输出：%s", read(childLog))
                .startsWith(QuotaSettlementChildMain.RUN_PREFIX);
        return content.substring(QuotaSettlementChildMain.RUN_PREFIX.length()).strip();
    }

    /**
     * 启动子进程。
     *
     * @param mode 中断模式
     * @return 子进程
     * @throws IOException 启动失败
     */
    private Process launch(String mode) throws IOException {
        String java = ProcessHandle.current().info().command().orElse("java");
        String classpath = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
        ProcessBuilder builder = new ProcessBuilder(java, "-cp", classpath, QuotaSettlementChildMain.class.getName(),
                System.getProperty(PROPERTY_PREFIX + ".url"),
                System.getProperty(PROPERTY_PREFIX + ".user", DEFAULT_USER),
                System.getProperty(PROPERTY_PREFIX + ".password", ""),
                TABLE_PREFIX, ready.toString(), mode);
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

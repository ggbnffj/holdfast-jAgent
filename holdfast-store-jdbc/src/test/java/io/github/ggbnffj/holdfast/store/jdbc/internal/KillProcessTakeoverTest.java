package io.github.ggbnffj.holdfast.store.jdbc.internal;

import io.github.ggbnffj.holdfast.internal.port.ScriptedFakeModel;
import io.github.ggbnffj.holdfast.internal.runtime.KernelFixture;
import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.EntryPayload;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.SessionId;
import io.github.ggbnffj.holdfast.port.Usage;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static io.github.ggbnffj.holdfast.port.EntryType.MESSAGE_ASSISTANT;
import static io.github.ggbnffj.holdfast.port.EntryType.RUN_FINISHED;
import static io.github.ggbnffj.holdfast.port.EntryType.RUN_RESUMED;
import static io.github.ggbnffj.holdfast.port.EntryType.RUN_STARTED;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * 杀进程接管的慢测试：子进程持有执行权后被杀，父进程的另一个内核在租约过期后接管并把运行走完。
 *
 * 测试接缝说明：
 * 子进程是本仓库测试类路径上的一个入口，用 MySQL 建真实的表与执行权；父进程只通过存储观察，不共享任何内存。
 * 父子之间用一个就绪文件传递会话标识、运行标识与 STARTED，避开标准输出。地址由 holdfast.test.mysql.url 提供，
 * 未配置时整类跳过。租约压到一秒、巡检压到一百毫秒，所以用例几秒内完成。
 *
 * @author liushuo
 * @date 2026/12/06
 */
@Tag("slow")
@Timeout(60)
class KillProcessTakeoverTest {

    private static final String PROPERTY_PREFIX = "holdfast.test.mysql";
    private static final String DEFAULT_USER = "root";
    private static final String TABLE_PREFIX = "hfk";
    private static final long LEASE_MILLIS = 1000L;
    private static final Duration LEASE = Duration.ofMillis(LEASE_MILLIS);
    private static final Duration SCAN = Duration.ofMillis(100L);
    private static final Duration START_WAIT = Duration.ofSeconds(15L);
    private static final Duration COMPLETE_WAIT = Duration.ofSeconds(10L);
    private static final Duration POLL = Duration.ofMillis(50L);
    private static final String STARTED = "STARTED";
    private static final String SESSION_PREFIX = "SESSION=";
    private static final String RUN_PREFIX = "RUN=";
    private static final String ANSWER = "接管完成";

    private JdbcTestDatabase database;
    private Path ready;
    private Path childLog;
    private Process child;

    @BeforeEach
    void openDatabase() throws IOException {
        database = JdbcTestDatabase.open(PROPERTY_PREFIX, TABLE_PREFIX, DEFAULT_USER);
        database.drop(TABLE_PREFIX);
        ready = Files.createTempFile("holdfast-takeover-ready", ".txt");
        childLog = Files.createTempFile("holdfast-takeover-child", ".log");
    }

    @AfterEach
    void cleanUp() {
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
    void shouldTakeOverAfterTheHoldersProcessIsKilled() throws Exception {
        ExecutionStore store = database.store(TABLE_PREFIX, true);
        child = launch();
        String content = awaitReady();
        String sessionId = valueOf(content, SESSION_PREFIX);
        String runId = valueOf(content, RUN_PREFIX);

        child.destroyForcibly();
        assertThat(child.waitFor(START_WAIT.toSeconds(), TimeUnit.SECONDS)).as("子进程已经退出").isTrue();

        ScriptedFakeModel model = new ScriptedFakeModel().willReply(ANSWER, new Usage(1, 1));
        KernelFixture.client(store, model, TakeoverChildMain.definition(), LEASE, SCAN);
        RunStatus status = awaitStatus(store, runId, COMPLETE_WAIT);
        assertThat(status).isEqualTo(RunStatus.COMPLETED);

        List<Entry> entries = store.entries(new SessionId(sessionId), 0L);
        assertThat(entries).filteredOn(entry -> entry.type() == RUN_STARTED).hasSize(1);
        assertThat(entries).filteredOn(entry -> entry.type() == RUN_RESUMED).hasSize(1);
        assertThat(entries).filteredOn(entry -> entry.type() == MESSAGE_ASSISTANT)
                .extracting(entry -> ((EntryPayload.AssistantMessage) entry.payload()).text())
                .contains(ANSWER);
        assertThat(entries).filteredOn(entry -> entry.type() == RUN_FINISHED).hasSize(1);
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
        return content.contains(SESSION_PREFIX) && content.contains(RUN_PREFIX)
                && List.of(content.split("\n")).contains(STARTED);
    }

    private static String valueOf(String content, String prefix) {
        for (String line : content.split("\n")) {
            if (line.startsWith(prefix)) {
                return line.substring(prefix.length()).strip();
            }
        }
        throw new IllegalStateException("就绪文件里没有 " + prefix + "，实际是：" + content);
    }

    private RunStatus awaitStatus(ExecutionStore store, String runId, Duration timeout) throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        RunId id = new RunId(runId);
        RunRecord record = store.run(id).orElseThrow();
        while (System.nanoTime() < deadline && !record.status().terminal()) {
            Thread.sleep(POLL.toMillis());
            record = store.run(id).orElseThrow();
        }
        return record.status();
    }

    private Process launch() throws IOException {
        String java = ProcessHandle.current().info().command().orElse("java");
        String classpath = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
        ProcessBuilder builder = new ProcessBuilder(java, "-cp", classpath, TakeoverChildMain.class.getName(),
                System.getProperty(PROPERTY_PREFIX + ".url"),
                System.getProperty(PROPERTY_PREFIX + ".user", DEFAULT_USER),
                System.getProperty(PROPERTY_PREFIX + ".password", ""),
                TABLE_PREFIX, String.valueOf(LEASE_MILLIS), ready.toString());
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

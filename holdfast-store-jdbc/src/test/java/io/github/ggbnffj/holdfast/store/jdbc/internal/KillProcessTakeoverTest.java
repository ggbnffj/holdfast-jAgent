package io.github.ggbnffj.holdfast.store.jdbc.internal;

import io.github.ggbnffj.holdfast.AgentClient;
import io.github.ggbnffj.holdfast.AgentTool;
import io.github.ggbnffj.holdfast.ToolOption;
import io.github.ggbnffj.holdfast.ToolParam;
import io.github.ggbnffj.holdfast.internal.governance.ApprovalService;
import io.github.ggbnffj.holdfast.internal.governance.DefaultApprovalPolicy;
import io.github.ggbnffj.holdfast.internal.governance.ReconciliationService;
import io.github.ggbnffj.holdfast.internal.port.ScriptedFakeModel;
import io.github.ggbnffj.holdfast.internal.port.SystemClock;
import io.github.ggbnffj.holdfast.internal.runtime.KernelFixture;
import io.github.ggbnffj.holdfast.port.ApprovalRecord;
import io.github.ggbnffj.holdfast.port.ApprovalStatus;
import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.EntryPayload;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.FinishCause;
import io.github.ggbnffj.holdfast.port.ReconciliationDecision;
import io.github.ggbnffj.holdfast.port.RiskLevel;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.SessionId;
import io.github.ggbnffj.holdfast.port.SignalDelivery;
import io.github.ggbnffj.holdfast.port.ToolLedgerStatus;
import io.github.ggbnffj.holdfast.port.ToolStatus;
import io.github.ggbnffj.holdfast.port.Usage;
import io.github.ggbnffj.holdfast.testing.SimpleJsonCodec;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static io.github.ggbnffj.holdfast.port.EntryType.APPROVAL_DECIDED;
import static io.github.ggbnffj.holdfast.port.EntryType.APPROVAL_REQUESTED;
import static io.github.ggbnffj.holdfast.port.EntryType.MESSAGE_ASSISTANT;
import static io.github.ggbnffj.holdfast.port.EntryType.RECONCILIATION_DECIDED;
import static io.github.ggbnffj.holdfast.port.EntryType.RUN_FINISHED;
import static io.github.ggbnffj.holdfast.port.EntryType.RUN_RESUMED;
import static io.github.ggbnffj.holdfast.port.EntryType.RUN_STARTED;
import static io.github.ggbnffj.holdfast.port.EntryType.TOOL_RESULT;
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
    private Path marker;
    private Process child;
    private AgentClient client;

    @BeforeEach
    void openDatabase() throws IOException {
        database = JdbcTestDatabase.open(PROPERTY_PREFIX, TABLE_PREFIX, DEFAULT_USER);
        database.drop(TABLE_PREFIX);
        ready = Files.createTempFile("holdfast-takeover-ready", ".txt");
        childLog = Files.createTempFile("holdfast-takeover-child", ".log");
        marker = Files.createTempFile("holdfast-takeover-marker", ".txt");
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
        deleteQuietly(marker);
    }

    @Test
    void shouldTakeOverAfterTheHoldersProcessIsKilled() throws Exception {
        ExecutionStore store = database.store(TABLE_PREFIX, true);
        child = launch(TakeoverChildMain.MODE_MODEL, null);
        String content = awaitReady();
        String sessionId = valueOf(content, SESSION_PREFIX);
        String runId = valueOf(content, RUN_PREFIX);

        child.destroyForcibly();
        assertThat(child.waitFor(START_WAIT.toSeconds(), TimeUnit.SECONDS)).as("子进程已经退出").isTrue();

        ScriptedFakeModel model = new ScriptedFakeModel().willReply(ANSWER, new Usage(1, 1));
        client = KernelFixture.client(store, model, TakeoverChildMain.definition(), LEASE, SCAN);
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

    @Test
    void shouldNotReplayAnUnreplayableWriteWhenTheHolderIsKilled() throws Exception {
        ExecutionStore store = database.store(TABLE_PREFIX, true);
        child = launch(TakeoverChildMain.MODE_WRITE, marker);
        String content = awaitReady();
        String sessionId = valueOf(content, SESSION_PREFIX);
        String runId = valueOf(content, RUN_PREFIX);
        assertThat(awaitMarker(TakeoverChildMain.CALLED)).withFailMessage("子进程的写工具没有进入：%s",
                read(childLog)).isTrue();

        child.destroyForcibly();
        assertThat(child.waitFor(START_WAIT.toSeconds(), TimeUnit.SECONDS)).as("子进程已经退出").isTrue();

        ScriptedFakeModel model = new ScriptedFakeModel();
        client = KernelFixture.client(store, model, TakeoverChildMain.writeDefinition(), LEASE, SCAN,
                new SimpleJsonCodec(), new TransferProbe(marker));
        RunStatus status = awaitStatus(store, runId, COMPLETE_WAIT);
        assertThat(status).isEqualTo(RunStatus.FAILED);

        RunRecord run = store.run(new RunId(runId)).orElseThrow();
        assertThat(run.finishCause()).isEqualTo(FinishCause.RECONCILIATION_REQUIRED);
        assertThat(run.interruptions()).isEqualTo(1);
        assertThat(store.toolCalls(new RunId(runId))).singleElement()
                .satisfies(ledger -> assertThat(ledger.status()).isEqualTo(ToolLedgerStatus.DISPATCHING));
        assertThat(markerLines()).as("不可重放的写调用不重复执行").containsExactly(TakeoverChildMain.CALLED);
        List<Entry> entries = store.entries(new SessionId(sessionId), 0L);
        assertThat(entries).filteredOn(entry -> entry.type() == TOOL_RESULT).isEmpty();
        assertThat(entries).filteredOn(entry -> entry.type() == RUN_RESUMED).isEmpty();
        assertThat(entries).filteredOn(entry -> entry.type() == RUN_FINISHED).hasSize(1);
    }

    @Test
    void shouldResumeAnApprovalWaitAfterTheHolderIsKilled() throws Exception {
        ExecutionStore store = database.store(TABLE_PREFIX, true);
        child = launch(TakeoverChildMain.MODE_APPROVAL, marker);
        String content = awaitReady();
        String sessionId = valueOf(content, SESSION_PREFIX);
        String runId = valueOf(content, RUN_PREFIX);
        RunId id = new RunId(runId);
        assertThat(awaitRunStatus(store, id, RunStatus.WAITING, START_WAIT)).as("子进程已经挂起等审批").isTrue();

        child.destroyForcibly();
        assertThat(child.waitFor(START_WAIT.toSeconds(), TimeUnit.SECONDS)).as("子进程已经退出").isTrue();

        ApprovalRecord pending = store.approvals(id).stream()
                .filter(approval -> ApprovalStatus.PENDING.code().equals(approval.status()))
                .findFirst()
                .orElseThrow();
        Instant now = Instant.now();
        assertThat(store.recordApprovalDecision(id, pending.callId(), ApprovalStatus.APPROVED,
                TakeoverChildMain.CALLER, "接手后同意", now)).isTrue();
        assertThat(store.deliverSignal(id, ApprovalService.signalKey(pending.callId()), now))
                .isEqualTo(SignalDelivery.DELIVERED);

        client = KernelFixture.client(store, new ScriptedFakeModel().willReply(ANSWER, new Usage(1, 1)),
                TakeoverChildMain.approvalDefinition(), LEASE, SCAN, new SimpleJsonCodec(),
                new ApprovalProbe(marker));
        assertThat(awaitStatus(store, runId, COMPLETE_WAIT)).isEqualTo(RunStatus.COMPLETED);

        assertThat(markerLines()).as("审批期间被杀，批准后只执行一次").containsExactly("EXECUTED");
        assertThat(store.toolCalls(id)).singleElement().satisfies(ledger ->
                assertThat(ledger.status()).isEqualTo(ToolLedgerStatus.FINISHED));
        assertThat(store.approvals(id)).singleElement().satisfies(approval ->
                assertThat(approval.status()).isEqualTo(ApprovalStatus.APPROVED.code()));
        List<Entry> entries = store.entries(new SessionId(sessionId), 0L);
        assertThat(entries).filteredOn(entry -> entry.type() == APPROVAL_REQUESTED).hasSize(1);
        assertThat(entries).filteredOn(entry -> entry.type() == APPROVAL_DECIDED).hasSize(1);
        assertThat(entries).filteredOn(entry -> entry.type() == RUN_RESUMED).hasSize(1);
        assertThat(entries).filteredOn(entry -> entry.type() == TOOL_RESULT).singleElement().satisfies(entry ->
                assertThat(((EntryPayload.ToolResult) entry.payload()).status()).isEqualTo(ToolStatus.SUCCEEDED));
    }

    @Test
    void shouldNotReexecuteAReconciledCallWhenTheSuccessorStartsOnANewInstance() throws Exception {
        ExecutionStore store = database.store(TABLE_PREFIX, true);
        child = launch(TakeoverChildMain.MODE_WRITE, marker);
        String content = awaitReady();
        String sessionId = valueOf(content, SESSION_PREFIX);
        String runId = valueOf(content, RUN_PREFIX);
        assertThat(awaitMarker(TakeoverChildMain.CALLED)).withFailMessage("子进程的写工具没有进入：%s",
                read(childLog)).isTrue();

        child.destroyForcibly();
        assertThat(child.waitFor(START_WAIT.toSeconds(), TimeUnit.SECONDS)).as("子进程已经退出").isTrue();

        RunId original = new RunId(runId);
        client = KernelFixture.client(store, new ScriptedFakeModel().willReply(ANSWER, new Usage(1, 1)),
                TakeoverChildMain.writeDefinition(), LEASE, SCAN, new SimpleJsonCodec(), new TransferProbe(marker));
        assertThat(awaitStatus(store, runId, COMPLETE_WAIT)).isEqualTo(RunStatus.FAILED);
        assertThat(store.run(original).orElseThrow().finishCause()).isEqualTo(FinishCause.RECONCILIATION_REQUIRED);

        KernelFixture.shutdown(client);
        client = null;
        String callId = store.toolCalls(original).get(0).callId();
        ReconciliationService reconciliations = new ReconciliationService(store, new DefaultApprovalPolicy(store),
                new SystemClock(), ignored -> {
                });
        assertThat(reconciliations.decide(original, callId, TakeoverChildMain.CALLER,
                ReconciliationDecision.SUCCEEDED, "人工确认已经生效").applied()).isTrue();
        RunRecord successor = store.successorOf(original).orElseThrow();
        assertThat(store.run(successor.runId()).orElseThrow().status()).isEqualTo(RunStatus.QUEUED);

        client = KernelFixture.client(store, new ScriptedFakeModel().willReply(ANSWER, new Usage(1, 1)),
                TakeoverChildMain.writeDefinition(), LEASE, SCAN, new SimpleJsonCodec(), new TransferProbe(marker));
        assertThat(awaitStatus(store, successor.runId().value(), COMPLETE_WAIT)).isEqualTo(RunStatus.COMPLETED);

        assertThat(markerLines()).as("已裁决调用在后继运行里也不重复执行")
                .containsExactly(TakeoverChildMain.CALLED);
        assertThat(store.run(original).orElseThrow().status()).as("原运行保持失败终态").isEqualTo(RunStatus.FAILED);
        List<Entry> entries = store.entries(new SessionId(sessionId), 0L);
        assertThat(entries).filteredOn(entry -> entry.runId().equals(successor.runId())
                && entry.type() == TOOL_RESULT).singleElement().satisfies(entry ->
                        assertThat(((EntryPayload.ToolResult) entry.payload()).status())
                                .isEqualTo(ToolStatus.SUCCEEDED));
        assertThat(entries).filteredOn(entry -> entry.type() == RECONCILIATION_DECIDED).hasSize(1);
    }

    /**
     * 等运行到达指定状态。
     *
     * @param store   执行存储
     * @param id      运行标识
     * @param expected 期望状态
     * @param timeout 最长等待时间
     * @return 在时限内到达时为 true
     * @throws InterruptedException 等待被中断
     */
    private boolean awaitRunStatus(ExecutionStore store, RunId id, RunStatus expected, Duration timeout)
            throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            RunRecord record = store.run(id).orElse(null);
            if (record != null && record.status() == expected) {
                return true;
            }
            Thread.sleep(POLL.toMillis());
        }
        return false;
    }

    private boolean awaitMarker(String line) throws InterruptedException {
        long deadline = System.nanoTime() + START_WAIT.toNanos();
        while (System.nanoTime() < deadline && !markerLines().contains(line)) {
            Thread.sleep(POLL.toMillis());
        }
        return markerLines().contains(line);
    }

    private List<String> markerLines() {
        try {
            return Files.readAllLines(marker, StandardCharsets.UTF_8);
        } catch (IOException exception) {
            return List.of();
        }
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

    private Process launch(String mode, Path marker) throws IOException {
        String java = ProcessHandle.current().info().command().orElse("java");
        String classpath = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
        ProcessBuilder builder = new ProcessBuilder(java, "-cp", classpath, TakeoverChildMain.class.getName(),
                System.getProperty(PROPERTY_PREFIX + ".url"),
                System.getProperty(PROPERTY_PREFIX + ".user", DEFAULT_USER),
                System.getProperty(PROPERTY_PREFIX + ".password", ""),
                TABLE_PREFIX, String.valueOf(LEASE_MILLIS), ready.toString(), mode,
                marker == null ? "" : marker.toString());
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

    /**
     * 父进程的写工具替身：注解与参数结构和子进程的工具完全一致，保证配置快照里的工具结构哈希对得上。
     * 接管方如果错误地重跑这次调用，会在标记文件里留下第二行。
     */
    private static final class TransferProbe {

        /** 标记文件。 */
        private final Path marker;

        /**
         * 用标记文件构造。
         *
         * @param marker 标记文件
         */
        TransferProbe(Path marker) {
            this.marker = marker;
        }

        /**
         * 被错误重跑时留下痕迹。
         *
         * @param amount 金额
         * @return 不会用到
         */
        @AgentTool(name = TakeoverChildMain.TRANSFER_TOOL, description = "转账", riskLevel = RiskLevel.WRITE,
                requiresApproval = ToolOption.DISABLED)
        public String transfer(@ToolParam(value = "金额", name = "amount") String amount) {
            try {
                Files.writeString(marker, "REPLAYED\n", StandardCharsets.UTF_8,
                        StandardOpenOption.CREATE, StandardOpenOption.APPEND);
            } catch (IOException exception) {
                throw new IllegalStateException("写标记文件失败", exception);
            }
            return "transferred:" + amount;
        }
    }

    /**
     * 审批场景的写工具替身：注解与参数结构和子进程的工具完全一致，批准后真正执行时留下标记。
     */
    private static final class ApprovalProbe {

        /** 标记文件。 */
        private final Path marker;

        /**
         * 用标记文件构造。
         *
         * @param marker 标记文件
         */
        ApprovalProbe(Path marker) {
            this.marker = marker;
        }

        /**
         * 批准后执行一次，留下标记。
         *
         * @param amount 金额
         * @return 转账结果
         */
        @AgentTool(name = TakeoverChildMain.TRANSFER_TOOL, description = "转账", riskLevel = RiskLevel.WRITE)
        public String transfer(@ToolParam(value = "金额", name = "amount") String amount) {
            try {
                Files.writeString(marker, "EXECUTED\n", StandardCharsets.UTF_8,
                        StandardOpenOption.CREATE, StandardOpenOption.APPEND);
            } catch (IOException exception) {
                throw new IllegalStateException("写标记文件失败", exception);
            }
            return "transferred:" + amount;
        }
    }
}

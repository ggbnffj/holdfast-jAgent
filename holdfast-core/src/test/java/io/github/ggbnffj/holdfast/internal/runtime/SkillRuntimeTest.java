package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.Budget;
import io.github.ggbnffj.holdfast.OrchestrationMode;
import io.github.ggbnffj.holdfast.RunHandle;
import io.github.ggbnffj.holdfast.RunOutcome;
import io.github.ggbnffj.holdfast.RunSpec;
import io.github.ggbnffj.holdfast.internal.port.InMemoryExecutionStore;
import io.github.ggbnffj.holdfast.internal.port.ManualExecutor;
import io.github.ggbnffj.holdfast.internal.port.ScriptedFakeModel;
import io.github.ggbnffj.holdfast.internal.port.VirtualClock;
import io.github.ggbnffj.holdfast.internal.state.ConfigSnapshots;
import io.github.ggbnffj.holdfast.internal.state.Run;
import io.github.ggbnffj.holdfast.port.ConfigSnapshotHash;
import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.EntryPayload;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.FinishCause;
import io.github.ggbnffj.holdfast.port.HolderToken;
import io.github.ggbnffj.holdfast.port.ModelRequest;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.SessionRecord;
import io.github.ggbnffj.holdfast.port.ToolCall;
import io.github.ggbnffj.holdfast.port.ToolStatus;
import io.github.ggbnffj.holdfast.port.Usage;
import io.github.ggbnffj.holdfast.replay.ReplayMode;
import io.github.ggbnffj.holdfast.replay.ReplayReport;
import io.github.ggbnffj.holdfast.skill.SkillPolicy;
import io.github.ggbnffj.holdfast.skill.SkillSource;
import io.github.ggbnffj.holdfast.skill.SkillTools;
import io.github.ggbnffj.holdfast.testing.SimpleJsonCodec;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 技能加载、分区、LRU 与配置快照校验的端到端测试。
 *
 * 测试接缝说明：
 * 用临时目录构造技能来源，从门面驱动运行；模型脚本按回合发起加载工具调用，装配出的系统提示词可以直接断言。
 * 回放与技能哈希不匹配用同一个存储上的第二个内核验证，不依赖真实时间。
 *
 * @author liushuo
 * @date 2026/12/09
 */
@Timeout(30)
class SkillRuntimeTest {

    private static final String AGENT = "assistant";
    private static final String CHANNEL = "default";
    private static final String CALLER = "alice";
    private static final String INPUT = "开始";
    private static final String ALPHA = "alpha";
    private static final String BETA = "beta";
    private static final String ALPHA_BODY = "alpha-body-规程正文";
    private static final String BETA_BODY = "beta-body-规程正文";
    private static final Usage USAGE = new Usage(2, 1);
    private static final Duration WAIT = Duration.ofSeconds(5);
    private static final Duration LEASE = Duration.ofSeconds(30);
    private static final int QUEUE_LIMIT = 8;
    private static final long FIRST_SEQ = 1L;
    private static final long SECOND_SEQ = 2L;
    private static final long THIRD_SEQ = 3L;
    private static final int OUTSIDE_TURNS = 0;
    private static final int FIRST_TURN = 1;

    @TempDir
    Path root;

    private final VirtualClock clock = new VirtualClock();
    private final InMemoryExecutionStore store = new InMemoryExecutionStore(clock);

    @Test
    void shouldLoadARequiredSkillAtRunStartAndOnlyAdvertiseAllowedSkills() throws IOException {
        skill(ALPHA, "alpha 描述", ALPHA_BODY);
        skill(BETA, "beta 描述", BETA_BODY);
        ScriptedFakeModel model = new ScriptedFakeModel().willReply("完成", USAGE);
        Kernel kernel = kernel(model, new SkillPolicy(List.of(ALPHA), List.of(BETA), List.of()));

        try {
            RunOutcome outcome = await(kernel.start(RunSpec.builder().agent(AGENT).caller(CALLER)
                    .input(INPUT).build()));
            ModelRequest request = model.requests().get(0);

            assertThat(request.systemPrompt()).contains("alpha 描述").contains(ALPHA_BODY)
                    .contains("beta 描述").doesNotContain(BETA_BODY);
            assertThat(outcome.status().name()).isEqualTo("COMPLETED");
            assertThat(entriesOf(outcome)).anySatisfy(entry -> {
                assertThat(entry.payload()).isInstanceOf(EntryPayload.SkillLoaded.class);
                assertThat(((EntryPayload.SkillLoaded) entry.payload()).name()).isEqualTo(ALPHA);
            });
            RunRecord run = store.run(outcome.runId()).orElseThrow();
            assertThat(store.configSnapshot(run.configHash()).orElseThrow().skillHashes())
                    .containsKey(ALPHA).containsKey(BETA);
        } finally {
            kernel.shutdown();
        }
    }

    @Test
    void shouldLoadAnAllowedSkillOnlyThroughTheBuiltInTool() throws IOException {
        skill(ALPHA, "alpha 描述", ALPHA_BODY);
        ScriptedFakeModel model = new ScriptedFakeModel()
                .willCallTools(List.of(new ToolCall("c1", SkillTools.LOAD, "{\"name\":\"" + ALPHA + "\"}")), USAGE)
                .willReply("完成", USAGE);
        Kernel kernel = kernel(model, new SkillPolicy(List.of(), List.of(ALPHA), List.of()));

        try {
            RunOutcome outcome = await(kernel.start(RunSpec.builder().agent(AGENT).caller(CALLER)
                    .input(INPUT).build()));

            assertThat(model.requests()).hasSize(2);
            assertThat(model.requests().get(0).systemPrompt()).doesNotContain(ALPHA_BODY);
            assertThat(model.requests().get(1).systemPrompt()).contains(ALPHA_BODY);
            Entry result = entriesOf(outcome).stream()
                    .filter(entry -> entry.payload() instanceof EntryPayload.ToolResult)
                    .findFirst().orElseThrow();
            assertThat(((EntryPayload.ToolResult) result.payload()).content()).doesNotContain(ALPHA_BODY);
            assertThat(entriesOf(outcome)).anySatisfy(entry ->
                    assertThat(entry.payload()).isInstanceOf(EntryPayload.SkillLoaded.class));
        } finally {
            kernel.shutdown();
        }
    }

    @Test
    void shouldRejectAnUnauthorizedSkillLoad() throws IOException {
        skill(ALPHA, "alpha 描述", ALPHA_BODY);
        skill(BETA, "beta 描述", BETA_BODY);
        ScriptedFakeModel model = new ScriptedFakeModel()
                .willCallTools(List.of(new ToolCall("c1", SkillTools.LOAD, "{\"name\":\"" + ALPHA + "\"}")), USAGE)
                .willReply("完成", USAGE);
        Kernel kernel = kernel(model, new SkillPolicy(List.of(), List.of(BETA), List.of()));

        try {
            RunOutcome outcome = await(kernel.start(RunSpec.builder().agent(AGENT).caller(CALLER)
                    .input(INPUT).build()));

            Entry result = entriesOf(outcome).stream()
                    .filter(entry -> entry.payload() instanceof EntryPayload.ToolResult)
                    .findFirst().orElseThrow();
            EntryPayload.ToolResult payload = (EntryPayload.ToolResult) result.payload();
            assertThat(payload.status()).isEqualTo(ToolStatus.FAILED);
            assertThat(payload.content()).contains("技能未授权加载");
            assertThat(entriesOf(outcome)).noneMatch(entry ->
                    entry.payload() instanceof EntryPayload.SkillLoaded);
        } finally {
            kernel.shutdown();
        }
    }

    @Test
    void shouldLoadAnExplicitOnlySkillOnlyWhenTheToolAsksForIt() throws IOException {
        skill(ALPHA, "alpha 描述", ALPHA_BODY);
        ScriptedFakeModel model = new ScriptedFakeModel()
                .willCallTools(List.of(new ToolCall("c1", SkillTools.LOAD, "{\"name\":\"" + ALPHA + "\"}")), USAGE)
                .willReply("完成", USAGE);
        Kernel kernel = kernel(model, new SkillPolicy(List.of(), List.of(), List.of(ALPHA)));

        try {
            RunOutcome outcome = await(kernel.start(RunSpec.builder().agent(AGENT).caller(CALLER)
                    .input(INPUT).build()));

            assertThat(model.requests()).hasSize(2);
            assertThat(model.requests().get(0).systemPrompt())
                    .doesNotContain("alpha 描述").doesNotContain(ALPHA_BODY);
            assertThat(model.requests().get(1).systemPrompt()).contains(ALPHA_BODY);
            assertThat(entriesOf(outcome)).anySatisfy(entry -> {
                assertThat(entry.payload()).isInstanceOf(EntryPayload.SkillLoaded.class);
                assertThat(((EntryPayload.SkillLoaded) entry.payload()).name()).isEqualTo(ALPHA);
            });
        } finally {
            kernel.shutdown();
        }
    }

    @Test
    void shouldReplayALoadedSkillBodyInFullMode() throws IOException {
        skill(ALPHA, "alpha 描述", ALPHA_BODY);
        ScriptedFakeModel model = new ScriptedFakeModel()
                .willCallTools(List.of(new ToolCall("c1", SkillTools.LOAD, "{\"name\":\"" + ALPHA + "\"}")), USAGE)
                .willReply("完成", USAGE);
        Kernel first = kernel(model, new SkillPolicy(List.of(), List.of(ALPHA), List.of()));
        RunHandle handle = first.start(RunSpec.builder().agent(AGENT).caller(CALLER).input(INPUT).build());
        try {
            await(handle);
        } finally {
            first.shutdown();
        }

        Kernel second = kernel(new ScriptedFakeModel(), new SkillPolicy(List.of(), List.of(ALPHA), List.of()));
        try {
            ReplayReport report = second.replay(handle.runId(), ReplayMode.FULL);

            assertThat(report.completed()).isTrue();
            assertThat(report.skillHashMatched()).isTrue();
            assertThat(report.entriesMatch()).isTrue();
            assertThat(store.entries(report.replaySessionId(), 0L)).anySatisfy(entry -> {
                assertThat(entry.payload()).isInstanceOf(EntryPayload.SkillLoaded.class);
                EntryPayload.SkillLoaded loaded = (EntryPayload.SkillLoaded) entry.payload();
                assertThat(loaded.name()).isEqualTo(ALPHA);
                assertThat(loaded.body()).isEqualTo(ALPHA_BODY);
            });
        } finally {
            second.shutdown();
        }
    }

    @Test
    void shouldUnloadTheOldestSkillWhenTheBudgetIsNotEnough() throws IOException {
        String firstBody = "甲".repeat(3_000);
        String secondBody = "乙".repeat(3_000);
        skill("first", "第一份", firstBody);
        skill("second", "第二份", secondBody);
        ScriptedFakeModel model = new ScriptedFakeModel()
                .willCallTools(List.of(new ToolCall("c1", SkillTools.LOAD, "{\"name\":\"first\"}")), USAGE)
                .willCallTools(List.of(new ToolCall("c2", SkillTools.LOAD, "{\"name\":\"second\"}")), USAGE)
                .willReply("完成", USAGE);
        Kernel kernel = kernel(model, new SkillPolicy(List.of(), List.of("first", "second"), List.of()));

        try {
            RunOutcome outcome = await(kernel.start(RunSpec.builder().agent(AGENT).caller(CALLER)
                    .input(INPUT).build()));

            assertThat(entriesOf(outcome)).anySatisfy(entry -> {
                assertThat(entry.payload()).isInstanceOf(EntryPayload.SkillUnloaded.class);
                EntryPayload.SkillUnloaded unloaded = (EntryPayload.SkillUnloaded) entry.payload();
                assertThat(unloaded.name()).isEqualTo("first");
                assertThat(unloaded.reason()).isEqualTo(SkillTools.UNLOAD_BUDGET);
            });
            assertThat(model.requests().get(2).systemPrompt()).contains(secondBody)
                    .contains("技能未加载：first").doesNotContain(firstBody);
        } finally {
            kernel.shutdown();
        }
    }

    @Test
    void shouldFailTakeoverWhenTheSkillContentChanged() throws IOException {
        skill(ALPHA, "alpha 描述", ALPHA_BODY);
        Kernel first = kernel(new ScriptedFakeModel(), new SkillPolicy(List.of(ALPHA), List.of(), List.of()));
        ConfigSnapshotHash oldHash;
        try {
            oldHash = ConfigSnapshots.hash(definition(), first.skillHashes());
        } finally {
            first.shutdown();
        }
        SessionRecord session = store.createSession(AGENT, CALLER, clock.now());
        RunRecord queued = store.admitRun(session.sessionId(),
                new ExecutionStore.RunDraft(CALLER, null, oldHash, INPUT, clock.now()), QUEUE_LIMIT).run();
        HolderToken token = HolderToken.issue();
        assertThat(store.acquire(session.sessionId(), queued.runId(), token, LEASE)).isTrue();
        Run running = Run.acquire(queued);
        assertThat(store.commit(session.sessionId(), queued.runId(), token, LEASE, List.of(
                new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), FIRST_SEQ,
                        OUTSIDE_TURNS, new EntryPayload.SessionCreated(AGENT))),
                new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), SECOND_SEQ,
                        OUTSIDE_TURNS, new EntryPayload.RunStarted(oldHash))),
                new ExecutionStore.AppendEntry(new Entry(session.sessionId(), queued.runId(), THIRD_SEQ,
                        FIRST_TURN, new EntryPayload.UserMessage(INPUT))),
                new ExecutionStore.UpdateRun(running.record())))).isTrue();
        clock.advance(LEASE.plusSeconds(1L));

        skill(ALPHA, "alpha 描述", BETA_BODY);
        ManualExecutor manual = new ManualExecutor();
        Kernel changed = Kernel.builder()
                .executionStore(store).clock(clock).executor(manual)
                .scanInterval(Duration.ZERO).leaseRenewInterval(Duration.ZERO).leaseTtl(LEASE)
                .jsonCodec(new SimpleJsonCodec())
                .model(CHANNEL, new ScriptedFakeModel())
                .agent(definition())
                .skillSources(SkillSource.directory(root))
                .skillPolicy(new SkillPolicy(List.of(ALPHA), List.of(), List.of()))
                .build();
        try {
            changed.sweepQueuedRuns();
            manual.runAll();

            RunRecord failed = store.run(queued.runId()).orElseThrow();
            assertThat(failed.status().name()).isEqualTo("FAILED");
            assertThat(failed.finishCause().name()).isEqualTo("RECOVERY_FAILED");
            assertThat(store.entries(session.sessionId(), 0L)).noneMatch(entry ->
                    entry.payload() instanceof EntryPayload.RunResumed);
        } finally {
            changed.shutdown();
        }
    }

    @Test
    void shouldFailReplayWhenTheSkillContentChanged() throws IOException {
        skill(ALPHA, "alpha 描述", ALPHA_BODY);
        ScriptedFakeModel model = new ScriptedFakeModel().willReply("完成", USAGE);
        Kernel first = kernel(model, new SkillPolicy(List.of(ALPHA), List.of(), List.of()));
        RunHandle handle = first.start(RunSpec.builder().agent(AGENT).caller(CALLER).input(INPUT).build());
        try {
            await(handle);
        } finally {
            first.shutdown();
        }

        skill(ALPHA, "alpha 描述", BETA_BODY);
        RecordingReplayTelemetry telemetry = new RecordingReplayTelemetry();
        ScriptedFakeModel secondModel = new ScriptedFakeModel().willReply("完成", USAGE);
        Kernel second = kernel(secondModel, new SkillPolicy(List.of(ALPHA), List.of(), List.of()), telemetry);
        try {
            ReplayReport report = second.replay(handle.runId(), ReplayMode.FULL);

            assertThat(report.skillHashMatched()).isFalse();
            assertThat(report.status()).isEqualTo(io.github.ggbnffj.holdfast.port.RunStatus.FAILED);
            assertThat(report.failureReason()).contains("技能内容与配置快照不一致");
            assertThat(telemetry.skillHashMatches()).containsExactly(false);
            assertThat(telemetry.replayRunIds()).containsOnlyNulls();
        } finally {
            second.shutdown();
        }
    }

    private Kernel kernel(ScriptedFakeModel model, SkillPolicy policy) {
        return kernel(model, policy, RunTelemetry.NONE);
    }

    private Kernel kernel(ScriptedFakeModel model, SkillPolicy policy, RunTelemetry telemetry) {
        return Kernel.builder()
                .executionStore(store).clock(clock).scanInterval(Duration.ZERO).leaseRenewInterval(Duration.ZERO)
                .jsonCodec(new SimpleJsonCodec())
                .telemetry(telemetry)
                .model(CHANNEL, model)
                .agent(definition())
                .skillSources(SkillSource.directory(root))
                .skillPolicy(policy)
                .build();
    }

    private static AgentDefinition definition() {
        return AgentDefinition.builder()
                .key(AGENT)
                .systemPrompt("你是助手")
                .modelChannel(CHANNEL)
                .mode(OrchestrationMode.REACT)
                .budget(new Budget(6, 12, 20_000L, Duration.ofMinutes(1)))
                .build();
    }

    private void skill(String name, String description, String body) throws IOException {
        Path directory = Files.createDirectories(root.resolve(name));
        Files.writeString(directory.resolve("SKILL.md"),
                "---\nname: " + name + "\ndescription: " + description + "\n---\n" + body,
                StandardCharsets.UTF_8);
    }

    private List<Entry> entriesOf(RunOutcome outcome) {
        return store.entries(outcome.sessionId(), 0L);
    }

    private static RunOutcome await(RunHandle handle) {
        try {
            return handle.outcome().toCompletableFuture().get(WAIT.toMillis(), TimeUnit.MILLISECONDS);
        } catch (Exception exception) {
            throw new IllegalStateException("等待运行结束失败", exception);
        }
    }

    /**
     * 记录回放结束遥测，用来验证技能哈希不匹配可以被 sink 计数。
     */
    private static final class RecordingReplayTelemetry implements RunTelemetry {

        /** 每次回放结束时的技能哈希结论，按发生顺序。 */
        private final List<Boolean> skillHashMatches = new java.util.concurrent.CopyOnWriteArrayList<>();

        /** 每次回放结束时的回放运行标识，材料校验失败时为空。 */
        private final List<RunId> replayRunIds = new java.util.concurrent.CopyOnWriteArrayList<>();

        /**
         * 记一次回放结束。接口说明见运行遥测。
         *
         * @param replayRunId      回放运行标识，材料校验失败时为空
         * @param originalRunId    原运行标识
         * @param mode             回放模式
         * @param status           回放运行终态
         * @param cause            回放结束原因
         * @param usage            回放累计用量
         * @param elapsedMillis    回放耗时毫秒数
         * @param entriesMatch     执行条目序列是否一致
         * @param completed        回放是否完整执行完成
         * @param skillHashMatched 技能哈希是否与配置快照一致
         */
        @Override
        public void replayFinished(RunId replayRunId, RunId originalRunId, ReplayMode mode, RunStatus status,
                FinishCause cause, Usage usage, long elapsedMillis, boolean entriesMatch, boolean completed,
                boolean skillHashMatched) {
            replayRunIds.add(replayRunId);
            skillHashMatches.add(skillHashMatched);
        }

        /**
         * 技能哈希结论，按发生顺序。
         *
         * @return 结论列表
         */
        private List<Boolean> skillHashMatches() {
            return List.copyOf(skillHashMatches);
        }

        /**
         * 回放运行标识，按发生顺序。
         *
         * @return 标识列表
         */
        private List<RunId> replayRunIds() {
            return new java.util.ArrayList<>(replayRunIds);
        }
    }
}

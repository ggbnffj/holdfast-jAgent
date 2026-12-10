package io.github.ggbnffj.holdfast.port;

import io.github.ggbnffj.holdfast.AgentEvent;
import io.github.ggbnffj.holdfast.architecture.PublicSurfaceList;
import io.github.ggbnffj.holdfast.testing.SimpleJsonCodec;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 端口词汇的规则测试：各层共用的一套值对象自己守住的约束。
 *
 * 测试接缝说明：
 * 纯内存对象，不涉及存储。重点是几份长期有效的对照表：条目类型的代码一旦落库就不能改，所以与公开面清单
 * 逐项对照；模型错误的九类是模型端口的契约，适配器按它映射；结束原因到终态的对应关系只写一份。
 * 依据：设计 9.7、13.5 与模型端口一节。
 *
 * @author liushuo
 * @date 2026/12/05
 */
class PortVocabularyTest {

    private static final Instant T0 = Instant.parse("2026-01-01T00:00:00Z");
    private static final String CALLER = "alice";
    private static final String INPUT = "你好";
    private static final String REQUEST_ID = "req-1";
    private static final int NO_TURNS = 0;
    private static final int FINISH_CAUSES = 12;
    private static final int MODEL_ERROR_CATEGORIES = 9;
    private static final int RUN_STATUSES = 8;
    private static final int OUTSIDE_TURNS = 0;
    private static final int LIST_CAPACITY = 16;

    private static RunRecord record(RunStatus status, FinishCause cause, String requestId) {
        return new RunRecord(new RunId("r1"), new SessionId("s1"), status, CALLER, requestId,
                new ConfigSnapshotHash("abc123"), INPUT, cause, NO_TURNS, 0, Usage.NONE, T0, null);
    }

    @Test
    void entryTypeCodesShouldMatchThePublicSurfaceList() {
        List<String> codes = Arrays.stream(EntryType.values()).map(EntryType::code).toList();
        List<String> listed = PublicSurfaceList.load().entries().stream()
                .filter(entry -> entry.kind() == PublicSurfaceList.Kind.ENTRY)
                .map(PublicSurfaceList.Entry::value)
                .toList();

        assertThat(codes).containsExactly("session.created", "run.started", "run.resumed", "route.decided",
                "skill.loaded", "skill.unloaded", "message.user", "message.assistant", "tool.call", "tool.result",
                "run.finished", "summary.compaction", "approval.requested", "approval.decided",
                "reconciliation.decided", "stage.started", "stage.finished", "node.started", "node.finished");
        assertThat(codes).as("条目类型是落库的契约，代码与公开面清单必须逐项一致").containsExactlyElementsOf(listed);
    }

    @Test
    void modelErrorsShouldFallIntoExactlyNineCategories() {
        List<String> names = Arrays.stream(ModelErrorCategory.values()).map(Enum::name).toList();

        assertThat(names).hasSize(MODEL_ERROR_CATEGORIES).containsExactly("RATE_LIMITED", "SERVICE_UNAVAILABLE",
                "CONNECTION_FAILED", "TIMEOUT", "CONTEXT_OVERFLOW", "AUTHENTICATION_FAILED", "INVALID_REQUEST",
                "CONTENT_FILTERED", "UNPARSEABLE_RESPONSE");
    }

    @Test
    void everyFinishCauseShouldDecideItsTerminalStatus() {
        assertThat(FinishCause.values()).hasSize(FINISH_CAUSES);
        assertThat(FinishCause.GOAL_REACHED.terminalStatus()).isEqualTo(RunStatus.COMPLETED);
        assertThat(FinishCause.CANCELLED.terminalStatus()).isEqualTo(RunStatus.CANCELLED);
        for (FinishCause cause : FinishCause.values()) {
            if (cause != FinishCause.GOAL_REACHED && cause != FinishCause.CANCELLED) {
                assertThat(cause.terminalStatus()).as(cause.name()).isEqualTo(RunStatus.FAILED);
            }
        }
    }

    @Test
    void runStatusesShouldMatchTheStateDiagram() {
        List<String> names = Arrays.stream(RunStatus.values()).map(Enum::name).toList();

        List<RunStatus> terminal = Arrays.stream(RunStatus.values()).filter(RunStatus::terminal).toList();

        assertThat(names).hasSize(RUN_STATUSES).containsExactly("QUEUED", "RUNNING", "RECOVERING", "WAITING",
                "FINISHING", "COMPLETED", "FAILED", "CANCELLED");
        assertThat(terminal).containsExactly(RunStatus.COMPLETED, RunStatus.FAILED, RunStatus.CANCELLED);
    }

    @Test
    void runEventsShouldCarryResumeCauseAndSuspensionConditions() {
        SessionId sessionId = new SessionId("s1");
        RunId runId = new RunId("r1");

        AgentEvent.RunResuming resuming = new AgentEvent.RunResuming(sessionId, 1L, runId, ResumeCause.SIGNAL);
        assertThat(resuming.cause()).isEqualTo(ResumeCause.SIGNAL);
        assertThatThrownBy(() -> new AgentEvent.RunResuming(sessionId, 1L, runId, null))
                .isInstanceOf(NullPointerException.class);

        AgentEvent.RunSuspended suspended = new AgentEvent.RunSuspended(sessionId, runId, List.of("approval"),
                T0, "APPROVAL");
        assertThat(suspended.signalKeys()).containsExactly("approval");
        assertThatThrownBy(() -> new AgentEvent.RunSuspended(sessionId, runId, List.of(), null, "APPROVAL"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(new EntryPayload.RunResumed().cause()).isEqualTo(ResumeCause.TAKEOVER);
    }

    @Test
    void legacyRunResumedPayloadsShouldMigrateToTakeover() {
        SimpleJsonCodec codec = new SimpleJsonCodec();

        EntryPayload.RunResumed legacy = codec.decode("{}", EntryPayload.RunResumed.class);
        assertThat(legacy.cause()).as("一期条目没有 cause 字段，读取时按接管处理").isEqualTo(ResumeCause.TAKEOVER);

        EntryPayload.RunResumed signaled = codec.decode("{\"cause\":\"SIGNAL\"}",
                EntryPayload.RunResumed.class);
        assertThat(signaled.cause()).isEqualTo(ResumeCause.SIGNAL);
    }

    @Test
    void usageShouldAddUpAndNeverGoNegative() {
        assertThat(new Usage(3, 5).plus(new Usage(2, 1))).isEqualTo(new Usage(5, 6));
        assertThat(Usage.NONE.plus(new Usage(2, 1))).isEqualTo(new Usage(2, 1));
        assertThatThrownBy(() -> new Usage(-1, 0)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new Usage(0, -1)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void aRunRecordShouldCarryAFinishCauseExactlyWhenItHasEnded() {
        assertThat(record(RunStatus.QUEUED, null, null).finishCause()).isNull();
        assertThat(record(RunStatus.FAILED, FinishCause.CALL_FAILED, null).finishCause())
                .isEqualTo(FinishCause.CALL_FAILED);

        assertThatThrownBy(() -> record(RunStatus.RUNNING, FinishCause.CALL_FAILED, null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> record(RunStatus.COMPLETED, null, null)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void anIdempotencyKeyShouldAppearOnlyWhenARequestIdWasGiven() {
        assertThat(record(RunStatus.QUEUED, null, REQUEST_ID).idempotencyKey())
                .contains(new IdempotencyKey(CALLER, REQUEST_ID));
        assertThat(record(RunStatus.QUEUED, null, null).idempotencyKey()).isEmpty();
    }

    @Test
    void anEntryShouldStartAtSequenceOneAndTakeItsTypeFromThePayload() {
        SessionId sessionId = new SessionId("s1");
        RunId runId = new RunId("r1");
        Entry entry = new Entry(sessionId, runId, 1L, OUTSIDE_TURNS, new EntryPayload.UserMessage(INPUT));

        assertThat(entry.type()).isEqualTo(EntryType.MESSAGE_USER);
        assertThatThrownBy(() -> new Entry(sessionId, runId, 0L, OUTSIDE_TURNS, new EntryPayload.UserMessage(INPUT)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new Entry(sessionId, runId, 1L, -1, new EntryPayload.UserMessage(INPUT)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void payloadsShouldMapToTheirEntryTypes() {
        List<EntryPayload> payloads = List.of(
                new EntryPayload.SessionCreated("assistant"),
                new EntryPayload.RunStarted(new ConfigSnapshotHash("abc123")),
                new EntryPayload.UserMessage(INPUT),
                new EntryPayload.AssistantMessage(INPUT, Usage.NONE),
                new EntryPayload.RunFinished(RunStatus.COMPLETED, FinishCause.GOAL_REACHED, Usage.NONE),
                new EntryPayload.ApprovalRequested("c1", "write", "{}", RiskLevel.WRITE, null, "tenant-a", null),
                new EntryPayload.ApprovalDecided("c1", ApprovalStatus.APPROVED, "bob", "同意", Instant.EPOCH),
                new EntryPayload.ReconciliationDecided("c1", ReconciliationDecision.SUCCEEDED, "bob", "已核对",
                        Instant.EPOCH, new RunId("r0")),
                new EntryPayload.StageStarted("理解", Usage.NONE, Instant.EPOCH),
                new EntryPayload.StageFinished("理解", "ADVANCE", "阶段完成", Usage.NONE, Instant.EPOCH, "收集"));

        assertThat(payloads).extracting(EntryPayload::type).containsExactly(
                EntryType.SESSION_CREATED, EntryType.RUN_STARTED, EntryType.MESSAGE_USER,
                EntryType.MESSAGE_ASSISTANT, EntryType.RUN_FINISHED, EntryType.APPROVAL_REQUESTED,
                EntryType.APPROVAL_DECIDED, EntryType.RECONCILIATION_DECIDED, EntryType.STAGE_STARTED,
                EntryType.STAGE_FINISHED);
    }

    @Test
    void aFinishedEntryShouldRequireATerminalStatus() {
        assertThatThrownBy(() -> new EntryPayload.RunFinished(RunStatus.RUNNING, FinishCause.CALL_FAILED,
                Usage.NONE)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void identifiersShouldRefuseBlankText() {
        assertThatThrownBy(() -> new SessionId("")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new RunId(" ")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new HolderToken("")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ConfigSnapshotHash(" ")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new IdempotencyKey(CALLER, " ")).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void holderTokensShouldDifferPerIssue() {
        assertThat(HolderToken.issue()).isNotEqualTo(HolderToken.issue());
    }

    @Test
    void aModelRequestShouldFreezeItsMessages() {
        List<ModelMessage> source = new ArrayList<>(LIST_CAPACITY);
        source.add(ModelMessage.user(INPUT));
        ModelRequest request = new ModelRequest("你是助理。", source);
        source.clear();

        assertThat(request.messages()).containsExactly(ModelMessage.user(INPUT));
        assertThatThrownBy(() -> request.messages().add(ModelMessage.assistant("你好"))).isInstanceOf(
                UnsupportedOperationException.class);
        assertThat(ModelMessage.assistant(INPUT).role()).isEqualTo(ModelMessage.Role.ASSISTANT);
    }

    @Test
    void aModelExceptionShouldAlwaysCarryACategory() {
        assertThat(new ModelException(ModelErrorCategory.TIMEOUT, "超时").category())
                .isEqualTo(ModelErrorCategory.TIMEOUT);
        assertThatThrownBy(() -> new ModelException(null, "没有类别")).isInstanceOf(NullPointerException.class);
    }

    @Test
    void aRunDraftShouldNeedItsCallerSnapshotInputAndTime() {
        assertThatThrownBy(() -> new ExecutionStore.RunDraft(CALLER, null, null, INPUT, T0))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new ExecutionStore.RunDraft(CALLER, null, new ConfigSnapshotHash("abc123"), null, T0))
                .isInstanceOf(NullPointerException.class);
    }
}

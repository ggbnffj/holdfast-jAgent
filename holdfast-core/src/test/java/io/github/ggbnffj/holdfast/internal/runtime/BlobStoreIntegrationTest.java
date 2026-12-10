package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.AgentSession;
import io.github.ggbnffj.holdfast.AgentTool;
import io.github.ggbnffj.holdfast.Budget;
import io.github.ggbnffj.holdfast.Message;
import io.github.ggbnffj.holdfast.RunHandle;
import io.github.ggbnffj.holdfast.SessionSpec;
import io.github.ggbnffj.holdfast.internal.port.InMemoryBlobStore;
import io.github.ggbnffj.holdfast.internal.port.InMemoryExecutionStore;
import io.github.ggbnffj.holdfast.internal.port.ManualExecutor;
import io.github.ggbnffj.holdfast.internal.port.ScriptedFakeModel;
import io.github.ggbnffj.holdfast.internal.port.VirtualClock;
import io.github.ggbnffj.holdfast.port.BlobStore;
import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.EntryPayload;
import io.github.ggbnffj.holdfast.port.FinishCause;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.ToolCall;
import io.github.ggbnffj.holdfast.port.Usage;
import io.github.ggbnffj.holdfast.replay.ReplayMode;
import io.github.ggbnffj.holdfast.replay.ReplayReport;
import io.github.ggbnffj.holdfast.testing.SimpleJsonCodec;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 大对象转存的端到端契约：超过阈值时条目只留引用与截断摘要，全文可在存储里按哈希取回。
 *
 * 测试接缝说明：
 * 从门面驱动一次带工具调用的运行，使用内存存储、内存大对象存储与脚本化假模型，不用 sleep。
 *
 * @author liushuo
 * @date 2026/12/09
 */
class BlobStoreIntegrationTest {

    /** 智能体键。 */
    private static final String AGENT_KEY = "assistant";

    /** 调用者。 */
    private static final String CALLER = "alice";

    /** 模型渠道。 */
    private static final String CHANNEL = "default";

    /** 工具名。 */
    private static final String TOOL = "big";

    /** 内联上限。 */
    private static final int INLINE_BYTES = 64;

    /** 大对象上限。 */
    private static final int BLOB_BYTES = 4096;

    /** 大对象正文。 */
    private static final String FULL = "x".repeat(300);

    /** 测试时钟。 */
    private final VirtualClock clock = new VirtualClock();

    /** 手动执行器。 */
    private final ManualExecutor executor = new ManualExecutor();

    /** 脚本化假模型。 */
    private final ScriptedFakeModel model = new ScriptedFakeModel();

    /** 大对象存储。 */
    private final InMemoryBlobStore blobs = new InMemoryBlobStore(BLOB_BYTES);

    @Test
    void shouldSpillOversizedToolResultAndKeepOnlyAReferenceInTheEntry() {
        Kernel kernel = kernel();
        model.willCallTools(List.of(new ToolCall("c1", TOOL, "{}")), new Usage(1, 1));
        model.willReply("完成", new Usage(1, 1));
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));

        RunHandle handle = session.send(Message.of("调用大工具"));
        executor.runAll();
        handle.outcome().toCompletableFuture().join();

        assertThat(handle.outcome().toCompletableFuture().join().status()).isEqualTo(RunStatus.COMPLETED);
        EntryPayload.ToolResult result = session.entries(0L).stream()
                .map(Entry::payload)
                .filter(EntryPayload.ToolResult.class::isInstance)
                .map(EntryPayload.ToolResult.class::cast)
                .findFirst()
                .orElseThrow();
        assertThat(result.blobRef()).isNotNull();
        assertThat(result.truncated()).isTrue();
        assertThat(result.content().length()).isLessThan(FULL.length());

        String hash = BlobStore.hashOf(result.blobRef()).orElseThrow();
        assertThat(blobs.get(hash)).isPresent();
        assertThat(blobs.get(hash).orElseThrow().content()).isEqualTo(FULL);
    }

    @Test
    void shouldFailReplayWhenTheBlobReferenceCanNoLongerBeResolved() {
        Kernel kernel = kernel();
        model.willCallTools(List.of(new ToolCall("c1", TOOL, "{}")), new Usage(1, 1));
        model.willReply("完成", new Usage(1, 1));
        AgentSession session = kernel.open(SessionSpec.of(AGENT_KEY, CALLER));
        RunHandle handle = session.send(Message.of("调用大工具"));
        executor.runAll();
        handle.outcome().toCompletableFuture().join();

        String hash = session.entries(0L).stream()
                .map(Entry::payload)
                .filter(EntryPayload.ToolResult.class::isInstance)
                .map(EntryPayload.ToolResult.class::cast)
                .map(EntryPayload.ToolResult::blobRef)
                .map(BlobStore::hashOf)
                .flatMap(Optional::stream)
                .findFirst()
                .orElseThrow();
        assertThat(blobs.delete(hash)).isTrue();

        ReplayReport report = kernel.replay(handle.runId(), ReplayMode.FULL);

        assertThat(report.completed()).isFalse();
        assertThat(report.status()).isEqualTo(RunStatus.FAILED);
        assertThat(report.finishCause()).isEqualTo(FinishCause.RECOVERY_FAILED);
        assertThat(report.failureReason()).contains("大对象引用无法解析");
    }

    /**
     * 构造一个启用大对象转存的内核。
     *
     * @return 内核
     */
    private Kernel kernel() {
        AgentDefinition definition = AgentDefinition.builder()
                .key(AGENT_KEY)
                .systemPrompt("你是助理。")
                .modelChannel(CHANNEL)
                .tools(TOOL)
                .budget(new Budget(12, 40, 40_000L, Duration.ofMinutes(5)))
                .build();
        return Kernel.builder()
                .executionStore(new InMemoryExecutionStore(clock))
                .clock(clock)
                .executor(executor)
                .scanInterval(Duration.ZERO)
                .jsonCodec(new SimpleJsonCodec())
                .tools(new BigTool())
                .toolResultMaxBytes(INLINE_BYTES)
                .blobStore(blobs, INLINE_BYTES)
                .model(CHANNEL, model)
                .agent(definition)
                .build();
    }

    /**
     * 返回超长文本的工具。
     */
    static final class BigTool {

        /**
         * 返回固定长度的长文本。
         *
         * @return 长文本
         */
        @AgentTool(name = TOOL, description = "返回长文本")
        public String big() {
            return FULL;
        }
    }
}

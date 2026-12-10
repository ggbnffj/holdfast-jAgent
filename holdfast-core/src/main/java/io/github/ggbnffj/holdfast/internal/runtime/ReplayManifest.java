package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.port.ConfigSnapshot;
import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.EntryPayload;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.RunAttemptRecord;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.ToolStatus;

import java.util.ArrayList;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Objects;

/**
 * 回放清单：一次运行可回放所需的全部事实。
 *
 * 职责说明：
 * 由条目、运行尝试记录、配置快照与技能哈希组成，不另存提示词。工具结果以条目里的截断版为准，
 * 只给出调用标识、状态、摘要、截断标记与条目引用；全文留给大对象端口。清单只读，不改动原会话。
 *
 * 约束说明：
 * 属于内核内部，不在公开面上。校验失败时抛出带原因的不匹配异常，由回放器转成明确的回放失败，不猜、不降级。
 *
 * @author liushuo
 * @date 2026/12/08
 */
final class ReplayManifest {

    /** 运行不存在时报告的原因。 */
    private static final String RUN_ABSENT = "运行不存在：";

    /** 配置快照缺失时报告的原因。 */
    private static final String SNAPSHOT_ABSENT = "配置快照缺失：";

    /** 运行与尝试的配置哈希不一致时报告的原因。 */
    private static final String CONFIG_MISMATCH = "运行尝试的配置快照哈希不一致：";

    /** 运行与配置快照的哈希不一致时报告的原因。 */
    private static final String SNAPSHOT_MISMATCH = "配置快照与运行钉住的哈希不一致：";

    /** 尝试之间的技能哈希不一致时报告的原因。 */
    private static final String SKILL_MISMATCH = "运行尝试的技能哈希不一致：";

    /** 所属运行。 */
    private final RunRecord run;

    /** 本次运行的条目，按顺序号升序。 */
    private final List<Entry> entries;

    /** 运行的全部尝试，按尝试序号升序。 */
    private final List<RunAttemptRecord> attempts;

    /** 运行钉住的配置快照，缺失时为空。 */
    private final ConfigSnapshot snapshot;

    /**
     * 用运行、条目、尝试与配置快照构造。
     *
     * @param run      运行记录
     * @param entries  会话条目
     * @param attempts 运行尝试
     * @param snapshot 配置快照
     */
    private ReplayManifest(RunRecord run, List<Entry> entries, List<RunAttemptRecord> attempts,
            ConfigSnapshot snapshot) {
        this.run = Objects.requireNonNull(run, "运行记录不能为空");
        this.entries = List.copyOf(entries);
        this.attempts = List.copyOf(attempts);
        this.snapshot = snapshot;
    }

    /**
     * 读一次运行的回放材料。只读，不改动会话、台账或运行状态。
     *
     * @param store 执行存储
     * @param runId 运行标识
     * @return 回放清单
     * @throws NoSuchElementException 运行不存在
     */
    static ReplayManifest load(ExecutionStore store, RunId runId) {
        Objects.requireNonNull(store, "执行存储不能为空");
        Objects.requireNonNull(runId, "运行标识不能为空");
        RunRecord run = store.run(runId)
                .orElseThrow(() -> new NoSuchElementException(RUN_ABSENT + runId.value()));
        List<Entry> entries = store.entries(run.sessionId(), 0L).stream()
                .filter(entry -> entry.runId().equals(runId))
                .toList();
        return new ReplayManifest(run, entries, store.runAttempts(runId),
                store.configSnapshot(run.configHash()).orElse(null));
    }

    /**
     * 校验清单完整且哈希一致：配置快照存在、尝试钉住的配置哈希相同、技能哈希一致。
     *
     * @return 自身，便于链式使用
     * @throws IllegalStateException 材料缺失或哈希不一致
     */
    ReplayManifest verify() {
        if (snapshot == null) {
            throw new IllegalStateException(SNAPSHOT_ABSENT + run.configHash().value());
        }
        if (!snapshot.hash().equals(run.configHash())) {
            throw new IllegalStateException(SNAPSHOT_MISMATCH + snapshot.hash().value() + " / "
                    + run.configHash().value());
        }
        String pinnedSkill = skillHash();
        for (RunAttemptRecord attempt : attempts) {
            if (!run.configHash().value().equals(attempt.configHash())) {
                throw new IllegalStateException(CONFIG_MISMATCH + attempt.attemptNo() + " 是 "
                        + attempt.configHash() + " / " + run.configHash().value());
            }
            if (!Objects.equals(pinnedSkill, attempt.skillHash())) {
                throw new IllegalStateException(SKILL_MISMATCH + attempt.attemptNo() + " 是 " + attempt.skillHash()
                        + " / " + pinnedSkill);
            }
        }
        return this;
    }

    /**
     * 运行记录。
     *
     * @return 运行记录
     */
    RunRecord run() {
        return run;
    }

    /**
     * 本次运行的条目。
     *
     * @return 条目列表
     */
    List<Entry> entries() {
        return entries;
    }

    /**
     * 运行尝试。
     *
     * @return 尝试列表
     */
    List<RunAttemptRecord> attempts() {
        return attempts;
    }

    /**
     * 运行钉住的配置快照。
     *
     * @return 配置快照，可能为空
     */
    ConfigSnapshot snapshot() {
        return snapshot;
    }

    /**
     * 本次运行的技能哈希：所有尝试取同一个值，都没有时为空。
     *
     * @return 技能哈希
     */
    String skillHash() {
        for (RunAttemptRecord attempt : attempts) {
            if (attempt.skillHash() != null) {
                return attempt.skillHash();
            }
        }
        return null;
    }

    /**
     * 工具结果引用：从条目里的工具结果派生，摘要与截断标记沿用条目，引用指向条目本身。
     *
     * @return 工具结果引用列表，按条目顺序
     */
    List<ToolResultRef> toolResults() {
        List<ToolResultRef> results = new ArrayList<>();
        for (Entry entry : entries) {
            if (entry.runId().equals(run.runId()) && entry.payload() instanceof EntryPayload.ToolResult result) {
                results.add(new ToolResultRef(result.callId(), result.status(), result.content(), result.truncated(),
                        "entry:" + entry.seq()));
            }
        }
        return results;
    }

    /**
     * 一条工具结果引用。
     *
     * @param callId    调用标识
     * @param status    结果状态
     * @param summary   结果摘要，即条目里的截断版正文
     * @param truncated 条目落库时是否截断过
     * @param ref       条目引用
     */
    record ToolResultRef(String callId, ToolStatus status, String summary, boolean truncated, String ref) {

        /**
         * 校验调用标识、状态与引用存在。
         */
        public ToolResultRef {
            Objects.requireNonNull(callId, "调用标识不能为空");
            Objects.requireNonNull(status, "结果状态不能为空");
            Objects.requireNonNull(summary, "结果摘要不能为空");
            Objects.requireNonNull(ref, "条目引用不能为空");
        }
    }
}

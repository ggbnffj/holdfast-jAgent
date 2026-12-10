package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.EntryPayload;
import io.github.ggbnffj.holdfast.port.EntryType;
import io.github.ggbnffj.holdfast.port.ModelChunk;
import io.github.ggbnffj.holdfast.port.ModelErrorCategory;
import io.github.ggbnffj.holdfast.port.RunAttemptRecord;
import io.github.ggbnffj.holdfast.port.ToolCall;
import io.github.ggbnffj.holdfast.port.ToolStatus;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;

/**
 * 回放脚本：从原运行条目与运行尝试里整理出模型输出序列、录制的工具结果与审批旁路条目。
 *
 * 职责说明：
 * 全量回放按尝试顺序还原模型输出：完成的尝试按助手与工具调用条目重建成流式片段，失败的尝试重建成同样的错误类别；
 * 取消的尝试重建成取消。工具结果按调用标识、以及工具名加参数两种方式索引，分别供全量回放与半回放取用。
 * 审批请求、审批决定与恢复条目属于旁路事实，按原顺序附在对应工具结果之前重放，不触发通知或审批流程。
 *
 * 约束说明：
 * 属于内核内部，不在公开面上。只读原运行条目，不改动原会话。全量模式不接受压缩与对账条目，也不接受运行中插话，
 * 缺少工具结果或尝试与条目结构不一致时明确失败，不猜。半回放不要求原运行完全没有审批等条目，因为真实模型会重新
 * 决定调用顺序。
 *
 * @author liushuo
 * @date 2026/12/08
 */
final class ReplayScript {

    /** 全量回放不接受的条目类型：它们会改变模型输入或注入人工裁决。 */
    private static final Set<EntryType> UNSUPPORTED = Set.of(EntryType.SUMMARY_COMPACTION,
            EntryType.RECONCILIATION_DECIDED);

    /** 需要按原顺序重放的旁路条目：审批、恢复与按需技能加载事实。 */
    private static final Set<EntryType> SIDE = Set.of(EntryType.APPROVAL_REQUESTED, EntryType.APPROVAL_DECIDED,
            EntryType.RUN_RESUMED, EntryType.SKILL_LOADED, EntryType.SKILL_UNLOADED, EntryType.ROUTE_DECIDED);

    /** 全量回放不接受运行中插话的说明。 */
    private static final String INTERJECTION_UNSUPPORTED = "全量回放不支持运行中插话的条目";

    /** 回合结构不完整时报告的原因。 */
    private static final String TURN_INCONSISTENT = "回放材料里的回合结构不完整：回合 ";

    /** 尝试与条目不一致时报告的原因。 */
    private static final String ATTEMPT_INCONSISTENT = "回放材料里的尝试与条目不一致：尝试 ";

    /** 无法确定性回放的尝试类别。 */
    private static final String ATTEMPT_UNSUPPORTED = "回放材料里的尝试无法确定性回放：尝试 ";

    /** 录制工具结果缺失时报告的原因。 */
    private static final String RESULT_MISSING = "录制工具结果缺失：调用 ";

    /** 工具结果没有对应调用时报告的原因。 */
    private static final String CALL_MISSING = "录制工具结果没有对应的工具调用：调用 ";

    /** 取消尝试的错误类别。 */
    private static final String CANCELLED = "CANCELLED";

    /** 本地超时尝试的错误类别。 */
    private static final String TIMED_OUT = "TIMED_OUT";

    /** 崩溃打断尝试的错误类别。 */
    private static final String ABORTED = "ABORTED";

    /** 没有具体错误类别的失败尝试。 */
    private static final String FAILED = "FAILED";

    /** 每一步模型输出的来源，按回放顺序。 */
    private final List<Step> steps;

    /** 调用标识到录制结果的映射。 */
    private final Map<String, RecordedResult> byCallId;

    /** 工具名加参数到录制结果的队列映射。 */
    private final Map<ResultKey, Deque<RecordedResult>> byCall;

    /** 按原顺序重放的旁路条目，非全量模式为空。 */
    private final List<Entry> sideEntries;

    /** 调用标识到原工具结果条目顺序号的映射。 */
    private final Map<String, Long> resultSeqs;

    /**
     * 用步骤、两种索引、旁路条目与结果顺序号构造。
     *
     * @param steps        每一步模型输出的来源
     * @param byCallId     调用标识到录制结果的映射
     * @param byCall       工具名加参数到录制结果队列的映射
     * @param sideEntries  按原顺序重放的旁路条目
     * @param resultSeqs   调用标识到原工具结果条目顺序号的映射
     */
    private ReplayScript(List<Step> steps, Map<String, RecordedResult> byCallId,
            Map<ResultKey, Deque<RecordedResult>> byCall, List<Entry> sideEntries, Map<String, Long> resultSeqs) {
        this.steps = List.copyOf(steps);
        this.byCallId = Map.copyOf(byCallId);
        this.byCall = byCall;
        this.sideEntries = List.copyOf(sideEntries);
        this.resultSeqs = Map.copyOf(resultSeqs);
    }

    /**
     * 从原运行条目与尝试整理回放脚本。
     *
     * @param entries  原运行的条目，按顺序号升序
     * @param attempts 原运行的尝试，按尝试序号升序
     * @param strict   是否按全量回放校验材料结构
     * @return 回放脚本
     * @throws IllegalStateException 全量回放的材料结构不完整或含不支持的条目
     */
    static ReplayScript from(List<Entry> entries, List<RunAttemptRecord> attempts, boolean strict) {
        Objects.requireNonNull(entries, "条目列表不能为空");
        Objects.requireNonNull(attempts, "尝试列表不能为空");
        Map<String, EntryPayload.ToolCallRequest> calls = new LinkedHashMap<>();
        Map<String, RecordedResult> byCallId = new LinkedHashMap<>();
        Map<ResultKey, Deque<RecordedResult>> byCall = new LinkedHashMap<>();
        for (Entry entry : entries) {
            if (strict && UNSUPPORTED.contains(entry.type())) {
                throw new IllegalStateException(TURN_INCONSISTENT + entry.type().code() + " 不支持");
            }
            if (entry.payload() instanceof EntryPayload.UserMessage user && user.interjection() && strict) {
                throw new IllegalStateException(INTERJECTION_UNSUPPORTED);
            }
            if (entry.payload() instanceof EntryPayload.ToolCallRequest call) {
                calls.put(call.callId(), call);
            }
        }
        Map<String, Long> resultSeqs = new LinkedHashMap<>();
        for (Entry entry : entries) {
            if (!(entry.payload() instanceof EntryPayload.ToolResult result)) {
                continue;
            }
            EntryPayload.ToolCallRequest call = calls.get(result.callId());
            if (call == null) {
                if (strict) {
                    throw new IllegalStateException(CALL_MISSING + result.callId());
                }
                continue;
            }
            RecordedResult recorded = new RecordedResult(call.callId(), call.toolName(), call.arguments(),
                    result.status(), result.content(), result.truncated(), result.blobRef());
            byCallId.put(recorded.callId(), recorded);
            byCall.computeIfAbsent(new ResultKey(recorded.toolName(), recorded.arguments()),
                    ignored -> new ArrayDeque<>()).addLast(recorded);
            resultSeqs.put(result.callId(), entry.seq());
        }
        if (strict) {
            for (EntryPayload.ToolCallRequest call : calls.values()) {
                if (!byCallId.containsKey(call.callId())) {
                    throw new IllegalStateException(RESULT_MISSING + call.callId());
                }
            }
        }
        List<Entry> sideEntries = strict ? sideEntries(entries) : List.of();
        List<Step> steps = strict ? buildSteps(entries, attempts) : List.of();
        return new ReplayScript(steps, byCallId, byCall, sideEntries, resultSeqs);
    }

    /**
     * 按原顺序收集旁路条目：审批与恢复事实。
     *
     * @param entries 原运行的条目
     * @return 旁路条目
     */
    private static List<Entry> sideEntries(List<Entry> entries) {
        List<Entry> sides = new ArrayList<>();
        for (Entry entry : entries) {
            if (SIDE.contains(entry.type())) {
                sides.add(entry);
            }
        }
        return sides;
    }

    /**
     * 按尝试顺序把条目还原成模型输出步骤。没有尝试记录时退回按回合还原，兼容旧材料。
     *
     * @param entries  原运行的条目
     * @param attempts 原运行的尝试
     * @return 每一步模型输出的来源
     * @throws IllegalStateException 回合或尝试结构不完整
     */
    private static List<Step> buildSteps(List<Entry> entries, List<RunAttemptRecord> attempts) {
        Map<Integer, List<Entry>> turns = new TreeMap<>();
        for (Entry entry : entries) {
            if (entry.turnNo() > 0) {
                turns.computeIfAbsent(entry.turnNo(), ignored -> new ArrayList<>()).add(entry);
            }
        }
        if (attempts.isEmpty()) {
            List<Step> steps = new ArrayList<>(turns.size());
            for (Map.Entry<Integer, List<Entry>> turn : turns.entrySet()) {
                EntryPayload.AssistantMessage assistant = assistantOf(turn.getValue());
                if (assistant == null) {
                    if (hasToolPayload(turn.getValue())) {
                        throw new IllegalStateException(TURN_INCONSISTENT + turn.getKey() + " 缺少助手条目");
                    }
                    continue;
                }
                steps.add(Step.chunks(chunksOf(turn.getValue(), assistant)));
            }
            return steps;
        }
        List<Step> steps = new ArrayList<>(attempts.size());
        Set<Integer> covered = new HashSet<>();
        for (RunAttemptRecord attempt : attempts) {
            covered.add(attempt.attemptNo());
            List<Entry> turnEntries = turns.getOrDefault(attempt.attemptNo(), List.of());
            EntryPayload.AssistantMessage assistant = assistantOf(turnEntries);
            if (assistant != null && attempt.errorCategory() != null) {
                throw new IllegalStateException(ATTEMPT_INCONSISTENT + attempt.attemptNo() + " 同时有助手条目与失败类别");
            }
            if (assistant != null) {
                steps.add(Step.chunks(chunksOf(turnEntries, assistant)));
            } else if (attempt.errorCategory() == null) {
                throw new IllegalStateException(TURN_INCONSISTENT + attempt.attemptNo() + " 缺少助手条目");
            } else {
                steps.add(failureStep(attempt));
            }
        }
        for (Map.Entry<Integer, List<Entry>> turn : turns.entrySet()) {
            if (!covered.contains(turn.getKey())
                    && (assistantOf(turn.getValue()) != null || hasToolPayload(turn.getValue()))) {
                throw new IllegalStateException(ATTEMPT_INCONSISTENT + turn.getKey() + " 缺少对应的尝试记录");
            }
        }
        return steps;
    }

    /**
     * 把一次失败或取消的尝试还原成对应的步骤。
     *
     * @param attempt 尝试记录
     * @return 失败或取消步骤
     * @throws IllegalStateException 尝试类别无法确定性回放
     */
    private static Step failureStep(RunAttemptRecord attempt) {
        String category = attempt.errorCategory();
        if (CANCELLED.equals(category)) {
            return Step.cancelled();
        }
        if (TIMED_OUT.equals(category)) {
            return Step.failure(ModelErrorCategory.TIMEOUT, "录制尝试在模型调用处超时");
        }
        if (ABORTED.equals(category) || FAILED.equals(category)) {
            throw new IllegalStateException(ATTEMPT_UNSUPPORTED + attempt.attemptNo() + " 是 " + category);
        }
        try {
            return Step.failure(ModelErrorCategory.valueOf(category), "录制尝试失败：" + category);
        } catch (IllegalArgumentException exception) {
            throw new IllegalStateException(ATTEMPT_UNSUPPORTED + attempt.attemptNo() + " 是 " + category,
                    exception);
        }
    }

    /**
     * 取一个回合里的助手条目。
     *
     * @param entries 同一个回合的条目
     * @return 助手条目内容，没有时为空
     */
    private static EntryPayload.AssistantMessage assistantOf(List<Entry> entries) {
        EntryPayload.AssistantMessage assistant = null;
        for (Entry entry : entries) {
            if (entry.payload() instanceof EntryPayload.AssistantMessage message) {
                assistant = message;
            }
        }
        return assistant;
    }

    /**
     * 把一个回合的助手条目与工具调用还原成流式片段。
     *
     * @param entries   同一个回合的条目
     * @param assistant 这个回合的助手条目
     * @return 片段
     */
    private static List<ModelChunk> chunksOf(List<Entry> entries, EntryPayload.AssistantMessage assistant) {
        List<ModelChunk> chunks = new ArrayList<>();
        if (!assistant.text().isEmpty()) {
            chunks.add(new ModelChunk.TextDelta(assistant.text()));
        }
        for (Entry entry : entries) {
            if (entry.payload() instanceof EntryPayload.ToolCallRequest call) {
                chunks.add(new ModelChunk.ToolCallRequest(new ToolCall(call.callId(), call.toolName(),
                        call.arguments())));
            }
        }
        chunks.add(new ModelChunk.Completed(assistant.usage(), assistant.finishReason()));
        return List.copyOf(chunks);
    }

    /**
     * 回合里是否有工具调用或结果条目。
     *
     * @param entries 同一个回合的条目
     * @return 有工具调用或结果时为 true
     */
    private static boolean hasToolPayload(List<Entry> entries) {
        for (Entry entry : entries) {
            if (entry.payload() instanceof EntryPayload.ToolCallRequest
                    || entry.payload() instanceof EntryPayload.ToolResult) {
                return true;
            }
        }
        return false;
    }

    /**
     * 每一步模型输出的来源。
     *
     * @return 步骤列表，全量模式以外为空
     */
    List<Step> steps() {
        return steps;
    }

    /**
     * 按调用标识取录制结果，供全量回放使用。
     *
     * @param callId 调用标识
     * @return 录制结果，没有时为空
     */
    Optional<RecordedResult> resultByCallId(String callId) {
        return Optional.ofNullable(byCallId.get(callId));
    }

    /**
     * 按工具名与参数取一条录制结果，取走之后不再参与后续配对。供半回放使用。
     *
     * @param toolName  工具名
     * @param arguments 参数 JSON 文本
     * @return 录制结果，没有时为空
     */
    Optional<RecordedResult> takeResult(String toolName, String arguments) {
        Deque<RecordedResult> candidates = byCall.get(new ResultKey(toolName, arguments));
        return candidates == null ? Optional.empty() : Optional.ofNullable(candidates.pollFirst());
    }

    /**
     * 按原顺序重放的旁路条目：审批请求、审批决定与恢复事实。
     *
     * @return 旁路条目，非全量模式为空
     */
    List<Entry> sideEntries() {
        return sideEntries;
    }

    /**
     * 原工具结果条目的顺序号。没有录制结果时返回最大长整数值，表示不早于任何旁路条目。
     *
     * @param callId 调用标识
     * @return 顺序号
     */
    long resultSeq(String callId) {
        return resultSeqs.getOrDefault(callId, Long.MAX_VALUE);
    }

    /**
     * 一步模型输出的来源：录制的片段、录制下来的失败，或录制下来的取消。
     */
    static final class Step {

        /** 一次完成的模型输出的流式片段。 */
        private final List<ModelChunk> chunks;

        /** 录制下来的失败类别，完成的步骤为空。 */
        private final ModelErrorCategory failure;

        /** 录制下来的失败说明，完成的步骤为空。 */
        private final String detail;

        /** 是否录制为模型调用处取消。 */
        private final boolean cancellation;

        /**
         * 用片段、失败类别、说明与取消标记构造。
         *
         * @param chunks       流式片段
         * @param failure      失败类别
         * @param detail       失败说明
         * @param cancellation 是否取消
         */
        private Step(List<ModelChunk> chunks, ModelErrorCategory failure, String detail, boolean cancellation) {
            this.chunks = List.copyOf(chunks);
            this.failure = failure;
            this.detail = detail;
            this.cancellation = cancellation;
        }

        /**
         * 一次完成的模型输出。
         *
         * @param chunks 流式片段
         * @return 步骤
         */
        static Step chunks(List<ModelChunk> chunks) {
            Objects.requireNonNull(chunks, "流式片段不能为空");
            return new Step(chunks, null, null, false);
        }

        /**
         * 一次失败的模型输出，按原错误类别重建。
         *
         * @param category 错误类别
         * @param detail   说明
         * @return 步骤
         */
        static Step failure(ModelErrorCategory category, String detail) {
            Objects.requireNonNull(category, "错误类别不能为空");
            return new Step(List.of(), category, detail, false);
        }

        /**
         * 一次在模型调用处发生的取消。
         *
         * @return 步骤
         */
        static Step cancelled() {
            return new Step(List.of(), null, null, true);
        }

        /**
         * 流式片段。
         *
         * @return 片段，完成步骤以外为空
         */
        List<ModelChunk> chunks() {
            return chunks;
        }

        /**
         * 录制下来的失败类别。
         *
         * @return 失败类别，完成的步骤为空
         */
        ModelErrorCategory failure() {
            return failure;
        }

        /**
         * 录制下来的失败说明。
         *
         * @return 说明，完成的步骤为空
         */
        String detail() {
            return detail;
        }

        /**
         * 是否录制为模型调用处取消。
         *
         * @return 取消时为 true
         */
        boolean cancellation() {
            return cancellation;
        }
    }

    /**
     * 一条录制结果。
     *
     * @param callId    调用标识
     * @param toolName  工具名
     * @param arguments 参数 JSON 文本
     * @param status    结果状态
     * @param content   结果正文
     * @param truncated 是否截断过
     * @param blobRef   大对象引用，没有转存时为空
     */
    record RecordedResult(String callId, String toolName, String arguments, ToolStatus status, String content,
            boolean truncated, String blobRef) {
    }

    /**
     * 工具名与参数组成的配对键。
     *
     * @param toolName  工具名
     * @param arguments 参数 JSON 文本
     */
    private record ResultKey(String toolName, String arguments) {

        /**
         * 校验工具名与参数存在。
         */
        private ResultKey {
            Objects.requireNonNull(toolName, "工具名不能为空");
            Objects.requireNonNull(arguments, "参数不能为空");
        }
    }
}

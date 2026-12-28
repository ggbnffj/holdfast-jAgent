package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.OrchestrationMode;
import io.github.ggbnffj.holdfast.ToolContext;
import io.github.ggbnffj.holdfast.internal.context.ModelInputAssembler;
import io.github.ggbnffj.holdfast.internal.governance.CommitObserver;
import io.github.ggbnffj.holdfast.internal.governance.Holder;
import io.github.ggbnffj.holdfast.internal.governance.ToolCatalog;
import io.github.ggbnffj.holdfast.internal.governance.ToolExecution;
import io.github.ggbnffj.holdfast.internal.governance.ToolInvocation;
import io.github.ggbnffj.holdfast.internal.orchestration.ModelCallLimits;
import io.github.ggbnffj.holdfast.internal.orchestration.TurnResult;
import io.github.ggbnffj.holdfast.internal.state.ConfigSnapshots;
import io.github.ggbnffj.holdfast.internal.state.Run;
import io.github.ggbnffj.holdfast.internal.state.SessionState;
import io.github.ggbnffj.holdfast.port.CancellationToken;
import io.github.ggbnffj.holdfast.port.BlobStore;
import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.EntryPayload;
import io.github.ggbnffj.holdfast.port.EntryType;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.FinishCause;
import io.github.ggbnffj.holdfast.port.FinishReason;
import io.github.ggbnffj.holdfast.port.HolderToken;
import io.github.ggbnffj.holdfast.port.ModelChannelConfig;
import io.github.ggbnffj.holdfast.port.ModelErrorCategory;
import io.github.ggbnffj.holdfast.port.ModelPort;
import io.github.ggbnffj.holdfast.port.RiskLevel;
import io.github.ggbnffj.holdfast.port.RunAttemptRecord;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.SessionRecord;
import io.github.ggbnffj.holdfast.port.ToolCall;
import io.github.ggbnffj.holdfast.port.ToolSpec;
import io.github.ggbnffj.holdfast.port.ToolStatus;
import io.github.ggbnffj.holdfast.port.TraceContext;
import io.github.ggbnffj.holdfast.port.Usage;
import io.github.ggbnffj.holdfast.replay.ReplayChannelConfig;
import io.github.ggbnffj.holdfast.replay.ReplayConfigSource;
import io.github.ggbnffj.holdfast.replay.ReplayMode;
import io.github.ggbnffj.holdfast.replay.ReplayReport;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Optional;

/**
 * 回放器：从一次已经结束的运行生成隔离的临时会话，按模式重放模型与工具。
 *
 * 职责说明：
 * 先读回放清单并校验配置快照、尝试哈希与条目结构版本，材料缺失或不一致时直接给出失败报告，不猜、不降级。
 * 校验通过后新建打了回放标记的会话，在同一存储里受理一个回放运行并同步执行。全量回放用录制模型输出与
 * 录制工具结果；半回放用真实模型与录制工具结果；只读实跑用真实模型与真实只读工具，写工具一律阻断。
 * 回放不占配额、不推送真实用户、不触发审批通知；原会话、原台账与原运行状态只读。
 *
 * 约束说明：
 * 属于内核内部，不在公开面上。回放运行的作用域带 replay 前缀，普通运行路径看到它时直接跳过，
 * 不会被巡检或接管用真实模型执行。ReAct 运行支持三种模式；链式与 DAG 运行只支持全量回放，
 * 按录制条目复制，不重新调用模型或执行工具，其余模式明确失败。
 *
 * @author liushuo
 * @date 2026/12/08
 */
final class ReplayEngine {

    /** 回放会话与回放运行作用域的标记前缀。 */
    static final String MARK = "replay:";

    /** 回放器的日志记录器。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(ReplayEngine.class);

    /** 临时会话的排队上限，会话是新建的，不会触及上限。 */
    private static final int REPLAY_QUEUE_LIMIT = 8;

    /** 写或敏感工具在回放中被阻断时的说明。 */
    private static final String BLOCKED_WRITE = "回放阻断：写或敏感工具在回放中永不执行：";

    /** 工具没有注册时在只读实跑里的阻断说明。 */
    private static final String BLOCKED_UNREGISTERED = "回放阻断：工具没有注册，按只读不可用处理：";

    /** 准备阶段拒绝调用时在只读实跑里的阻断说明。 */
    private static final String BLOCKED_REJECTED = "回放阻断：只读实跑拒绝了这个调用：";

    /** 调用需要放行时在只读实跑里的阻断说明。 */
    private static final String BLOCKED_PERMIT = "回放阻断：只读实跑不执行需要放行的调用：";

    /** 调用需要人工确认时在只读实跑里的阻断说明。 */
    private static final String BLOCKED_APPROVAL = "回放阻断：只读实跑不触发审批，调用需要人工确认：";

    /** 模型输出被长度截断时在只读实跑里的阻断说明。 */
    private static final String BLOCKED_TRUNCATED = "回放阻断：模型输出被长度截断，整批调用不执行：";

    /** 录制工具结果缺失时报告的原因。 */
    private static final String MATERIAL_MISSING = "回放材料缺失：录制工具结果缺失，调用 ";

    /** 大对象引用无法解析时报告的原因。 */
    private static final String BLOB_MISSING = "回放材料缺失：大对象引用无法解析，调用 ";

    /** 录制模型输出为空时报告的原因。 */
    private static final String OUTPUT_MISSING = "回放材料缺失：录制模型输出为空";

    /** 录制模型输出步数与回放回合数不一致时报告的原因。 */
    private static final String SCRIPT_OVERRUN = "回放失败：录制模型输出步数与回放回合数不一致";

    /** 原运行尚未结束时报告的原因。 */
    private static final String RUN_NOT_TERMINAL = "原运行尚未结束，不能回放：";

    /** 条目结构版本不兼容时报告的原因。 */
    private static final String INCOMPATIBLE = "条目结构版本不兼容：";

    /** 原会话不存在时报告的原因。 */
    private static final String SESSION_ABSENT = "原会话不存在：";

    /** 非 ReAct 编排使用半回放或只读实跑时报告的原因。 */
    private static final String MODE_FULL_ONLY = "非 ReAct 编排只支持全量回放，实际是 ";

    /** 回放会话创建或受理失败时报告的原因。 */
    private static final String ADMISSION_FAILED = "回放会话创建失败：";

    /** 回放运行获取执行权失败时报告的原因。 */
    private static final String ACQUIRE_FAILED = "回放运行获取执行权失败";

    /** 回放开场提交被拒时报告的原因。 */
    private static final String OPEN_FAILED = "回放开场提交被拒，已失去执行权";

    /** 回放中途提交被拒时报告的原因。 */
    private static final String COMMIT_FAILED = "回放提交被拒，已失去执行权";

    /** 回放收尾提交被拒时报告的原因。 */
    private static final String FINISH_FAILED = "回放收尾提交被拒，已失去执行权";

    /** 回放执行出错时报告的原因前缀。 */
    private static final String EXECUTION_FAILED = "回放执行出错：";

    /** 回放运行没有进入终态时报告的原因。 */
    private static final String INCOMPLETE = "回放运行没有进入终态";

    /** 全量回放时渠道有效配置未知的限制说明前缀。 */
    private static final String LIMIT_FULL_UNKNOWN_CHANNEL =
            "配置快照缺少渠道有效配置，全量回放不调用模型，渠道按未知记录：";

    /** 半量回放或只读实跑时渠道有效配置未知的限制说明前缀。 */
    private static final String LIMIT_LIVE_UNKNOWN_CHANNEL =
            "渠道有效配置未知，无法证明历史值，沿用旧装配的模型端口：";

    /** 纳秒换算。 */
    private static final long NANOS_PER_MILLI = 1_000_000L;

    /** 内核。 */
    private final Kernel kernel;

    /**
     * 用内核构造。每次回放新建一个实例。
     *
     * @param kernel 内核
     */
    ReplayEngine(Kernel kernel) {
        this.kernel = Objects.requireNonNull(kernel, "内核不能为空");
    }

    /**
     * 作用域是否带回了回放标记。普通运行路径据此跳过回放运行。
     *
     * @param scopeRef 运行的作用域引用
     * @return 带标记时为 true
     */
    static boolean isReplayMarked(String scopeRef) {
        return scopeRef != null && scopeRef.startsWith(MARK);
    }

    /**
     * 回放一次运行，不使用显式候选渠道配置。材料不足或哈希不匹配时返回带失败说明的报告，不抛异常。
     *
     * @param originalRunId 原运行标识
     * @param mode          回放模式
     * @return 回放报告
     */
    ReplayReport replay(RunId originalRunId, ReplayMode mode) {
        return replay(originalRunId, mode, Map.of());
    }

    /**
     * 回放一次运行，半量回放与只读实跑可以使用宿主显式指定的候选渠道配置。
     *
     * 候选配置只覆盖运行实际引用的渠道，且优先于钉住值；全量回放只使用录制结果，忽略候选配置。
     * 报告按渠道列出实际使用的配置来源与限制说明；需要实时调用而配置无法判定时预检拒绝，不创建回放运行。
     * 材料不足或哈希不匹配时返回带失败说明的报告，不抛异常。
     *
     * @param originalRunId     原运行标识
     * @param mode              回放模式
     * @param candidateChannels 候选渠道配置，按渠道名索引；全量回放忽略
     * @return 回放报告
     * @throws IllegalArgumentException 候选渠道配置的键与描述符渠道名不一致
     */
    ReplayReport replay(RunId originalRunId, ReplayMode mode, Map<String, ModelChannelConfig> candidateChannels) {
        Objects.requireNonNull(originalRunId, "原运行标识不能为空");
        Objects.requireNonNull(mode, "回放模式不能为空");
        Map<String, ModelChannelConfig> validatedCandidates = validateCandidates(candidateChannels);
        long startedNanos = kernel.clock().nanoTime();
        ReplayManifest manifest;
        try {
            manifest = ReplayManifest.load(kernel.store(), originalRunId);
        } catch (NoSuchElementException exception) {
            return preflightFailure(originalRunId, mode, false, false, startedNanos, exception.getMessage(),
                    List.of(), List.of());
        }
        RunRecord original = manifest.run();
        boolean configMatched = manifest.snapshot() != null
                && manifest.snapshot().hash().equals(original.configHash());
        boolean skillMatched = skillConsistent(manifest.attempts());
        try {
            manifest.verify();
            if (!kernel.store().entriesCompatible(original.sessionId())) {
                throw new IllegalStateException(INCOMPATIBLE + original.sessionId().value());
            }
            if (!original.status().terminal()) {
                throw new IllegalStateException(RUN_NOT_TERMINAL + original.status());
            }
        } catch (RuntimeException exception) {
            return preflightFailure(originalRunId, mode, configMatched, skillMatched, startedNanos,
                    exception.getMessage(), List.of(), List.of());
        }
        AgentDefinition definition;
        List<ToolSpec> specs;
        boolean copyRecorded;
        PinnedChannels pinned = null;
        List<ReplayChannelConfig> channelConfigs = List.of();
        List<String> limitations = List.of();
        try {
            definition = kernel.definition(original.configHash());
            copyRecorded = definition.mode() != OrchestrationMode.REACT;
            if (copyRecorded && mode != ReplayMode.FULL) {
                throw new IllegalStateException(MODE_FULL_ONLY + mode);
            }
            specs = kernel.toolSpecs(definition);
            skillMatched = skillMatched && kernel.snapshot(definition).skillHashes()
                    .equals(manifest.snapshot() == null ? java.util.Map.of()
                            : manifest.snapshot().skillHashes());
            Map<String, ModelChannelConfig> effectiveCandidates = mode == ReplayMode.FULL
                    ? Map.of() : validatedCandidates;
            pinned = new PinnedChannels(kernel, Objects.requireNonNull(manifest.snapshot(), "配置快照不能为空"),
                    effectiveCandidates);
            channelConfigs = describeChannels(pinned, definition);
            limitations = limitations(channelConfigs, mode);
            if (mode != ReplayMode.FULL) {
                pinned.requireRestorable(definition);
            }
        } catch (RuntimeException exception) {
            return preflightFailure(originalRunId, mode, configMatched, skillMatched, startedNanos,
                    exception.getMessage(), channelConfigs, limitations);
        }
        if (!skillMatched) {
            return preflightFailure(originalRunId, mode, configMatched, false, startedNanos,
                    "技能内容与配置快照不一致", channelConfigs, limitations);
        }
        SessionRecord originalSession = kernel.store().session(original.sessionId()).orElse(null);
        if (originalSession == null) {
            return preflightFailure(originalRunId, mode, configMatched, skillMatched, startedNanos,
                    SESSION_ABSENT + original.sessionId().value(), channelConfigs, limitations);
        }
        ReplayScript script = null;
        if (!copyRecorded && mode != ReplayMode.READ_ONLY_LIVE) {
            try {
                script = ReplayScript.from(manifest.entries(), manifest.attempts(), mode == ReplayMode.FULL);
            } catch (RuntimeException exception) {
                return preflightFailure(originalRunId, mode, configMatched, skillMatched, startedNanos,
                        exception.getMessage(), channelConfigs, limitations);
            }
            if (mode == ReplayMode.FULL && script.steps().isEmpty()) {
                return preflightFailure(originalRunId, mode, configMatched, skillMatched, startedNanos,
                        OUTPUT_MISSING, channelConfigs, limitations);
            }
        }
        SessionRecord session;
        RunRecord queued;
        try {
            session = kernel.store().createSession(originalSession.agentKey(),
                    MARK + originalSession.ownerRef(), kernel.clock().now());
            ExecutionStore.RunDraft draft = new ExecutionStore.RunDraft(MARK + original.callerRef(), null,
                    original.configHash(), original.input(), kernel.clock().now(), mark(original.scopeRef()));
            queued = kernel.store().admitRun(session.sessionId(), draft, REPLAY_QUEUE_LIMIT).run();
        } catch (RuntimeException exception) {
            return preflightFailure(originalRunId, mode, configMatched, skillMatched, startedNanos,
                    ADMISSION_FAILED + exception.getMessage(), channelConfigs, limitations);
        }
        TraceContext trace = kernel.traceSource().current();
        kernel.telemetry().runTrace(queued.runId(),
                trace == null || !trace.present() ? TraceContext.generated() : trace, 0);
        kernel.telemetry().replayStarted(queued.runId(), original.runId(), mode);
        LOGGER.info("replay.started originalRunId={} replayRunId={} sessionId={} mode={}", original.runId().value(),
                queued.runId().value(), session.sessionId().value(), mode);
        ReplayReport report = new Execution(manifest, original, definition, specs, session, queued, mode, script,
                pinned, configMatched, skillMatched, startedNanos, channelConfigs, limitations).run();
        notifyReplayFinished(report.replayRunId(), original.runId(), mode, report);
        return report;
    }

    /**
     * 校验并冻结候选渠道配置：键不能为空白，描述符不能为空，且键必须与描述符的渠道名一致。
     *
     * @param candidateChannels 调用方传入的候选渠道配置，可空
     * @return 冻结后的候选渠道配置，未指定时为空映射
     * @throws IllegalArgumentException 键为空白或与描述符渠道名不一致
     */
    static Map<String, ModelChannelConfig> validateCandidates(Map<String, ModelChannelConfig> candidateChannels) {
        if (candidateChannels == null || candidateChannels.isEmpty()) {
            return Map.of();
        }
        Map<String, ModelChannelConfig> validated = new LinkedHashMap<>(candidateChannels.size());
        for (Map.Entry<String, ModelChannelConfig> entry : candidateChannels.entrySet()) {
            String channel = entry.getKey();
            ModelChannelConfig config = entry.getValue();
            if (channel == null || channel.isBlank()) {
                throw new IllegalArgumentException("候选渠道配置的渠道名不能为空白");
            }
            if (config == null) {
                throw new IllegalArgumentException("候选渠道配置不能为空：" + channel);
            }
            if (!channel.equals(config.channel())) {
                throw new IllegalArgumentException("候选渠道配置的键与描述符渠道名不一致：" + channel + " / "
                        + config.channel());
            }
            validated.put(channel, config);
        }
        return Map.copyOf(validated);
    }

    /**
     * 描述定义实际引用的每个渠道在本次回放里的配置来源。
     *
     * @param pinned     按钉住值与候选值解析渠道配置的解析器
     * @param definition 智能体定义
     * @return 每个引用渠道的配置来源，按渠道名升序
     */
    private static List<ReplayChannelConfig> describeChannels(PinnedChannels pinned, AgentDefinition definition) {
        List<ReplayChannelConfig> configs = new ArrayList<>();
        for (String channel : ConfigSnapshots.referencedChannels(definition)) {
            configs.add(pinned.describe(channel));
        }
        return List.copyOf(configs);
    }

    /**
     * 由渠道配置来源生成限制说明：未知渠道在两种情形下各有一句固定说明，没有未知渠道时为空。
     *
     * @param channelConfigs 渠道配置来源
     * @param mode           回放模式
     * @return 限制说明列表
     */
    private static List<String> limitations(List<ReplayChannelConfig> channelConfigs, ReplayMode mode) {
        List<String> limitations = new ArrayList<>();
        for (ReplayChannelConfig config : channelConfigs) {
            if (config.source() != ReplayConfigSource.UNKNOWN) {
                continue;
            }
            if (mode == ReplayMode.FULL) {
                limitations.add(LIMIT_FULL_UNKNOWN_CHANNEL + config.channel());
            } else {
                limitations.add(LIMIT_LIVE_UNKNOWN_CHANNEL + config.channel());
            }
        }
        return List.copyOf(limitations);
    }

    /**
     * 发一次回放结束遥测。材料校验阶段失败时还没有回放运行，回放标识为空，事件仍然发出，
     * 让 sink 能统计失败原因（含技能哈希不匹配）；技能正文不在事件里。
     *
     * @param replayRunId   回放运行标识，材料校验失败时为空
     * @param originalRunId 原运行标识
     * @param mode          回放模式
     * @param report        回放报告
     */
    private void notifyReplayFinished(RunId replayRunId, RunId originalRunId, ReplayMode mode, ReplayReport report) {
        kernel.telemetry().replayFinished(replayRunId, originalRunId, mode, report.status(), report.finishCause(),
                report.usage(), report.elapsedMillis(), report.entriesMatch(), report.completed(),
                report.skillHashMatched());
    }

    /**
     * 给一个值加上回放标记。
     *
     * @param value 原值，可以为空
     * @return 带标记的值
     */
    private static String mark(String value) {
        return value == null || value.isBlank() ? MARK : MARK + value;
    }

    /**
     * 检查所有尝试钉住的技能哈希是否一致。
     *
     * @param attempts 运行尝试
     * @return 一致时为 true
     */
    private static boolean skillConsistent(List<RunAttemptRecord> attempts) {
        String pinned = null;
        boolean found = false;
        for (RunAttemptRecord attempt : attempts) {
            if (!found && attempt.skillHash() != null) {
                pinned = attempt.skillHash();
                found = true;
            }
        }
        for (RunAttemptRecord attempt : attempts) {
            if (!Objects.equals(pinned, attempt.skillHash())) {
                return false;
            }
        }
        return true;
    }

    /**
     * 材料校验阶段的失败报告，没有创建临时会话。
     *
     * @param originalRunId 原运行标识
     * @param mode          回放模式
     * @param configMatched 配置哈希是否匹配
     * @param skillMatched  技能哈希是否匹配
     * @param startedNanos  开始时的单调时钟读数
     * @param reason        失败说明
     * @param channelConfigs 渠道配置来源，定义还没取回时为空
     * @param limitations    限制说明，定义还没取回时为空
     * @return 失败报告
     */
    private ReplayReport preflightFailure(RunId originalRunId, ReplayMode mode, boolean configMatched,
            boolean skillMatched, long startedNanos, String reason, List<ReplayChannelConfig> channelConfigs,
            List<String> limitations) {
        ReplayReport report = new ReplayReport(originalRunId, null, null, mode, RunStatus.FAILED,
                FinishCause.RECOVERY_FAILED, Usage.NONE, configMatched, skillMatched, false, List.of(), List.of(),
                elapsedMillis(startedNanos, kernel.clock().nanoTime()), reason, channelConfigs, limitations);
        notifyReplayFinished(report.replayRunId(), originalRunId, mode, report);
        return report;
    }

    /**
     * 两次单调时钟读数之间的毫秒数。
     *
     * @param startedNanos 开始读数
     * @param endedNanos   结束读数
     * @return 毫秒数，负数按 0 处理
     */
    private static long elapsedMillis(long startedNanos, long endedNanos) {
        long elapsed = endedNanos - startedNanos;
        return elapsed <= 0L ? 0L : elapsed / NANOS_PER_MILLI;
    }

    /**
     * 一次回放的同步执行：开场提交、回合循环与收尾。
     */
    private final class Execution {

        /** 回放清单。 */
        private final ReplayManifest manifest;

        /** 原运行记录。 */
        private final RunRecord original;

        /** 运行钉住的智能体定义。 */
        private final AgentDefinition definition;

        /** 模型可见的工具描述。 */
        private final List<ToolSpec> toolSpecs;

        /** 临时会话。 */
        private final SessionRecord session;

        /** 临时会话里受理的运行。 */
        private final RunRecord queued;

        /** 回放模式。 */
        private final ReplayMode mode;

        /** 录制脚本，只读实跑与录制复制模式为空。 */
        private final ReplayScript script;

        /** 是否按录制条目复制回放：链式与 DAG 运行使用，不调用模型也不执行工具。 */
        private final boolean copyRecorded;

        /** 全量回放的录制模型端口，其余模式为空。 */
        private final ReplayModelPort replayModel;

        /** 需要实时调用模型时按钉住配置或候选配置还原的渠道解析器。 */
        private final PinnedChannels pinned;

        /** 配置哈希是否匹配。 */
        private final boolean configMatched;

        /** 技能哈希是否匹配。 */
        private final boolean skillMatched;

        /** 开始时的单调时钟读数。 */
        private final long startedNanos;

        /** 每个引用渠道的配置来源。 */
        private final List<ReplayChannelConfig> channelConfigs;

        /** 限制说明。 */
        private final List<String> limitations;

        /** 模型输入装配器。 */
        private final ModelInputAssembler assembler;

        /** 模型流观察者。 */
        private final ReplayModelObserver observer;

        /** 工具调用对比，按发生顺序。 */
        private final List<ReplayReport.ToolReplay> toolReplays;

        /** 下一个待重放的旁路条目下标。 */
        private int sideCursor;

        /** 会话状态。 */
        private SessionState state;

        /** 持有者。 */
        private Holder holder;

        /** 运行中的运行。 */
        private Run run;

        /** 临时取得的持有者令牌。 */
        private HolderToken token;

        /** 下一个回合序号。 */
        private int turnNo;

        /** 回放中途失败的说明，成功时为空。 */
        private String failure;

        /**
         * 用回放材料与临时会话构造。
         *
         * @param manifest     回放清单
         * @param original     原运行记录
         * @param definition   智能体定义
         * @param toolSpecs    工具描述
         * @param session      临时会话
         * @param queued       临时会话里的排队运行
         * @param mode          回放模式
         * @param script        录制脚本
         * @param pinned        按钉住值或候选值解析渠道配置的解析器
         * @param configMatched 配置哈希是否匹配
         * @param skillMatched  技能哈希是否匹配
         * @param startedNanos  开始时的单调时钟读数
         * @param channelConfigs 渠道配置来源
         * @param limitations    限制说明
         */
        private Execution(ReplayManifest manifest, RunRecord original, AgentDefinition definition,
                List<ToolSpec> toolSpecs, SessionRecord session, RunRecord queued, ReplayMode mode,
                ReplayScript script, PinnedChannels pinned, boolean configMatched, boolean skillMatched,
                long startedNanos, List<ReplayChannelConfig> channelConfigs, List<String> limitations) {
            this.manifest = manifest;
            this.original = original;
            this.definition = definition;
            this.toolSpecs = toolSpecs;
            this.session = session;
            this.queued = queued;
            this.mode = mode;
            this.script = script;
            this.copyRecorded = definition.mode() != OrchestrationMode.REACT;
            this.replayModel = mode == ReplayMode.FULL && script != null
                    ? new ReplayModelPort(script.steps()) : null;
            this.pinned = pinned;
            this.configMatched = configMatched;
            this.skillMatched = skillMatched;
            this.startedNanos = startedNanos;
            this.channelConfigs = channelConfigs;
            this.limitations = limitations;
            this.assembler = mode == ReplayMode.FULL ? kernel.newAssembler(definition)
                    : pinned.assembler(definition);
            ModelCallLimits limits = kernel.modelCallLimits();
            this.observer = new ReplayModelObserver(limits, kernel.clock());
            this.toolReplays = new ArrayList<>();
            this.turnNo = 1;
        }

        /**
         * 执行回放并返回报告。
         *
         * @return 回放报告
         */
        private ReplayReport run() {
            token = HolderToken.issue();
            try {
                if (!kernel.store().acquire(session.sessionId(), queued.runId(), token, kernel.lease())) {
                    failure = ACQUIRE_FAILED;
                    return report();
                }
            } catch (RuntimeException exception) {
                failure = ACQUIRE_FAILED + "：" + exception.getMessage();
                return report();
            }
            try {
                if (copyRecorded) {
                    copyRecordedRun();
                } else {
                    begin();
                    if (failure == null) {
                        loop();
                    }
                }
            } catch (RuntimeException exception) {
                failure = failure == null ? EXECUTION_FAILED + exception.getMessage() : failure;
            }
            if (failure != null && needsFinish()) {
                finish(FinishCause.RECOVERY_FAILED);
            }
            return report();
        }

        /**
         * 写开场条目并进入运行中。
         */
        private void begin() {
            RunRecord current = kernel.store().run(queued.runId()).orElse(null);
            if (current == null) {
                failure = ACQUIRE_FAILED + "：运行记录不存在";
                return;
            }
            run = Run.acquire(current);
            state = SessionState.load(session.sessionId(), kernel.store().entries(session.sessionId(), 0L));
            holder = new Holder(kernel.store(), session.sessionId(), queued.runId(), token, kernel.lease(),
                    ignored -> {
                    }, CommitObserver.NONE);
            List<ExecutionStore.Write> opening = new ArrayList<>(4);
            if (!state.sessionCreated()) {
                opening.add(new ExecutionStore.AppendEntry(state.propose(queued.runId(), 0,
                        new EntryPayload.SessionCreated(session.agentKey()))));
            }
            for (Entry originalEntry : manifest.entries()) {
                if (isOpeningSideEntry(originalEntry.payload())) {
                    opening.add(new ExecutionStore.AppendEntry(state.propose(queued.runId(),
                            originalEntry.turnNo(), originalEntry.payload())));
                }
            }
            Entry started = state.propose(queued.runId(), 0, new EntryPayload.RunStarted(original.configHash()));
            opening.add(new ExecutionStore.AppendEntry(started));
            opening.add(new ExecutionStore.AppendEntry(
                    state.propose(queued.runId(), turnNo, new EntryPayload.UserMessage(original.input()))));
            opening.add(new ExecutionStore.UpdateRun(run.record()));
            if (!holder.commit(opening)) {
                failure = OPEN_FAILED;
                return;
            }
            state.confirm();
        }

        /**
         * 链式与 DAG 的录制复制回放：开场条目按原顺序写入，其余执行条目原样复制，
         * 不调用模型、不执行工具，最后按原运行的结束原因与用量收尾。
         * 开场只写会话创建、运行开始与用户输入，路由、技能与节点条目都在复制体里，避免重复。
         */
        private void copyRecordedRun() {
            RunRecord current = kernel.store().run(queued.runId()).orElse(null);
            if (current == null) {
                failure = ACQUIRE_FAILED + "：运行记录不存在";
                return;
            }
            run = Run.acquire(current);
            state = SessionState.load(session.sessionId(), kernel.store().entries(session.sessionId(), 0L));
            holder = new Holder(kernel.store(), session.sessionId(), queued.runId(), token, kernel.lease(),
                    ignored -> {
                    }, CommitObserver.NONE);
            List<ExecutionStore.Write> writes = new ArrayList<>(manifest.entries().size() + 2);
            if (!state.sessionCreated()) {
                writes.add(new ExecutionStore.AppendEntry(state.propose(queued.runId(), 0,
                        new EntryPayload.SessionCreated(session.agentKey()))));
            }
            boolean started = false;
            for (Entry recorded : manifest.entries()) {
                if (recorded.type() == EntryType.SESSION_CREATED || recorded.type() == EntryType.RUN_FINISHED) {
                    continue;
                }
                if (recorded.type() == EntryType.RUN_STARTED) {
                    writes.add(new ExecutionStore.AppendEntry(state.propose(queued.runId(), recorded.turnNo(),
                            new EntryPayload.RunStarted(original.configHash()))));
                    started = true;
                    continue;
                }
                writes.add(new ExecutionStore.AppendEntry(state.propose(queued.runId(), recorded.turnNo(),
                        recorded.nodeId(), recorded.payload())));
            }
            if (!started) {
                failure = OPEN_FAILED + "：录制条目缺少运行开始";
                return;
            }
            if (!holder.commit(writes)) {
                failure = OPEN_FAILED;
                return;
            }
            state.confirm();
            toolReplays.addAll(recordedToolReplays());
            run = run.recordUsage(original.usage());
            finish(original.finishCause());
        }

        /**
         * 从原条目里的工具结果生成回放报告的工具调用对比，来源记为录制，不重新执行。
         *
         * @return 工具调用对比
         */
        private List<ReplayReport.ToolReplay> recordedToolReplays() {
            Map<String, EntryPayload.ToolCallRequest> calls = new java.util.LinkedHashMap<>();
            for (Entry entry : manifest.entries()) {
                if (entry.payload() instanceof EntryPayload.ToolCallRequest call) {
                    calls.put(call.callId(), call);
                }
            }
            List<ReplayReport.ToolReplay> replays = new ArrayList<>();
            for (Entry entry : manifest.entries()) {
                if (!(entry.payload() instanceof EntryPayload.ToolResult result)) {
                    continue;
                }
                EntryPayload.ToolCallRequest call = calls.get(result.callId());
                replays.add(new ReplayReport.ToolReplay(result.callId(),
                        call == null ? "" : call.toolName(), call == null ? "" : call.arguments(),
                        ReplayReport.ToolResultSource.RECORDED, result.status(), result.status(), true));
            }
            return replays;
        }

        /**
         * 开场提交里要按原样重放的旁路条目：路由决策与必载技能加载。
         *
         * @param payload 条目内容
         * @return 属于开场旁路时为 true
         */
        private boolean isOpeningSideEntry(EntryPayload payload) {
            if (payload instanceof EntryPayload.RouteDecided) {
                return true;
            }
            return payload instanceof EntryPayload.SkillLoaded skill
                    && kernel.skillPolicy().required().contains(skill.name());
        }

        /**
         * 回合循环：调用模型，写助手与工具调用，再逐个写工具结果；没有工具调用时收尾。
         */
        private void loop() {
            while (true) {
                if (turnNo > definition.budget().maxTurns()) {
                    finish(FinishCause.BUDGET_EXHAUSTED);
                    return;
                }
                if (replayModel != null && replayModel.nextIsCancellation()) {
                    replayModel.consumeCancellation();
                    finish(FinishCause.CANCELLED);
                    return;
                }
                ModelPort port = mode == ReplayMode.FULL ? replayModel
                        : pinned.model(definition.modelChannel());
                TurnResult turn = kernel.strategy(definition.mode()).run(definition, session.sessionId(),
                        state.entries(), port, observer, toolSpecs, assembler);
                if (turn instanceof TurnResult.Failed failed) {
                    if (replayModel != null && replayModel.overrun()) {
                        failure = SCRIPT_OVERRUN;
                        finish(FinishCause.RECOVERY_FAILED);
                        return;
                    }
                    LOGGER.info("replay.model.failed replayRunId={} category={}", queued.runId().value(),
                            failed.category());
                    finish(failed.category() == ModelErrorCategory.RATE_LIMITED
                            ? FinishCause.RATE_LIMITED : FinishCause.CALL_FAILED);
                    return;
                }
                if (!(turn instanceof TurnResult.Replied replied)) {
                    finish(FinishCause.CANCELLED);
                    return;
                }
                if (!recordTurn(replied)) {
                    return;
                }
                List<ToolCall> calls = replied.toolCalls();
                if (calls.isEmpty()) {
                    finish(mode == ReplayMode.FULL ? original.finishCause() : FinishCause.GOAL_REACHED);
                    return;
                }
                if (!recordToolResults(calls, replied.finishReason() == FinishReason.LENGTH)) {
                    return;
                }
                turnNo++;
            }
        }

        /**
         * 写助手条目与全部工具调用条目，并累计回合。
         *
         * @param replied 这个回合的回复
         * @return 提交成功时为 true
         */
        private boolean recordTurn(TurnResult.Replied replied) {
            Run counted = run.recordTurn(replied.usage());
            List<ToolCall> calls = replied.toolCalls();
            List<ExecutionStore.Write> writes = new ArrayList<>(calls.size() + 2);
            writes.add(new ExecutionStore.AppendEntry(state.propose(queued.runId(), turnNo,
                    new EntryPayload.AssistantMessage(replied.text(), replied.usage(), replied.finishReason()))));
            for (ToolCall call : calls) {
                RiskLevel risk = kernel.tools().riskOf(call.toolName()).orElse(RiskLevel.READ_ONLY);
                writes.add(new ExecutionStore.AppendEntry(state.propose(queued.runId(), turnNo,
                        new EntryPayload.ToolCallRequest(call.callId(), call.toolName(), call.arguments(), risk))));
            }
            writes.add(new ExecutionStore.UpdateRun(counted.record()));
            if (!holder.commit(writes)) {
                failure = COMMIT_FAILED;
                return false;
            }
            state.confirm();
            run = counted;
            return true;
        }

        /**
         * 逐个写工具结果条目：全量与半量取录制结果，只读实跑执行只读工具并阻断写工具。
         * 全量回放把原运行里排在这个结果之前的审批请求、审批决定与恢复条目按原顺序补写，不触发通知或审批流程。
         *
         * @param calls     这个回合的工具调用
         * @param truncated 模型输出是否被长度截断
         * @return 全部提交成功且没有回放失败时为 true
         */
        private boolean recordToolResults(List<ToolCall> calls, boolean truncated) {
            for (ToolCall call : calls) {
                ToolOutcome outcome = toolResult(call, truncated);
                if (!resolvable(outcome.invocation().blobRef())) {
                    failure = BLOB_MISSING + call.callId();
                    finish(FinishCause.RECOVERY_FAILED);
                    return false;
                }
                List<ExecutionStore.Write> writes = new ArrayList<>(2);
                appendSideEntries(call.callId(), writes);
                Entry result = state.propose(queued.runId(), turnNo, new EntryPayload.ToolResult(call.callId(),
                        outcome.invocation().status(), outcome.invocation().content(),
                        outcome.invocation().truncated(), -1, outcome.invocation().blobRef()));
                writes.add(new ExecutionStore.AppendEntry(result));
                if (!holder.commit(writes)) {
                    failure = COMMIT_FAILED;
                    return false;
                }
                state.confirm();
                toolReplays.add(new ReplayReport.ToolReplay(call.callId(), call.toolName(), call.arguments(),
                        outcome.source(), outcome.recordedStatus(), outcome.invocation().status(), true));
                if (failure != null) {
                    finish(FinishCause.RECOVERY_FAILED);
                    return false;
                }
            }
            return true;
        }

        /**
         * 把原运行里排在这个工具结果之前的旁路条目按原顺序补写进这次提交。
         *
         * @param callId 调用标识
         * @param writes 提交写入清单
         */
        private void appendSideEntries(String callId, List<ExecutionStore.Write> writes) {
            if (script == null) {
                return;
            }
            long resultSeq = script.resultSeq(callId);
            List<Entry> sides = script.sideEntries();
            while (sideCursor < sides.size() && sides.get(sideCursor).seq() < resultSeq) {
                Entry side = sides.get(sideCursor);
                sideCursor++;
                // 路由决策与必载技能已经在开场提交里重放过，这里跳过，避免同一条事实写两次。
                if (side.payload() instanceof EntryPayload.RouteDecided
                        || side.payload() instanceof EntryPayload.SkillLoaded skill
                        && kernel.skillPolicy().required().contains(skill.name())) {
                    continue;
                }
                writes.add(new ExecutionStore.AppendEntry(state.propose(queued.runId(), side.turnNo(),
                        side.payload())));
            }
        }

        /**
         * 大对象引用是否可以解析。没有引用时视为可解析；有引用但缺少存储或记录时明确失败。
         *
         * @param blobRef 大对象引用
         * @return 可以继续回放时为 true
         */
        private boolean resolvable(String blobRef) {
            if (blobRef == null) {
                return true;
            }
            Optional<String> hash = BlobStore.hashOf(blobRef);
            return hash.isPresent() && kernel.blobStore() != null
                    && kernel.blobStore().get(hash.get()).isPresent();
        }

        /**
         * 按模式取一次工具结果。
         *
         * @param call      工具调用
         * @param truncated 模型输出是否被长度截断
         * @return 结果与来源
         */
        private ToolOutcome toolResult(ToolCall call, boolean truncated) {
            if (mode == ReplayMode.READ_ONLY_LIVE) {
                return liveResult(call, truncated);
            }
            Optional<ReplayScript.RecordedResult> recorded = mode == ReplayMode.FULL
                    ? script.resultByCallId(call.callId())
                    : script.takeResult(call.toolName(), call.arguments());
            if (recorded.isEmpty()) {
                failure = MATERIAL_MISSING + call.callId();
                return new ToolOutcome(ToolInvocation.failed(failure), ReplayReport.ToolResultSource.RECORDED,
                        null);
            }
            ReplayScript.RecordedResult result = recorded.get();
            return new ToolOutcome(new ToolInvocation(result.status(), result.content(), result.truncated(),
                    result.blobRef()), ReplayReport.ToolResultSource.RECORDED, result.status());
        }

        /**
         * 只读实跑：写或敏感工具、未注册工具、被拒绝的调用、需要放行或人工确认的调用与整批截断一律阻断，
         * 只有通过全部派发前闸门的只读工具才真实执行。这里不写审批行，也不推送审批通知。
         *
         * @param call      工具调用
         * @param truncated 模型输出是否被长度截断
         * @return 结果与来源
         */
        private ToolOutcome liveResult(ToolCall call, boolean truncated) {
            Optional<RiskLevel> risk = kernel.tools().riskOf(call.toolName());
            if (risk.isEmpty()) {
                return blocked(BLOCKED_UNREGISTERED + call.toolName());
            }
            if (risk.get() != RiskLevel.READ_ONLY) {
                return blocked(BLOCKED_WRITE + call.toolName());
            }
            if (truncated) {
                return blocked(BLOCKED_TRUNCATED + call.toolName());
            }
            ToolContext context = new ToolContext(run.record().callerRef(), definition.key(), queued.runId(),
                    call.callId(), CancellationToken.none());
            ToolCatalog.ToolCallPlan plan = kernel.tools().prepare(context, call.toolName(), call.arguments(),
                    kernel.effectiveToolNames(definition), false);
            if (plan.rejection().isPresent()) {
                return blocked(BLOCKED_REJECTED + plan.rejection().get().content());
            }
            if (plan.requiresPermit()) {
                return blocked(BLOCKED_PERMIT + call.toolName());
            }
            if (!plan.approvalExempt() && requiresApproval(call, risk.get())) {
                return blocked(BLOCKED_APPROVAL + call.toolName());
            }
            ToolExecution execution = kernel.tools().execute(plan, CancellationToken.none());
            return new ToolOutcome(execution.invocation(), ReplayReport.ToolResultSource.EXECUTED, null);
        }

        /**
         * 这次只读调用按审批策略是否需要人工确认。只询问策略，不创建审批行，也不通知。
         *
         * @param call 工具调用
         * @param risk 风险等级
         * @return 需要确认时为 true
         */
        private boolean requiresApproval(ToolCall call, RiskLevel risk) {
            var request = kernel.approvals().describe(queued.runId(), call.callId(), call.toolName(),
                    call.arguments(), risk, null, run.record().scopeRef(), kernel.approvalTimeout());
            return kernel.approvals().requiresApproval(request);
        }

        /**
         * 构造一个被回放阻断的结果。
         *
         * @param message 阻断说明
         * @return 结果与来源
         */
        private ToolOutcome blocked(String message) {
            return new ToolOutcome(ToolInvocation.failed(message), ReplayReport.ToolResultSource.BLOCKED, null);
        }

        /**
         * 进入收尾并写终态条目，释放执行权。
         *
         * @param cause 结束原因
         */
        private void finish(FinishCause cause) {
            if (holder == null || run == null) {
                if (failure == null) {
                    failure = OPEN_FAILED;
                }
                return;
            }
            Run finished;
            try {
                finished = run.beginFinishing().settle(cause, kernel.clock().now());
            } catch (RuntimeException exception) {
                failure = failure == null ? EXECUTION_FAILED + exception.getMessage() : failure;
                return;
            }
            Entry entry = state.propose(queued.runId(), 0, new EntryPayload.RunFinished(
                    finished.record().status(), cause, finished.record().usage()));
            List<ExecutionStore.Write> writes = List.of(new ExecutionStore.AppendEntry(entry),
                    new ExecutionStore.UpdateRun(finished.record()), new ExecutionStore.ReleaseExecutionRight());
            if (!holder.commit(writes)) {
                failure = failure == null ? FINISH_FAILED : failure;
                return;
            }
            state.confirm();
            run = finished;
        }

        /**
         * 回放运行是否还没有进入终态。
         *
         * @return 需要补写终态时为 true
         */
        private boolean needsFinish() {
            if (holder == null || run == null) {
                return false;
            }
            return kernel.store().run(queued.runId()).map(record -> !record.status().terminal()).orElse(false);
        }

        /**
         * 汇总回放报告。
         *
         * @return 回放报告
         */
        private ReplayReport report() {
            RunRecord finished = kernel.store().run(queued.runId()).orElse(run == null ? queued : run.record());
            List<Entry> replayed = kernel.store().entries(session.sessionId(), 0L).stream()
                    .filter(entry -> entry.runId().equals(queued.runId())).toList();
            List<ReplayReport.EntryDifference> differences = differences(manifest.entries(), replayed);
            RunStatus status = finished.status();
            FinishCause cause = finished.finishCause();
            if (!status.terminal()) {
                status = RunStatus.FAILED;
                cause = FinishCause.RECOVERY_FAILED;
                if (failure == null) {
                    failure = INCOMPLETE;
                }
            }
            return new ReplayReport(original.runId(), queued.runId(), session.sessionId(), mode, status,
                    cause, finished.usage(), configMatched, skillMatched, differences.isEmpty(), differences,
                    toolReplays, elapsed(), failure, channelConfigs, limitations);
        }

        /**
         * 已用毫秒数。
         *
         * @return 毫秒数
         */
        private long elapsed() {
            return elapsedMillis(startedNanos, kernel.clock().nanoTime());
        }
    }

    /**
     * 逐条比较原运行与回放运行的条目签名。
     *
     * @param recorded 原运行的条目
     * @param replayed 回放运行的条目
     * @return 差异列表，完全一致时为空
     */
    private static List<ReplayReport.EntryDifference> differences(List<Entry> recorded, List<Entry> replayed) {
        List<Entry> leftEntries = comparable(recorded);
        List<Entry> rightEntries = comparable(replayed);
        List<ReplayReport.EntryDifference> differences = new ArrayList<>();
        int size = Math.max(leftEntries.size(), rightEntries.size());
        for (int index = 0; index < size; index++) {
            String left = index < leftEntries.size() ? signature(leftEntries.get(index)) : "";
            String right = index < rightEntries.size() ? signature(rightEntries.get(index)) : "";
            if (!left.equals(right)) {
                differences.add(new ReplayReport.EntryDifference(index, left, right));
            }
        }
        return differences;
    }

    /**
     * 只比较运行执行事实。会话创建属于会话生命周期，回放总会在新会话里写一条，它不是一次运行的执行输出。
     *
     * @param entries 条目
     * @return 参与比较的条目
     */
    private static List<Entry> comparable(List<Entry> entries) {
        return entries.stream().filter(entry -> entry.type() != EntryType.SESSION_CREATED).toList();
    }

    /**
     * 一条条目的规范化签名：回合序号、类型与内容，不含会话标识、运行标识与时间戳。
     *
     * @param entry 条目
     * @return 签名
     */
    private static String signature(Entry entry) {
        EntryPayload payload = entry.payload();
        String body;
        if (payload instanceof EntryPayload.SessionCreated created) {
            body = created.agentKey();
        } else if (payload instanceof EntryPayload.RunStarted started) {
            body = started.configHash().value();
        } else if (payload instanceof EntryPayload.UserMessage user) {
            body = Boolean.toString(user.interjection()) + "|" + user.text();
        } else if (payload instanceof EntryPayload.AssistantMessage message) {
            body = message.finishReason().name() + "|" + message.usage().inputTokens() + "|"
                    + message.usage().outputTokens() + "|" + message.text();
        } else if (payload instanceof EntryPayload.ToolCallRequest call) {
            body = call.callId() + "|" + call.toolName() + "|" + call.riskLevel().name() + "|" + call.arguments();
        } else if (payload instanceof EntryPayload.ToolResult result) {
            body = result.callId() + "|" + result.status().name() + "|" + result.truncated() + "|"
                    + result.content();
        } else if (payload instanceof EntryPayload.RunFinished finished) {
            body = finished.status().name() + "|" + finished.cause().name() + "|"
                    + finished.usage().inputTokens() + "|" + finished.usage().outputTokens();
        } else if (payload instanceof EntryPayload.RouteDecided route) {
            body = route.agentKey() + "|" + route.configVersion() + "|" + route.variant() + "|" + route.reason();
        } else if (payload instanceof EntryPayload.SkillLoaded skill) {
            body = skill.name() + "|" + skill.hash() + "|" + skill.body();
        } else if (payload instanceof EntryPayload.SkillUnloaded dropped) {
            body = dropped.name() + "|" + dropped.reason();
        } else {
            body = payload.type().code();
        }
        return entry.turnNo() + ":" + entry.type().code() + ":" + body;
    }

    /**
     * 一次工具结果与它的来源。
     *
     * @param invocation     调用结论
     * @param source         结果来源
     * @param recordedStatus 录制结果的状态，没有录制时为空
     */
    private record ToolOutcome(ToolInvocation invocation, ReplayReport.ToolResultSource source,
            ToolStatus recordedStatus) {
    }
}

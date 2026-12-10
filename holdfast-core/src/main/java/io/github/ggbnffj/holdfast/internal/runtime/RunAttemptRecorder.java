package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.internal.governance.ToolResults;
import io.github.ggbnffj.holdfast.internal.orchestration.ModelCallReport;
import io.github.ggbnffj.holdfast.internal.orchestration.ModelCallStatus;
import io.github.ggbnffj.holdfast.internal.port.Clock;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.RunAttemptRecord;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.TraceContext;
import io.github.ggbnffj.holdfast.port.Usage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * 运行尝试记录器：把每一次模型调用落成一条 agent_run_attempt。
 *
 * 职责说明：
 * 模型调用开始时记账，收到文本增量时累积输出，调用结束时按结局写入错误类别、用量、起止时间、结果引用与内联输出。
 * 输出按单条上限截断并标记，原文不进入日志或遥测。记录是执行事实，独立于持有者提交，也不进入模型输入。
 *
 * 约束说明：
 * 属于内核内部，不在公开面上。只在运行的线程上调用；结束时先缓冲，由运行层在条目落成后补上结果引用再统一写出。
 * 存储失败时停止后续记录并记日志，不让排障材料拖垮运行。技能尚未实现时技能哈希为空，接管与回放按空值校验。
 *
 * @author liushuo
 * @date 2026/12/08
 */
final class RunAttemptRecorder {

    /** 日志记录器。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(RunAttemptRecorder.class);

    /** 模型输出内联存储的单条上限，1 MB。 */
    static final int MAX_OUTPUT_BYTES = 1024 * 1024;

    /** 尝试读取已有序号失败时的说明。 */
    private static final String NUMBERING_FAILED = "读取已有运行尝试失败，本次运行不再记录尝试：{}";

    /** 写入尝试记录失败时的说明。 */
    private static final String APPEND_FAILED = "写入运行尝试失败，本次运行不再记录尝试：{}";

    /** 成功尝试的错误类别。 */
    private static final String SUCCESS = null;

    /** 被取消的尝试。 */
    private static final String CANCELLED = "CANCELLED";

    /** 本地超时的尝试。 */
    private static final String TIMED_OUT = "TIMED_OUT";

    /** 崩溃打断的尝试。 */
    private static final String ABORTED = "ABORTED";

    /** 没有错误类别时的占位。 */
    private static final String FAILED = "FAILED";

    /** 结果引用前缀。 */
    private static final String ENTRY_REF = "entry:";

    /** 缓冲的尝试条数起步容量。 */
    private static final int BUFFER_CAPACITY = 4;

    /** 执行存储。 */
    private final ExecutionStore store;

    /** 所属运行。 */
    private final RunId runId;

    /** 内核时钟。 */
    private final Clock clock;

    /** 运行遥测。 */
    private final RunTelemetry telemetry;

    /** 本次尝试的追踪上下文。 */
    private final TraceContext trace;

    /** 下一个尝试序号；零表示还没向存储读过已有序号。 */
    private int nextAttemptNo;

    /** 记录是否因为存储错误而停用。 */
    private boolean disabled;

    /** 已经结束、还没写出的尝试。 */
    private final List<Attempt> pending = new ArrayList<>(BUFFER_CAPACITY);

    /**
     * 用执行存储、运行、时钟与遥测构造，不携带追踪上下文。
     *
     * @param store     执行存储
     * @param runId     运行标识
     * @param clock     内核时钟
     * @param telemetry 运行遥测
     */
    RunAttemptRecorder(ExecutionStore store, RunId runId, Clock clock, RunTelemetry telemetry) {
        this(store, runId, clock, telemetry, TraceContext.NONE);
    }

    /**
     * 用执行存储、运行、时钟与遥测构造。
     *
     * @param store     执行存储
     * @param runId     运行标识
     * @param clock     内核时钟
     * @param telemetry 运行遥测
     * @param trace     追踪上下文
     */
    RunAttemptRecorder(ExecutionStore store, RunId runId, Clock clock, RunTelemetry telemetry, TraceContext trace) {
        this.store = Objects.requireNonNull(store, "执行存储不能为空");
        this.runId = Objects.requireNonNull(runId, "运行标识不能为空");
        this.clock = Objects.requireNonNull(clock, "时钟不能为空");
        this.telemetry = Objects.requireNonNull(telemetry, "运行遥测不能为空");
        this.trace = trace == null ? TraceContext.NONE : trace;
    }

    /**
     * 开始一次模型尝试的记账。
     *
     * @param model      模型标识
     * @param configHash 配置快照哈希
     * @param skillHash  技能哈希，未实现时为空
     * @return 这次尝试的记账对象，记录已经停用时为不落库的空对象
     */
    Attempt begin(String model, String configHash, String skillHash) {
        if (!numbered()) {
            return Attempt.noop();
        }
        telemetry.runTrace(runId, trace, nextAttemptNo);
        return new Attempt(this, nextAttemptNo, model, configHash, skillHash, clock.now());
    }

    /**
     * 补记一次被崩溃打断的尝试：没有完整的模型输出，只有已经落进进度的部分文本。
     *
     * 记录作为一条写入交给调用方，与被中止条目、进度清除在同一个提交里落库，接管重复发现同一段进度
     * 也不会写出第二行。
     *
     * @param model      模型标识
     * @param configHash 配置快照哈希
     * @param skillHash  技能哈希，未实现时为空
     * @param startedAt  开始时间
     * @param resultRef  结果引用，可空
     * @param output     已收到的部分输出
     * @param writes     尝试记录追加进去的提交写入清单
     */
    void aborted(String model, String configHash, String skillHash, Instant startedAt, String resultRef,
            String output, List<ExecutionStore.Write> writes) {
        if (!numbered()) {
            return;
        }
        Attempt attempt = new Attempt(this, nextAttemptNo, model, configHash, skillHash, startedAt);
        telemetry.runTrace(runId, trace, nextAttemptNo);
        nextAttemptNo++;
        ToolResults.Result capped = cap(output);
        attempt.output = capped.content();
        attempt.outputTruncated = capped.truncated();
        if (capped.truncated()) {
            telemetry.runAttemptTruncated(runId, utf8Length(output));
        }
        attempt.errorCategory = ABORTED;
        attempt.finishedAt = clock.now();
        attempt.resultRef = resultRef;
        attempt.finished = true;
        writes.add(new ExecutionStore.AppendRunAttempt(attempt.toRecord()));
    }

    /**
     * 补上最近一次尝试的结果引用。结果引用指向承载模型输出的条目。
     *
     * @param seq 条目顺序号
     */
    void referenceLatest(long seq) {
        if (pending.isEmpty()) {
            return;
        }
        Attempt latest = pending.get(pending.size() - 1);
        if (latest.resultRef == null) {
            latest.resultRef = ENTRY_REF + seq;
        }
    }

    /**
     * 把缓冲的尝试记录写出。没有缓冲或记录已停用时为空操作。
     */
    void flush() {
        if (disabled || pending.isEmpty()) {
            return;
        }
        List<Attempt> writing = new ArrayList<>(pending);
        pending.clear();
        for (Attempt attempt : writing) {
            try {
                store.appendRunAttempt(attempt.toRecord());
            } catch (RuntimeException exception) {
                disabled = true;
                LOGGER.warn(APPEND_FAILED, exception.getMessage());
                return;
            }
        }
    }

    /**
     * 把一次已经结束的尝试放进缓冲。
     *
     * @param attempt 尝试记账
     * @param report  模型尝试的结局
     */
    private void finish(Attempt attempt, ModelCallReport report) {
        if (disabled || attempt.finished) {
            return;
        }
        attempt.finished = true;
        nextAttemptNo = Math.max(nextAttemptNo, attempt.attemptNo + 1);
        ToolResults.Result capped = cap(attempt.text.toString());
        if (capped.truncated()) {
            telemetry.runAttemptTruncated(runId, utf8Length(attempt.text));
        }
        attempt.output = capped.content();
        attempt.outputTruncated = capped.truncated();
        attempt.errorCategory = errorCategory(report);
        attempt.usage = report.usage();
        attempt.finishedAt = clock.now();
        pending.add(attempt);
    }

    /**
     * 读一次已有尝试，确定下一个序号。读取失败时停用记录。
     *
     * @return 记录可用时为 true
     */
    private boolean numbered() {
        if (disabled) {
            return false;
        }
        if (nextAttemptNo > 0) {
            return true;
        }
        try {
            List<RunAttemptRecord> existing = store.runAttempts(runId);
            int max = 0;
            for (RunAttemptRecord attempt : existing) {
                max = Math.max(max, attempt.attemptNo());
            }
            nextAttemptNo = max + 1;
            return true;
        } catch (RuntimeException exception) {
            disabled = true;
            LOGGER.warn(NUMBERING_FAILED, exception.getMessage());
            return false;
        }
    }

    /**
     * 按 UTF-8 字节上限截断输出。
     *
     * @param text 模型输出
     * @return 截断后的文本与标记
     */
    private static ToolResults.Result cap(String text) {
        return ToolResults.truncate(text, MAX_OUTPUT_BYTES);
    }

    /**
     * 把尝试结局折算成错误类别：成功为空，其余用类别名或专用标记。
     *
     * @param report 尝试记账
     * @return 错误类别
     */
    private static String errorCategory(ModelCallReport report) {
        if (report.status() == ModelCallStatus.COMPLETED) {
            return SUCCESS;
        }
        if (report.status() == ModelCallStatus.CANCELLED) {
            return CANCELLED;
        }
        if (report.status() == ModelCallStatus.TIMED_OUT) {
            return TIMED_OUT;
        }
        return report.failure() == null ? FAILED : report.failure().name();
    }

    /**
     * 文本的 UTF-8 字节数。
     *
     * @param text 文本
     * @return 字节数
     */
    private static int utf8Length(CharSequence text) {
        int bytes = 0;
        int index = 0;
        while (index < text.length()) {
            int codePoint = Character.codePointAt(text, index);
            if (codePoint < 0x80) {
                bytes += 1;
            } else if (codePoint < 0x800) {
                bytes += 2;
            } else if (codePoint < 0x10000) {
                bytes += 3;
            } else {
                bytes += 4;
            }
            index += Character.charCount(codePoint);
        }
        return bytes;
    }

    /**
     * 一次模型尝试的记账：在调用期间累积输出，结束时由记录器放进缓冲。
     */
    static final class Attempt {

        /** 记账所属的记录器，空对象时为空。 */
        private final RunAttemptRecorder recorder;

        /** 尝试序号。 */
        private final int attemptNo;

        /** 模型标识。 */
        private final String model;

        /** 配置快照哈希。 */
        private final String configHash;

        /** 技能哈希。 */
        private final String skillHash;

        /** 开始时间。 */
        private final Instant startedAt;

        /** 到目前为止收到的输出。 */
        private final StringBuilder text = new StringBuilder();

        /** 是否已经结束。 */
        private boolean finished;

        /** 结局对应的错误类别。 */
        private String errorCategory;

        /** 这次尝试的用量。 */
        private Usage usage = Usage.NONE;

        /** 结束时间。 */
        private Instant finishedAt;

        /** 结果引用。 */
        private String resultRef;

        /** 截断后的输出。 */
        private String output = "";

        /** 输出是否截断过。 */
        private boolean outputTruncated;

        /**
         * 用记录器、序号与标识构造。
         *
         * @param recorder   记录器
         * @param attemptNo  尝试序号
         * @param model      模型标识
         * @param configHash 配置快照哈希
         * @param skillHash  技能哈希
         * @param startedAt  开始时间
         */
        private Attempt(RunAttemptRecorder recorder, int attemptNo, String model, String configHash, String skillHash,
                Instant startedAt) {
            this.recorder = recorder;
            this.attemptNo = attemptNo;
            this.model = model;
            this.configHash = configHash;
            this.skillHash = skillHash;
            this.startedAt = startedAt;
        }

        /**
         * 一个不落库的空对象，记录停用后仍可接住观察者的回调。
         */
        private Attempt() {
            this.recorder = null;
            this.attemptNo = 0;
            this.model = "";
            this.configHash = "";
            this.skillHash = null;
            this.startedAt = Instant.EPOCH;
        }

        /**
         * 创建不落库的空对象。
         *
         * @return 空对象
         */
        static Attempt noop() {
            return new Attempt();
        }

        /**
         * 收下一段文本增量。
         *
         * @param delta 文本增量
         */
        void append(String delta) {
            if (recorder == null || finished || delta == null || delta.isEmpty()) {
                return;
            }
            text.append(delta);
        }

        /**
         * 一次模型尝试结束。
         *
         * @param report 尝试记账
         */
        void finish(ModelCallReport report) {
            if (recorder == null || finished) {
                return;
            }
            recorder.finish(this, report);
        }

        /**
         * 组装落库用的记录。
         *
         * @return 尝试记录
         */
        private RunAttemptRecord toRecord() {
            return new RunAttemptRecord(recorder.runId, attemptNo, model, errorCategory, usage, configHash, skillHash,
                    startedAt, finishedAt, resultRef, output, outputTruncated);
        }
    }
}

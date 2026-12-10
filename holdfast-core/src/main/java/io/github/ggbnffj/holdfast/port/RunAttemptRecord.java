package io.github.ggbnffj.holdfast.port;

import java.time.Instant;
import java.util.Objects;

/**
 * 运行尝试记录：一次模型调用的执行事实。
 *
 * 职责说明：
 * 每次模型尝试记下尝试序号、模型、错误类别、用量、配置与技能哈希、起止时间、结果引用与内联的模型输出。
 * 它是回放材料的组成部分，不进入模型输入，也不替代条目。
 *
 * 约束说明：
 * 运行与尝试序号唯一，尝试序号从 1 起。模型、用量、配置哈希与开始时间必填；错误类别、技能哈希、结束时间、
 * 结果引用与输出可空。输出由内核按单条上限截断，截断时把标记置为 true。
 *
 * @param runId          所属运行
 * @param attemptNo      尝试序号，从 1 起
 * @param model          模型标识
 * @param errorCategory  错误类别，成功时为空
 * @param usage          这次尝试的用量
 * @param configHash     配置快照哈希
 * @param skillHash      技能哈希，可空
 * @param startedAt      开始时间
 * @param finishedAt     结束时间，未结束时为空
 * @param resultRef      结果引用，可空
 * @param output         模型输出，已按上限截断，成功与失败尝试都可能带部分输出
 * @param outputTruncated 输出是否被截断过
 * @author liushuo
 * @date 2026/12/08
 */
public record RunAttemptRecord(RunId runId, int attemptNo, String model, String errorCategory, Usage usage,
        String configHash, String skillHash, Instant startedAt, Instant finishedAt, String resultRef, String output,
        boolean outputTruncated) {

    /** 尝试序号不是正数时报告的原因。 */
    private static final String BAD_ATTEMPT = "尝试序号从 1 起，实际是 ";

    /** 模型或配置哈希为空白时报告的原因。 */
    private static final String BLANK = "模型与配置快照哈希不能为空白";

    /**
     * 校验各组成部分存在，尝试序号为正，标识非空白；输出缺失时按空串处理。
     */
    public RunAttemptRecord {
        Objects.requireNonNull(runId, "运行标识不能为空");
        Objects.requireNonNull(model, "模型标识不能为空");
        Objects.requireNonNull(usage, "用量不能为空");
        Objects.requireNonNull(configHash, "配置快照哈希不能为空");
        Objects.requireNonNull(startedAt, "开始时间不能为空");
        if (attemptNo < 1) {
            throw new IllegalArgumentException(BAD_ATTEMPT + attemptNo);
        }
        if (model.isBlank() || configHash.isBlank()) {
            throw new IllegalArgumentException(BLANK);
        }
        output = output == null ? "" : output;
    }

    /**
     * 不带内联输出的尝试记录，兼容尚未记录输出的调用方与旧数据。
     *
     * @param runId         所属运行
     * @param attemptNo     尝试序号
     * @param model         模型标识
     * @param errorCategory 错误类别
     * @param usage         用量
     * @param configHash    配置快照哈希
     * @param skillHash     技能哈希
     * @param startedAt     开始时间
     * @param finishedAt    结束时间
     * @param resultRef     结果引用
     */
    public RunAttemptRecord(RunId runId, int attemptNo, String model, String errorCategory, Usage usage,
            String configHash, String skillHash, Instant startedAt, Instant finishedAt, String resultRef) {
        this(runId, attemptNo, model, errorCategory, usage, configHash, skillHash, startedAt, finishedAt, resultRef,
                "", false);
    }
}

package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.internal.orchestration.ModelCallLimits;
import io.github.ggbnffj.holdfast.internal.orchestration.ModelCallReport;
import io.github.ggbnffj.holdfast.internal.port.Clock;
import io.github.ggbnffj.holdfast.port.ModelPriceTable;
import io.github.ggbnffj.holdfast.port.RunId;

import java.util.Objects;

/**
 * 一次运行里模型尝试的记账接缝：给观察者提供超时与单调时钟，把尝试结局折算成成本后交给遥测。
 *
 * 职责说明：
 * 正常运行与压缩摘要使用同一个接缝，所以每次模型尝试都会留下一条带用量、成本与耗时的遥测事件。
 * 记账不改运行状态，也不碰存储。
 *
 * 约束说明：
 * 属于内核内部，不在公开面上。遥测实现必须立即返回，不得阻塞运行线程。
 *
 * @author liushuo
 * @date 2026/12/06
 */
final class ModelAttemptMonitor {

    /** 所属运行。 */
    private final RunId runId;

    /** 模型渠道。 */
    private final String channel;

    /** 三种超时。 */
    private final ModelCallLimits limits;

    /** 单价表。 */
    private final ModelPriceTable priceTable;

    /** 运行遥测。 */
    private final RunTelemetry telemetry;

    /** 内核时钟。 */
    private final Clock clock;

    /**
     * 用运行、渠道、超时、单价表、遥测与时钟构造。
     *
     * @param runId     运行标识
     * @param channel   模型渠道
     * @param limits    三种超时
     * @param priceTable 单价表
     * @param telemetry 运行遥测
     * @param clock     内核时钟
     */
    ModelAttemptMonitor(RunId runId, String channel, ModelCallLimits limits, ModelPriceTable priceTable,
            RunTelemetry telemetry, Clock clock) {
        this.runId = Objects.requireNonNull(runId, "运行标识不能为空");
        this.channel = Objects.requireNonNull(channel, "模型渠道不能为空");
        this.limits = Objects.requireNonNull(limits, "超时配置不能为空");
        this.priceTable = Objects.requireNonNull(priceTable, "单价表不能为空");
        this.telemetry = Objects.requireNonNull(telemetry, "运行遥测不能为空");
        this.clock = Objects.requireNonNull(clock, "内核时钟不能为空");
    }

    /**
     * 这一次模型调用的三种超时。
     *
     * @return 超时配置
     */
    ModelCallLimits limits() {
        return limits;
    }

    /**
     * 内核的单调时钟读数。
     *
     * @return 纳秒数
     */
    long nanoTime() {
        return clock.nanoTime();
    }

    /**
     * 一次模型尝试结束：折算成本并发出遥测事件。
     *
     * @param report 尝试记账
     */
    void attemptFinished(ModelCallReport report) {
        long costMicros = priceTable.costMicros(channel, report.usage());
        telemetry.modelAttempt(runId, channel, report.usage(), costMicros, report.elapsedMillis(),
                report.firstTokenMillis(), report.status(), report.failure());
    }
}

package io.github.ggbnffj.holdfast.internal.orchestration;

import io.github.ggbnffj.holdfast.port.JsonCodec;

import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * 阶段门槛决策：结构化输出里的最终结论、原因与目标阶段。
 *
 * 职责说明：
 * 门槛模型必须返回固定 JSON：决策为 STAY、ADVANCE、SKIP 或 EXIT，原因必填，前进与跳过可以带目标阶段。
 * 解析只认结构化输出，不做自由文本猜测；目标阶段必须存在、向前、在门槛允许的目标里，并且中间阶段都可跳过。
 *
 * 约束说明：
 * 属于内核内部，不在公开面上。解析失败返回带原因的无效结论，由运行层决定修复一次还是按策略收尾。
 *
 * @author liushuo
 * @date 2026/12/09
 */
public record StageGateDecision(Decision decision, String reason, String targetStage) {

    /**
     * 冻结决策、原因与目标阶段。
     */
    public StageGateDecision {
        Objects.requireNonNull(decision, "门槛决策不能为空");
        Objects.requireNonNull(reason, "门槛原因不能为空");
    }

    /**
     * 门槛决策的四种结论。
     */
    public enum Decision {

        /** 留在当前阶段，再来一轮。 */
        STAY,

        /** 前进到下一个或指定的后续阶段。 */
        ADVANCE,

        /** 跳过中间阶段，直接进入指定阶段。 */
        SKIP,

        /** 结束运行。 */
        EXIT
    }

    /**
     * 一次解析的结果：有效时带决策，无效时带可读说明。
     *
     * @param decision 决策，无效时为空
     * @param error    无效说明，有效时为空
     */
    public record Parsed(StageGateDecision decision, String error) {

        /**
         * 解析是否成功。
         *
         * @return 成功时为 true
         */
        public boolean valid() {
            return decision != null;
        }
    }

    /**
     * 解析门槛模型的输出。
     *
     * @param output        模型输出
     * @param codec         JSON 编解码端口，为空时视为无效
     * @param plan          链式计划
     * @param currentIndex  当前阶段位置
     * @param allowedTargets 门槛允许的转移目标
     * @return 解析结果
     */
    public static Parsed parse(String output, JsonCodec codec, ChainedPlan plan, int currentIndex,
            Set<String> allowedTargets) {
        if (codec == null) {
            return invalid("没有 JSON 编解码器，无法解析门槛输出");
        }
        if (output == null || output.isBlank()) {
            return invalid("门槛输出为空");
        }
        Map<?, ?> object;
        try {
            object = codec.decode(output.trim(), Map.class);
        } catch (RuntimeException exception) {
            return invalid("门槛输出不是合法的 JSON：" + exception.getMessage());
        }
        if (object == null) {
            return invalid("门槛输出不是 JSON 对象");
        }
        Decision decision;
        try {
            Object raw = object.get("decision");
            if (!(raw instanceof String text)) {
                return invalid("门槛输出缺少字符串字段 decision");
            }
            decision = Decision.valueOf(text.trim().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException exception) {
            return invalid("decision 不是 STAY、ADVANCE、SKIP 或 EXIT");
        }
        Object rawReason = object.get("reason");
        if (!(rawReason instanceof String reason) || reason.isBlank()) {
            return invalid("门槛输出缺少非空字段 reason");
        }
        Object rawTarget = object.get("targetStage");
        String target = rawTarget instanceof String text && !text.isBlank() ? text.trim() : null;
        if (decision == Decision.STAY || decision == Decision.EXIT) {
            return new Parsed(new StageGateDecision(decision, reason, target), null);
        }
        if (decision == Decision.SKIP && target == null) {
            return invalid("跳过必须带 targetStage");
        }
        if (target == null) {
            int next = plan.nextIndex(currentIndex);
            if (next < 0) {
                return new Parsed(new StageGateDecision(Decision.ADVANCE, reason, null), null);
            }
            String nextName = plan.stage(next).name();
            if (!allowedTargets.contains(nextName)) {
                return invalid("下一个阶段不在门槛允许的目标里：" + nextName);
            }
            return new Parsed(new StageGateDecision(decision, reason, nextName), null);
        }
        int targetIndex = plan.indexOf(target);
        if (targetIndex < 0) {
            return invalid("目标阶段不存在：" + target);
        }
        if (targetIndex <= currentIndex) {
            return invalid("目标阶段必须向前：" + target);
        }
        if (!allowedTargets.contains(target)) {
            return invalid("目标阶段不在门槛允许的目标里：" + target);
        }
        if (!plan.canSkip(currentIndex, targetIndex)) {
            return invalid("中间阶段里有不可跳过的阶段：" + target);
        }
        return new Parsed(new StageGateDecision(decision, reason, target), null);
    }

    /**
     * 构造一个无效解析结果。
     *
     * @param error 无效说明
     * @return 无效结果
     */
    private static Parsed invalid(String error) {
        return new Parsed(null, error);
    }
}

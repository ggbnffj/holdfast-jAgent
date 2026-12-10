package io.github.ggbnffj.holdfast;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * 链式定义：一组固定阶段及其模型、指令、工具子集、门槛与可否跳过。
 *
 * 职责说明：
 * 这是宿主可以编程构造或由配置翻译来的公开输入类型，只做输入与校验，不执行任何阶段。
 * 内核在受理或启动时把它编译成内部执行计划；阶段内仍是有界 ReAct，复用一期的模型与工具治理。
 *
 * 约束说明：
 * 阶段名必须唯一；阶段的模型渠道与系统指令不能是空白，工具名不能是空白；门槛至少有一个转移目标，
 * 且转移目标必须是已存在的、位于当前阶段之后的阶段，不能把阶段转移回它自己或更早的阶段。阶段工具是否是智能体白名单的子集由智能体定义再校验。
 *
 * 阶段配置示例：
 * new ChainedDefinition(List.of(
 *     new Stage("understand", "small", "理解需求", Set.of("search"), null, false),
 *     new Stage("answer", "large", "给出结论", Set.of(),
 *         new Gate("判断是否可以结束", Set.of("answer"), InvalidGatePolicy.STAY), false)));
 *
 * 阶段门槛只接受结构化输出，例如：
 * {"decision":"ADVANCE","reason":"信息足够","targetStage":"answer"}。
 * 决策只能是 STAY、ADVANCE、SKIP 或 EXIT，原因必填；前进与跳过可以带目标阶段。
 *
 * @author liushuo
 * @date 2026/12/08
 */
public record ChainedDefinition(List<Stage> stages) implements PlanSpec {

    /** 阶段列表缺失或为空时报告的原因。 */
    private static final String STAGES_REQUIRED = "链式定义的阶段列表不能为空";

    /** 阶段列表里出现空阶段时报告的原因。 */
    private static final String STAGE_REQUIRED = "链式定义的阶段不能为空";

    /** 阶段名缺失或为空白时报告的原因。 */
    private static final String STAGE_NAME_BLANK = "阶段名不能是空白";

    /** 阶段名重复时报告的原因。 */
    private static final String STAGE_NAME_DUPLICATED = "阶段名重复：";

    /** 阶段引用的模型渠道缺失或为空白时报告的原因。 */
    private static final String STAGE_MODEL_BLANK = "阶段引用的模型渠道不能是空白：";

    /** 阶段系统指令缺失时报告的原因。 */
    private static final String STAGE_PROMPT_REQUIRED = "阶段系统指令不能为空：";

    /** 阶段工具子集缺失时报告的原因。 */
    private static final String STAGE_TOOLS_REQUIRED = "阶段工具子集不能为空：";

    /** 阶段工具名为空白时报告的原因。 */
    private static final String STAGE_TOOL_BLANK = "阶段工具名不能是空白：";

    /** 门槛指令缺失或为空白时报告的原因。 */
    private static final String GATE_INSTRUCTION_BLANK = "阶段门槛指令不能是空白";

    /** 门槛转移目标集合缺失时报告的原因。 */
    private static final String GATE_TARGETS_REQUIRED = "阶段门槛的转移目标不能为空";

    /** 门槛转移目标为空白时报告的原因。 */
    private static final String GATE_TARGET_BLANK = "阶段门槛的转移目标不能是空白";

    /** 门槛转移目标不存在时报告的原因。 */
    private static final String GATE_TARGET_UNKNOWN = "阶段门槛引用了不存在的转移目标：";

    /** 门槛转移目标指回阶段自身时报告的原因。 */
    private static final String GATE_TARGET_SELF = "阶段门槛不能把阶段转移回它自己：";

    /** 门槛转移目标位于当前阶段之前时报告的原因。 */
    private static final String GATE_TARGET_BACKWARD = "阶段门槛的转移目标必须在当前阶段之后：";

    /** 门槛无效输出策略缺失时报告的原因。 */
    private static final String GATE_POLICY_REQUIRED = "阶段门槛的无效输出策略不能为空";

    /**
     * 校验阶段列表非空、阶段名唯一、门槛的转移目标存在且位于当前阶段之后。
     */
    public ChainedDefinition {
        Objects.requireNonNull(stages, STAGES_REQUIRED);
        if (stages.isEmpty()) {
            throw new IllegalArgumentException(STAGES_REQUIRED);
        }
        Map<String, Integer> positions = new LinkedHashMap<>();
        for (int index = 0; index < stages.size(); index++) {
            Stage stage = stages.get(index);
            Objects.requireNonNull(stage, STAGE_REQUIRED);
            if (positions.putIfAbsent(stage.name(), index) != null) {
                throw new IllegalArgumentException(STAGE_NAME_DUPLICATED + stage.name());
            }
        }
        for (Stage stage : stages) {
            checkGate(stage, positions);
        }
        stages = List.copyOf(stages);
    }

    /**
     * 链式定义对应的编排模式。
     *
     * @return 链式模式
     */
    @Override
    public OrchestrationMode mode() {
        return OrchestrationMode.CHAINED;
    }

    /**
     * 校验一个阶段的门槛：转移目标必须存在，且位于当前阶段之后。
     *
     * @param stage     阶段
     * @param positions 阶段名到声明顺序下标的映射
     */
    private static void checkGate(Stage stage, Map<String, Integer> positions) {
        Gate gate = stage.gate();
        if (gate == null) {
            return;
        }
        int current = positions.get(stage.name());
        for (String target : gate.targets()) {
            Integer targetPosition = positions.get(target);
            if (targetPosition == null) {
                throw new IllegalArgumentException(GATE_TARGET_UNKNOWN + target);
            }
            if (targetPosition == current) {
                throw new IllegalArgumentException(GATE_TARGET_SELF + target);
            }
            if (targetPosition < current) {
                throw new IllegalArgumentException(GATE_TARGET_BACKWARD + stage.name() + " → " + target);
            }
        }
    }

    /**
     * 链式定义里的一个阶段。
     *
     * @param name        阶段名，在定义里唯一
     * @param modelChannel 这个阶段使用的模型渠道
     * @param systemPrompt 这个阶段的系统指令
     * @param tools       这个阶段可见的工具子集
     * @param gate        阶段门槛，没有门槛时为空
     * @param skippable   是否允许被跳过
     */
    public record Stage(String name, String modelChannel, String systemPrompt, Set<String> tools, Gate gate,
            boolean skippable) {

        /**
         * 校验阶段名、模型渠道、系统指令与工具子集。
         */
        public Stage {
            Objects.requireNonNull(name, STAGE_NAME_BLANK);
            Objects.requireNonNull(modelChannel, STAGE_MODEL_BLANK + name);
            Objects.requireNonNull(systemPrompt, STAGE_PROMPT_REQUIRED + name);
            Objects.requireNonNull(tools, STAGE_TOOLS_REQUIRED + name);
            if (name.isBlank()) {
                throw new IllegalArgumentException(STAGE_NAME_BLANK);
            }
            if (modelChannel.isBlank()) {
                throw new IllegalArgumentException(STAGE_MODEL_BLANK + name);
            }
            if (systemPrompt.isBlank()) {
                throw new IllegalArgumentException(STAGE_PROMPT_REQUIRED + name);
            }
            for (String tool : tools) {
                Objects.requireNonNull(tool, STAGE_TOOL_BLANK + name);
                if (tool.isBlank()) {
                    throw new IllegalArgumentException(STAGE_TOOL_BLANK + name);
                }
            }
            tools = Set.copyOf(tools);
        }
    }

    /**
     * 阶段门槛配置：结构化决策的指令、允许的转移目标与无效输出策略。
     *
     * @param instruction 门槛判断的指令
     * @param targets     允许的转移目标阶段名
     * @param onInvalid   门槛输出无效时的策略
     */
    public record Gate(String instruction, Set<String> targets, InvalidGatePolicy onInvalid) {

        /**
         * 校验门槛指令、转移目标与无效输出策略。
         */
        public Gate {
            Objects.requireNonNull(instruction, GATE_INSTRUCTION_BLANK);
            Objects.requireNonNull(targets, GATE_TARGETS_REQUIRED);
            Objects.requireNonNull(onInvalid, GATE_POLICY_REQUIRED);
            if (instruction.isBlank()) {
                throw new IllegalArgumentException(GATE_INSTRUCTION_BLANK);
            }
            if (targets.isEmpty()) {
                throw new IllegalArgumentException(GATE_TARGETS_REQUIRED);
            }
            for (String target : targets) {
                Objects.requireNonNull(target, GATE_TARGET_BLANK);
                if (target.isBlank()) {
                    throw new IllegalArgumentException(GATE_TARGET_BLANK);
                }
            }
            targets = Set.copyOf(targets);
        }
    }

    /**
     * 门槛输出无效时的处理策略。
     *
     * @author liushuo
     * @date 2026/12/08
     */
    public enum InvalidGatePolicy {

        /** 停留在当前阶段，再给一次机会。 */
        STAY,

        /** 直接结束运行。 */
        FAIL
    }
}

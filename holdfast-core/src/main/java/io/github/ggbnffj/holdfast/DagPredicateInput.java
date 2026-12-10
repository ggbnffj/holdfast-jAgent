package io.github.ggbnffj.holdfast;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * DAG 规则节点的输入：节点标识、运行目标与已经解析好的上游输入。
 *
 * 职责说明：
 * 这是宿主注册规则谓词时拿到的只读值对象。inputs 的键是定义里的输入来源，值是运行目标或上游节点的输出；
 * 上游失败时值是以 ERROR 开头的失败说明，谓词据此决定分支如何收尾。谓词是纯函数式判断，
 * 内核只接受命名谓词，不做表达式 DSL，也不执行代码节点。
 *
 * 约束说明：
 * 属于公开面，宿主通过内核构建器按名称登记 Predicate。内核在规则节点执行时构造并传入，不对外持久化。
 *
 * @param nodeId 规则节点标识
 * @param goal   本次运行的输入
 * @param inputs 输入来源到已解析值的映射
 * @author liushuo
 * @date 2026/12/09
 */
public record DagPredicateInput(String nodeId, String goal, Map<String, String> inputs) {

    /** 节点标识或目标缺失时报告的原因。 */
    private static final String REQUIRED = "DAG 规则节点的节点标识与目标不能为空";

    /**
     * 校验节点标识与目标存在，并把输入映射冻结成不可变副本。
     */
    public DagPredicateInput {
        Objects.requireNonNull(nodeId, REQUIRED);
        Objects.requireNonNull(goal, REQUIRED);
        inputs = inputs == null ? Map.of() : Map.copyOf(new LinkedHashMap<>(inputs));
        if (nodeId.isBlank()) {
            throw new IllegalArgumentException(REQUIRED);
        }
    }

    /**
     * 按输入来源取已经解析好的值。
     *
     * @param source 输入来源，例如 $goal 或上游节点标识
     * @return 值，没有这个来源时为空
     */
    public String input(String source) {
        return inputs.get(source);
    }
}

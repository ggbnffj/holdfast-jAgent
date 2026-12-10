package io.github.ggbnffj.holdfast.internal.orchestration;

import java.util.Set;

/**
 * 定义引用清单：编译执行计划时可用的模型渠道、工具、谓词与写工具名称。
 *
 * 职责说明：
 * 公开定义只做结构校验，引用是否真的存在需要结合宿主登记的能力再查。编译时把这份清单交给编译器，
 * 模型渠道与工具名缺失、规则节点引用了没有登记的谓词，都会在受理前变成可读的拒绝原因。
 * 写工具集合用来校验 DAG 工具节点是否如实声明了写标记，避免把写调用当成只读并行。
 *
 * 约束说明：
 * 属于内核内部，不在公开面上。集合为空表示对应类别没有任何可用引用。
 *
 * @author liushuo
 * @date 2026/12/08
 */
public record DefinitionReferences(Set<String> modelChannels, Set<String> tools, Set<String> predicates,
        Set<String> writeTools) {

    /**
     * 冻结四类引用集合，缺失的类别按空集合处理。
     */
    public DefinitionReferences {
        modelChannels = modelChannels == null ? Set.of() : Set.copyOf(modelChannels);
        tools = tools == null ? Set.of() : Set.copyOf(tools);
        predicates = predicates == null ? Set.of() : Set.copyOf(predicates);
        writeTools = writeTools == null ? Set.of() : Set.copyOf(writeTools);
    }

    /**
     * 不带写工具集合的引用清单，供只做引用存在性校验的调用方使用。
     *
     * @param modelChannels 可用的模型渠道
     * @param tools         可用的工具
     * @param predicates    可用的谓词
     */
    public DefinitionReferences(Set<String> modelChannels, Set<String> tools, Set<String> predicates) {
        this(modelChannels, tools, predicates, Set.of());
    }
}

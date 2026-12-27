package io.github.ggbnffj.holdfast;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * DAG 定义：节点列表与依赖边，节点类型只有工具、模型与规则三种。
 *
 * 职责说明：
 * 这是宿主可以编程构造或由配置翻译来的公开输入类型，只做输入与校验，不执行任何节点。
 * 内核在受理或启动时把它编译成内部执行计划；调度时复用一期的模型、工具、台账与治理原语。
 *
 * 约束说明：
 * 节点标识唯一；依赖边两端的节点都存在且不形成环；每个节点的输入映射必须覆盖它的全部前驱；
 * 工具与模型引用不能是空白；只有工具节点可以标记为写节点。代码节点明确不支持，定义时拒绝。
 * 引用是否真的存在由编译阶段结合宿主登记的工具、模型与谓词再校验。
 *
 * @author liushuo
 * @date 2026/12/08
 */
public record DagDefinition(List<Node> nodes, List<Edge> edges) implements PlanSpec {

    /** 节点列表缺失或为空时报告的原因。 */
    private static final String NODES_REQUIRED = "DAG 定义的节点列表不能为空";

    /** 依赖边集合缺失时报告的原因。 */
    private static final String EDGES_REQUIRED = "DAG 定义的依赖边集合不能为空";

    /** 节点标识缺失或为空白时报告的原因。 */
    private static final String NODE_ID_BLANK = "DAG 节点标识不能是空白";

    /** 节点标识重复时报告的原因。 */
    private static final String NODE_ID_DUPLICATED = "DAG 节点标识重复：";

    /** 节点类型缺失时报告的原因。 */
    private static final String NODE_TYPE_REQUIRED = "DAG 节点类型不能为空";

    /** 节点引用缺失或为空白时报告的原因。 */
    private static final String NODE_REFERENCE_BLANK = "DAG 节点引用不能是空白：";

    /** 节点输入映射缺失时报告的原因。 */
    private static final String NODE_INPUTS_REQUIRED = "DAG 节点输入映射不能为空：";

    /** 节点输入映射的键或值为空白时报告的原因。 */
    private static final String NODE_INPUT_BLANK = "DAG 节点输入映射的键与值不能是空白：";

    /** 节点输出键缺失或为空白时报告的原因。 */
    private static final String NODE_OUTPUT_BLANK = "DAG 节点输出键不能是空白：";

    /** 只有工具节点可以标记为写节点。 */
    private static final String WRITE_NODE_MUST_BE_TOOL = "只有工具节点可以标记为写节点：";

    /** 节点超时不是正数时报告的原因。 */
    private static final String NODE_TIMEOUT_INVALID = "DAG 节点超时必须为正数：";

    /** 节点重试次数为负数时报告的原因。 */
    private static final String NODE_RETRY_INVALID = "DAG 节点重试次数不能为负数：";

    /** 依赖边的端点缺失或为空白时报告的原因。 */
    private static final String EDGE_ENDPOINT_BLANK = "DAG 依赖边的起点与终点不能是空白";

    /** 依赖边引用了不存在的节点。 */
    private static final String EDGE_NODE_UNKNOWN = "DAG 依赖边引用了不存在的节点：";

    /** 依赖边把节点连向自己。 */
    private static final String EDGE_SELF = "DAG 依赖边不能把节点连向自己：";

    /** 依赖边重复时报告的原因。 */
    private static final String EDGE_DUPLICATED = "DAG 依赖边重复：";

    /** 图里存在环时报告的原因。 */
    private static final String CYCLE = "DAG 存在环";

    /** 输入映射引用了不存在的来源节点。 */
    private static final String INPUT_SOURCE_UNKNOWN = "DAG 节点的输入映射引用了不存在的来源：";

    /** 输入映射引用的节点不是直接前驱。 */
    private static final String INPUT_SOURCE_NOT_DEPENDENCY = "DAG 节点的输入映射引用了非直接前驱：";

    /** 汇总节点的输入映射缺少某个前驱。 */
    private static final String INPUT_MISSING = "DAG 节点的输入映射缺少前驱：";

    /** 表示目标输入的来源键。 */
    private static final String GOAL_SOURCE = "$goal";

    /** 节点类型缺失或为空白时报告的原因。 */
    private static final String NODE_TYPE_BLANK = "DAG 节点类型不能是空白";

    /** 不认识的节点类型。 */
    private static final String NODE_TYPE_UNKNOWN = "不认识的 DAG 节点类型：";

    /** 代码节点明确不支持。 */
    private static final String CODE_UNSUPPORTED = "DAG 不支持代码节点（CODE）";

    /**
     * 校验节点标识唯一、依赖边合法、输入映射覆盖前驱，并确认图里没有环。
     */
    public DagDefinition {
        Objects.requireNonNull(nodes, NODES_REQUIRED);
        Objects.requireNonNull(edges, EDGES_REQUIRED);
        if (nodes.isEmpty()) {
            throw new IllegalArgumentException(NODES_REQUIRED);
        }
        Set<String> ids = checkNodes(nodes);
        checkEdges(edges, ids);
        checkInputs(nodes, edges, ids);
        checkAcyclic(ids, edges);
        nodes = List.copyOf(nodes);
        edges = List.copyOf(edges);
    }

    /**
     * DAG 定义对应的编排模式。
     *
     * @return DAG 模式
     */
    @Override
    public OrchestrationMode mode() {
        return OrchestrationMode.DAG;
    }

    /**
     * 校验节点并返回全部节点标识。
     *
     * @param nodes 节点列表
     * @return 节点标识集合，按声明顺序
     */
    private static Set<String> checkNodes(List<Node> nodes) {
        Set<String> ids = new LinkedHashSet<>();
        for (Node node : nodes) {
            Objects.requireNonNull(node, "DAG 节点不能为空");
            if (!ids.add(node.id())) {
                throw new IllegalArgumentException(NODE_ID_DUPLICATED + node.id());
            }
        }
        return ids;
    }

    /**
     * 校验依赖边的端点存在、不是自环且不重复。
     *
     * @param edges 依赖边
     * @param ids   节点标识
     */
    private static void checkEdges(List<Edge> edges, Set<String> ids) {
        Set<String> seen = new LinkedHashSet<>();
        for (Edge edge : edges) {
            Objects.requireNonNull(edge, "DAG 依赖边不能为空");
            if (!ids.contains(edge.from())) {
                throw new IllegalArgumentException(EDGE_NODE_UNKNOWN + edge.from());
            }
            if (!ids.contains(edge.to())) {
                throw new IllegalArgumentException(EDGE_NODE_UNKNOWN + edge.to());
            }
            if (edge.from().equals(edge.to())) {
                throw new IllegalArgumentException(EDGE_SELF + edge.from());
            }
            String key = edge.from() + "->" + edge.to();
            if (!seen.add(key)) {
                throw new IllegalArgumentException(EDGE_DUPLICATED + key);
            }
        }
    }

    /**
     * 校验每个节点的输入映射：来源存在、来源是直接前驱、前驱都有对应输入。
     *
     * @param nodes 节点列表
     * @param edges 依赖边
     * @param ids   节点标识
     */
    private static void checkInputs(List<Node> nodes, List<Edge> edges, Set<String> ids) {
        Map<String, Set<String>> predecessors = new LinkedHashMap<>();
        for (Edge edge : edges) {
            predecessors.computeIfAbsent(edge.to(), key -> new LinkedHashSet<>()).add(edge.from());
        }
        for (Node node : nodes) {
            Set<String> sources = predecessors.getOrDefault(node.id(), Set.of());
            for (String source : node.inputs().keySet()) {
                if (GOAL_SOURCE.equals(source)) {
                    continue;
                }
                if (!ids.contains(source)) {
                    throw new IllegalArgumentException(INPUT_SOURCE_UNKNOWN + source);
                }
                if (!sources.contains(source)) {
                    throw new IllegalArgumentException(INPUT_SOURCE_NOT_DEPENDENCY + source);
                }
            }
            for (String source : sources) {
                if (!node.inputs().containsKey(source)) {
                    throw new IllegalArgumentException(INPUT_MISSING + source);
                }
            }
        }
    }

    /**
     * 用拓扑排序确认图里没有环。
     *
     * @param ids   节点标识
     * @param edges 依赖边
     */
    private static void checkAcyclic(Set<String> ids, List<Edge> edges) {
        Map<String, Integer> indegree = new LinkedHashMap<>();
        Map<String, List<String>> outgoing = new LinkedHashMap<>();
        for (String id : ids) {
            indegree.put(id, 0);
            outgoing.put(id, new ArrayList<>());
        }
        for (Edge edge : edges) {
            outgoing.get(edge.from()).add(edge.to());
            indegree.merge(edge.to(), 1, Integer::sum);
        }
        Deque<String> ready = new ArrayDeque<>();
        for (Map.Entry<String, Integer> entry : indegree.entrySet()) {
            if (entry.getValue() == 0) {
                ready.add(entry.getKey());
            }
        }
        int visited = 0;
        while (!ready.isEmpty()) {
            String id = ready.remove();
            visited++;
            for (String next : outgoing.get(id)) {
                if (indegree.merge(next, -1, Integer::sum) == 0) {
                    ready.add(next);
                }
            }
        }
        if (visited != ids.size()) {
            throw new IllegalArgumentException(CYCLE);
        }
    }

    /**
     * DAG 里的一个调度节点。
     *
     * @param id         节点标识，在定义里唯一
     * @param type       节点类型
     * @param reference  工具名、模型渠道或谓词名
     * @param inputs     输入映射，来源节点标识或目标输入到输出键
     * @param outputKey  这个节点的输出键
     * @param write      是否写节点，只有工具节点可以为真
     * @param timeout    节点超时，可以为空
     * @param maxRetries 节点重试次数，不能为负
     * @param budget     节点预算，可以为空；仅在内核显式开启节点预算时生效。适用维度按节点类型区分：
     *                   TOOL 适用工具调用与墙钟，MODEL 适用 token 与墙钟，RULE 只适用墙钟，轮次对单步节点不适用；
     *                   不适用维度忽略、不误判耗尽。开启后节点预算只能收紧 Run 剩余预算。
     */
    public record Node(String id, NodeType type, String reference, Map<String, String> inputs, String outputKey,
            boolean write, Duration timeout, int maxRetries, Budget budget) {

        /**
         * 校验节点标识、类型、引用、输入映射、输出键、写标记、超时与重试次数。
         */
        public Node {
            Objects.requireNonNull(id, NODE_ID_BLANK);
            Objects.requireNonNull(type, NODE_TYPE_REQUIRED);
            Objects.requireNonNull(reference, NODE_REFERENCE_BLANK + id);
            Objects.requireNonNull(inputs, NODE_INPUTS_REQUIRED + id);
            Objects.requireNonNull(outputKey, NODE_OUTPUT_BLANK + id);
            if (id.isBlank()) {
                throw new IllegalArgumentException(NODE_ID_BLANK);
            }
            if (reference.isBlank()) {
                throw new IllegalArgumentException(NODE_REFERENCE_BLANK + id);
            }
            if (outputKey.isBlank()) {
                throw new IllegalArgumentException(NODE_OUTPUT_BLANK + id);
            }
            for (Map.Entry<String, String> input : inputs.entrySet()) {
                if (input.getKey() == null || input.getKey().isBlank()
                        || input.getValue() == null || input.getValue().isBlank()) {
                    throw new IllegalArgumentException(NODE_INPUT_BLANK + id);
                }
            }
            if (write && type != NodeType.TOOL) {
                throw new IllegalArgumentException(WRITE_NODE_MUST_BE_TOOL + id);
            }
            if (timeout != null && (timeout.isZero() || timeout.isNegative())) {
                throw new IllegalArgumentException(NODE_TIMEOUT_INVALID + id);
            }
            if (maxRetries < 0) {
                throw new IllegalArgumentException(NODE_RETRY_INVALID + id);
            }
            inputs = Map.copyOf(inputs);
        }
    }

    /**
     * DAG 里的一条依赖边。
     *
     * @param from 起点节点标识
     * @param to   终点节点标识
     */
    public record Edge(String from, String to) {

        /**
         * 校验依赖边的两个端点都不为空白。
         */
        public Edge {
            Objects.requireNonNull(from, EDGE_ENDPOINT_BLANK);
            Objects.requireNonNull(to, EDGE_ENDPOINT_BLANK);
            if (from.isBlank() || to.isBlank()) {
                throw new IllegalArgumentException(EDGE_ENDPOINT_BLANK);
            }
        }
    }

    /**
     * 节点类型：工具、模型或规则。代码节点不在二期范围内。
     *
     * @author liushuo
     * @date 2026/12/08
     */
    public enum NodeType {

        /** 调用一个工具。 */
        TOOL,

        /** 调用一次模型。 */
        MODEL,

        /** 调用宿主注册的命名谓词。 */
        RULE;

        /**
         * 解析配置里的节点类型；代码节点明确拒绝。
         *
         * @param value 配置值
         * @return 节点类型
         * @throws IllegalArgumentException 值缺失、无法识别或是代码节点
         */
        public static NodeType parse(String value) {
            if (value == null || value.isBlank()) {
                throw new IllegalArgumentException(NODE_TYPE_BLANK);
            }
            String normalized = value.strip().toUpperCase(Locale.ROOT);
            return switch (normalized) {
                case "TOOL" -> TOOL;
                case "MODEL" -> MODEL;
                case "RULE" -> RULE;
                case "CODE" -> throw new IllegalArgumentException(CODE_UNSUPPORTED);
                default -> throw new IllegalArgumentException(NODE_TYPE_UNKNOWN + value);
            };
        }
    }
}

package io.github.ggbnffj.holdfast.routing;

import io.github.ggbnffj.holdfast.AgentDefinition;

import java.util.Objects;

/**
 * 配置版本：一个带名字的智能体定义变体，用来按版本选择模型、提示词与工具。
 *
 * 职责说明：
 * 宿主把候选配置登记成版本，路由器在 RouteDecision 里引用版本名。内核按版本取定义、
 * 算配置快照哈希并钉住，所以运行中切换版本不会影响已经受理的运行。
 *
 * 约束说明：
 * 版本名必填且非空白；定义必填，其智能体键必须与引用它的路由决策一致。属于公开面。
 *
 * @param version    版本名，不能为空白
 * @param definition 这一版本的智能体定义，不能为空
 * @author liushuo
 * @date 2026/12/09
 */
public record ConfigVersion(String version, AgentDefinition definition) {

    /** 版本名缺失或为空白时报告的原因。 */
    private static final String VERSION_REQUIRED = "配置版本名不能为空白";

    /** 定义缺失时报告的原因。 */
    private static final String DEFINITION_REQUIRED = "配置版本必须提供智能体定义";

    /**
     * 校验版本名与定义。
     */
    public ConfigVersion {
        Objects.requireNonNull(version, VERSION_REQUIRED);
        Objects.requireNonNull(definition, DEFINITION_REQUIRED);
        if (version.isBlank()) {
            throw new IllegalArgumentException(VERSION_REQUIRED);
        }
    }
}

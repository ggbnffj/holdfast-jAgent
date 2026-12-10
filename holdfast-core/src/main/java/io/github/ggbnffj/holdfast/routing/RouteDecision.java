package io.github.ggbnffj.holdfast.routing;

import java.util.Objects;

/**
 * 路由决策：宿主路由器给出的一次选择结果。
 *
 * 职责说明：
 * 至少给出选中的智能体键；可以再指定一个已注册的配置版本与一次 A/B 分配标识。内核据此选择定义、
 * 钉住配置快照，并把决策写进运行记录与遥测。内核不做二次猜测：没有智能体键就拒绝受理。
 *
 * 约束说明：
 * 智能体键必填且非空白；配置版本、分配标识与说明可空，带了不能是空白。属于公开面。
 *
 * @param agentKey      选中的智能体键，不能为空白
 * @param configVersion 配置版本名，可空
 * @param variant       A/B 分配标识，可空
 * @param reason        决策说明，可空
 * @author liushuo
 * @date 2026/12/09
 */
public record RouteDecision(String agentKey, String configVersion, String variant, String reason) {

    /** 智能体键缺失或为空白时报告的原因。 */
    private static final String AGENT_REQUIRED = "路由决策必须给出智能体键";

    /** 可选项带了却是空白时报告的原因。 */
    private static final String OPTIONAL_BLANK = "配置版本、分配标识与说明不带时传空，带了不能是空白";

    /**
     * 校验智能体键，可选字段为空白时拒绝。
     */
    public RouteDecision {
        Objects.requireNonNull(agentKey, AGENT_REQUIRED);
        if (agentKey.isBlank()) {
            throw new IllegalArgumentException(AGENT_REQUIRED);
        }
        if (configVersion != null && configVersion.isBlank()
                || variant != null && variant.isBlank()
                || reason != null && reason.isBlank()) {
            throw new IllegalArgumentException(OPTIONAL_BLANK);
        }
    }

    /**
     * 只选智能体、不指定配置版本与分配的路由决策。
     *
     * @param agentKey 智能体键
     * @return 路由决策
     */
    public static RouteDecision agent(String agentKey) {
        return new RouteDecision(agentKey, null, null, null);
    }
}

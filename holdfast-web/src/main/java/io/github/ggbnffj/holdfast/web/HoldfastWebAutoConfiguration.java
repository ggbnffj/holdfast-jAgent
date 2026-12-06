package io.github.ggbnffj.holdfast.web;

import io.github.ggbnffj.holdfast.AgentClient;
import io.github.ggbnffj.holdfast.web.internal.AgentEndpoints;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.condition.ConditionalOnWebApplication;
import org.springframework.context.annotation.Bean;

import java.security.Principal;

/**
 * holdfast-web 的自动装配：打开 holdfast.web.enabled 后注册内置 REST 端点。
 *
 * 职责说明：
 * 只在 Servlet Web 应用里生效。注册调用者解析扩展点与端点控制器；默认解析请求主体的 principal，
 * 宿主提供自己的 CallerResolver 时退让。关闭开关时不注册任何端点。基础路径由 holdfast.web.base-path
 * 配置，默认 /agent。
 *
 * 约束说明：
 * 端点只经门面进入内核，不含执行逻辑。鉴权由宿主自己的安全框架在握手时完成，本制品不感知令牌。
 *
 * @author liushuo
 * @date 2026/12/06
 */
@AutoConfiguration
@ConditionalOnWebApplication(type = ConditionalOnWebApplication.Type.SERVLET)
@ConditionalOnProperty(prefix = "holdfast.web", name = "enabled", havingValue = "true")
public class HoldfastWebAutoConfiguration {

    /**
     * 默认的调用者解析：取 Servlet 请求主体 principal 的名称，没有主体时返回空。
     *
     * @return 调用者解析
     */
    @Bean
    @ConditionalOnMissingBean(CallerResolver.class)
    public CallerResolver holdfastCallerResolver() {
        return request -> {
            Principal principal = request.getUserPrincipal();
            return principal == null ? null : principal.getName();
        };
    }

    /**
     * 内置端点控制器；宿主提供同类型 Bean 时退让。
     *
     * @param client  内核门面
     * @param callers 调用者解析
     * @return 端点控制器
     */
    @Bean
    @ConditionalOnMissingBean(AgentEndpoints.class)
    public AgentEndpoints holdfastAgentEndpoints(AgentClient client, CallerResolver callers) {
        return new AgentEndpoints(client, callers);
    }
}

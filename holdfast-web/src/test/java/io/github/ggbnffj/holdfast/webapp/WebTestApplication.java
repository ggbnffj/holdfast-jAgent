package io.github.ggbnffj.holdfast.webapp;

import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.cloud.gateway.config.GatewayAutoConfiguration;
import org.springframework.cloud.gateway.config.GatewayClassPathWarningAutoConfiguration;

/**
 * 内置端点的测试宿主：只启用自动配置与 Servlet 容器，不扫描 holdfast-web 的包。
 *
 * 测试接缝说明：
 * 放在 web 制品的包之外，避免组件扫描绕开自动装配条件，让默认关闭与基础路径的用例真正走自动配置。
 * 测试类路径上还有 Spring Cloud Gateway 供端到端用例使用，这个宿主是 Servlet 应用，所以关掉网关的自动配置，
 * 避免网关因为类路径上同时存在 Spring MVC 而拒绝启动。
 *
 * @author liushuo
 * @date 2026/12/06
 */
@SpringBootApplication(exclude = {GatewayClassPathWarningAutoConfiguration.class, GatewayAutoConfiguration.class})
public class WebTestApplication {
}

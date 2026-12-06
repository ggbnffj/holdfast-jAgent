package io.github.ggbnffj.holdfast.webapp;

import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * 内置端点的测试宿主：只启用自动配置与 Servlet 容器，不扫描 holdfast-web 的包。
 *
 * 测试接缝说明：
 * 放在 web 制品的包之外，避免组件扫描绕开自动装配条件，让默认关闭与基础路径的用例真正走自动配置。
 *
 * @author liushuo
 * @date 2026/12/06
 */
@SpringBootApplication
public class WebTestApplication {
}

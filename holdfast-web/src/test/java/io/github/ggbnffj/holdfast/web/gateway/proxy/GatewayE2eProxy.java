package io.github.ggbnffj.holdfast.web.gateway.proxy;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.cloud.gateway.route.RouteLocator;
import org.springframework.cloud.gateway.route.builder.RouteLocatorBuilder;
import org.springframework.context.annotation.Bean;

/**
 * 反向代理端到端测试的网关宿主：一个真实的 Spring Cloud Gateway，只做最基础的路径转发。
 *
 * 测试接缝说明：不配置重试过滤器，转发目标由 holdfast.e2e.backend 指定；其余行为都取网关默认值，
 * 这样测试验证的是「真实反向代理」而不是我们自己写的转发代码。
 *
 * @author liushuo
 * @date 2026/12/07
 */
@SpringBootApplication
public class GatewayE2eProxy {

    /**
     * 把 /holdfast/ 开头的请求原样转发给后端。
     *
     * @param builder 路由构建器
     * @param backend 后端基础地址
     * @return 路由
     */
    @Bean
    public RouteLocator holdfastRoutes(RouteLocatorBuilder builder,
            @Value("${holdfast.e2e.backend}") String backend) {
        return builder.routes()
                .route("holdfast", route -> route.path("/holdfast/**").uri(backend))
                .build();
    }
}

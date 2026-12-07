package io.github.ggbnffj.holdfast.samples.musegateway;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.cloud.gateway.route.RouteLocator;
import org.springframework.cloud.gateway.route.builder.RouteLocatorBuilder;
import org.springframework.context.annotation.Bean;

/**
 * 样板宿主前面的真实 Spring Cloud Gateway：把 /muse/ 开头的请求剥掉一级路径后转发给宿主。
 *
 * 测试接缝说明：只做最基础的 StripPrefix 转发，不加重试过滤器，其余行为取网关默认值。
 *
 * @author liushuo
 * @date 2026/12/07
 */
@SpringBootApplication
public class MuseGatewayApplication {

    /**
     * 转发路由：/muse/holdfast/... 到宿主的 /holdfast/...。
     *
     * @param builder 路由构建器
     * @param backend 宿主基础地址
     * @return 路由
     */
    @Bean
    public RouteLocator museRoutes(RouteLocatorBuilder builder,
            @Value("${muse.gateway.backend}") String backend) {
        return builder.routes()
                .route("muse-host", route -> route.path("/muse/**")
                        .filters(filters -> filters.stripPrefix(1))
                        .uri(backend))
                .build();
    }
}

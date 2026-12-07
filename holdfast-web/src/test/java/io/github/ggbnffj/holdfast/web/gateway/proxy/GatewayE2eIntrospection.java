package io.github.ggbnffj.holdfast.web.gateway.proxy;

import org.springframework.cloud.gateway.route.RouteLocator;
import org.springframework.core.env.Environment;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

import java.time.Duration;
import java.util.List;
import java.util.Map;

/**
 * 网关自省端点：把实际生效的路由过滤器与空闲超时暴露给端到端测试，作为部署约定的检查点。
 *
 * 测试接缝说明：只在测试宿主里存在，路径以 /holdfast-e2e/ 开头，与业务转发路径区分开，
 * 网关把它当普通本地接口处理。
 *
 * @author liushuo
 * @date 2026/12/07
 */
@RestController
public class GatewayE2eIntrospection {

    /** 路由表。 */
    private final RouteLocator routes;

    /** 网关环境。 */
    private final Environment environment;

    /**
     * 用路由表与环境构造。
     *
     * @param routes      路由表
     * @param environment 环境
     */
    public GatewayE2eIntrospection(RouteLocator routes, Environment environment) {
        this.routes = routes;
        this.environment = environment;
    }

    /**
     * 返回实际生效的路由过滤器类名与空闲超时。
     *
     * @return 自省结果
     */
    @GetMapping("/holdfast-e2e/routes")
    public Map<String, Object> routes() {
        List<String> filters = routes.getRoutes()
                .flatMap(route -> reactor.core.publisher.Flux.fromIterable(route.getFilters()))
                .map(filter -> filter.getClass().getSimpleName())
                .collectList().block(Duration.ofSeconds(5L));
        Duration idle = environment.getProperty("spring.cloud.gateway.httpclient.response-timeout",
                Duration.class);
        return Map.of("filters", filters == null ? List.of() : filters,
                "idleTimeoutMillis", idle == null ? -1L : idle.toMillis());
    }
}

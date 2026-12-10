package io.github.ggbnffj.holdfast.web;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.ggbnffj.holdfast.AgentClient;
import io.github.ggbnffj.holdfast.OperationsClient;
import io.github.ggbnffj.holdfast.TelemetryEmitter;
import io.github.ggbnffj.holdfast.port.EventBroadcast;
import io.github.ggbnffj.holdfast.web.internal.AgentEndpoints;
import io.github.ggbnffj.holdfast.web.internal.OperationsEndpoints;
import io.github.ggbnffj.holdfast.web.internal.SseStreams;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.condition.ConditionalOnWebApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.core.env.Environment;

import java.security.Principal;
import java.time.Duration;

/**
 * holdfast-web 的自动装配：打开 holdfast.web.enabled 后注册内置 REST 与 SSE 端点。
 *
 * 职责说明：
 * 只在 Servlet Web 应用里生效。注册调用者解析扩展点、端点控制器与 SSE 连接入口；默认解析请求主体的 principal，
 * 宿主提供自己的 CallerResolver 时退让。关闭开关时不注册任何端点。基础路径由 holdfast.web.base-path 配置，
 * 默认 /agent；SSE 的轮询兜底间隔由 holdfast.events.poll-interval 配置，默认 1 秒。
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
     * SSE 连接入口：共享一个小的轮询调度器，按配置的间隔兜底补发条目；宿主提供同类型 Bean 时退让。
     *
     * @param mappers     JSON 编码器，没有时用默认配置
     * @param environment 环境，用来读轮询间隔
     * @param telemetry   遥测发射器
     * @param broadcasts  可选的跨实例事件广播
     * @return SSE 连接入口
     */
    @Bean(destroyMethod = "close")
    @ConditionalOnMissingBean(SseStreams.class)
    public SseStreams holdfastSseStreams(ObjectProvider<ObjectMapper> mappers, Environment environment,
            ObjectProvider<TelemetryEmitter> telemetry, ObjectProvider<EventBroadcast> broadcasts) {
        ObjectMapper mapper = mappers.getIfAvailable(ObjectMapper::new);
        Duration pollInterval = environment.getProperty("holdfast.events.poll-interval", Duration.class,
                Duration.ofSeconds(1));
        return new SseStreams(mapper, pollInterval, telemetry.getIfAvailable(() -> TelemetryEmitter.NONE),
                broadcasts.getIfAvailable());
    }

    /**
     * 内置端点控制器；宿主提供同类型 Bean 时退让。
     *
     * @param client  内核门面
     * @param callers 调用者解析
     * @param streams SSE 连接入口
     * @return 端点控制器
     */
    @Bean
    @ConditionalOnMissingBean(AgentEndpoints.class)
    public AgentEndpoints holdfastAgentEndpoints(AgentClient client, CallerResolver callers, SseStreams streams) {
        return new AgentEndpoints(client, callers, streams);
    }

    /**
     * 二期内置端点控制器；宿主提供同类型 Bean 时退让。管理类操作门面缺失时端点拒绝服务，
     * 不影响一期端点的注册。
     *
     * @param client     内核门面
     * @param operations 管理类操作门面，可能缺失
     * @param callers    调用者解析
     * @return 二期端点控制器
     */
    @Bean
    @ConditionalOnMissingBean(OperationsEndpoints.class)
    public OperationsEndpoints holdfastOperationsEndpoints(AgentClient client,
            ObjectProvider<OperationsClient> operations, CallerResolver callers) {
        return new OperationsEndpoints(client, operations.getIfAvailable(), callers);
    }
}

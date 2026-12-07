package io.github.ggbnffj.holdfast.web.gateway.backend;

import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.Budget;
import io.github.ggbnffj.holdfast.internal.port.InMemoryExecutionStore;
import io.github.ggbnffj.holdfast.internal.port.SystemClock;
import io.github.ggbnffj.holdfast.internal.runtime.Kernel;
import io.github.ggbnffj.holdfast.internal.runtime.ThreadMode;
import io.github.ggbnffj.holdfast.web.CallerResolver;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;

import java.time.Duration;

/**
 * 反向代理端到端测试的后端宿主：真实内核、真实 Web 层与可编排的假模型。
 *
 * 测试接缝说明：数据只放在内存执行存储里，模型由测试控制分段放行，调用者从网关注入的请求头解析。
 * 线程模式跟随系统属性 holdfast.test.executor-mode，CI 据此在平台线程与虚拟线程之间切换。
 *
 * @author liushuo
 * @date 2026/12/07
 */
@SpringBootApplication
public class GatewayE2eBackend {

    /** 智能体键。 */
    public static final String AGENT = "assistant";

    /** 模型渠道键。 */
    public static final String CHANNEL = "default";

    /** 调用者身份请求头，网关照原样透传。 */
    public static final String CALLER_HEADER = "X-Caller";

    /** 首字超时；网关的空闲超时必须大于它并留出余量。 */
    public static final Duration MODEL_FIRST_TOKEN_TIMEOUT = Duration.ofSeconds(5L);

    /** 模型空闲超时；网关的空闲超时必须大于它并留出余量。 */
    public static final Duration MODEL_IDLE_TIMEOUT = Duration.ofSeconds(10L);

    /** 网关空闲超时相对首字超时至少要留的余量。 */
    public static final Duration GATEWAY_TIMEOUT_MARGIN = Duration.ofSeconds(10L);

    /**
     * 端到端用的假模型。
     *
     * @return 假模型
     */
    @Bean
    public E2eFakeModel e2eFakeModel() {
        return new E2eFakeModel();
    }

    /**
     * 从网关注入的请求头解析调用者，验证身份透传。
     *
     * @return 调用者解析
     */
    @Bean
    public CallerResolver gatewayCallerResolver() {
        return request -> request.getHeader(CALLER_HEADER);
    }

    /**
     * 真实内核：内存存储、系统时钟、按系统属性选择的线程模式。
     *
     * @param model 假模型
     * @return 内核
     */
    @Bean(destroyMethod = "shutdown")
    public Kernel gatewayAgentClient(E2eFakeModel model) {
        ThreadMode mode = "virtual".equalsIgnoreCase(System.getProperty("holdfast.test.executor-mode", "platform"))
                ? ThreadMode.VIRTUAL : ThreadMode.PLATFORM;
        AgentDefinition definition = AgentDefinition.builder()
                .key(AGENT)
                .systemPrompt("你是助理。")
                .modelChannel(CHANNEL)
                .budget(new Budget(4, 4, 4000L, Duration.ofMinutes(1L)))
                .build();
        return Kernel.builder()
                .executionStore(new InMemoryExecutionStore(new SystemClock()))
                .maxConcurrentRuns(4)
                .scanInterval(Duration.ZERO)
                .leaseRenewInterval(Duration.ZERO)
                .progressPersistInterval(Duration.ZERO)
                .modelFirstTokenTimeout(MODEL_FIRST_TOKEN_TIMEOUT)
                .modelIdleTimeout(MODEL_IDLE_TIMEOUT)
                .executorMode(mode)
                .model(CHANNEL, model)
                .agent(definition)
                .build();
    }
}

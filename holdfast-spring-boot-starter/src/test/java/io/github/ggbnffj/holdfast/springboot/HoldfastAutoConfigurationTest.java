package io.github.ggbnffj.holdfast.springboot;

import io.github.ggbnffj.holdfast.AgentClient;
import io.github.ggbnffj.holdfast.AgentEvent;
import io.github.ggbnffj.holdfast.AgentSession;
import io.github.ggbnffj.holdfast.RunHandle;
import io.github.ggbnffj.holdfast.RunSpec;
import io.github.ggbnffj.holdfast.SessionSpec;
import io.github.ggbnffj.holdfast.TelemetryEvent;
import io.github.ggbnffj.holdfast.TelemetryListener;
import io.github.ggbnffj.holdfast.internal.port.InMemoryExecutionStore;
import io.github.ggbnffj.holdfast.internal.port.SystemClock;
import io.github.ggbnffj.holdfast.internal.runtime.TelemetryDispatcher;
import io.github.ggbnffj.holdfast.metrics.MicrometerTelemetry;
import io.github.ggbnffj.holdfast.port.ConfigSnapshotHash;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.JsonCodec;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.SessionId;
import io.github.ggbnffj.holdfast.port.SessionRecord;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Flow;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 自动装配的边界契约：配置绑定、JSON 端口、自定义存储、缺存储拒绝启动与虚拟线程的 JDK 约束。
 *
 * 测试接缝说明：
 * 用 ApplicationContextRunner 只跑自动配置；模型地址指向不可达的回环端口，装配阶段不会发起请求。
 * 自定义存储用内存实现，避免在装配测试里依赖数据库。
 *
 * @author liushuo
 * @date 2026/12/06
 */
class HoldfastAutoConfigurationTest {

    private final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(HoldfastAutoConfiguration.class))
            .withUserConfiguration(StoreConfiguration.class);

    @Test
    void shouldBindConfigurationAndExposeAgentClient() {
        runner.withPropertyValues(modelAndAgent()).run(context -> {
            assertThat(context).hasNotFailed();
            assertThat(context).hasSingleBean(AgentClient.class);
            assertThat(context).hasSingleBean(JsonCodec.class);
            HoldfastProperties properties = context.getBean(HoldfastProperties.class);
            assertThat(properties.models().get("default").maxConcurrentCalls()).isEqualTo(7);
            assertThat(properties.models().get("default").contextWindow()).isEqualTo(1024);
            assertThat(properties.models().get("default").endpoints()).hasSize(1);
            assertThat(properties.executor().maxConcurrentRuns()).isEqualTo(3);
            assertThat(properties.agents().get("assistant").budget().maxTurns()).isEqualTo(3);
            assertThat(properties.agents().get("assistant").systemPrompt()).isEqualTo("你是助理。");
        });
    }

    @Test
    void shouldBackOffWhenTheHostProvidesItsOwnAgentClient() {
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(HoldfastAutoConfiguration.class))
                .withBean(AgentClient.class, NoopAgentClient::new)
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).hasSingleBean(AgentClient.class);
                    assertThat(context).doesNotHaveBean(ExecutionStore.class);
                });
    }

    @Test
    void shouldCreateTelemetryDispatcherByDefault() {
        runner.withPropertyValues(modelAndAgent()).run(context -> {
            assertThat(context).hasNotFailed();
            assertThat(context).hasSingleBean(TelemetryDispatcher.class);
        });
    }

    @Test
    void shouldNotCreateTelemetryDispatcherWhenDisabled() {
        runner.withPropertyValues(modelAndAgent())
                .withPropertyValues("holdfast.telemetry.enabled=false")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).doesNotHaveBean(TelemetryDispatcher.class);
                });
    }

    @Test
    void shouldDeliverTelemetryToAHostListener() {
        List<TelemetryEvent> events = new CopyOnWriteArrayList<>();
        CountDownLatch seen = new CountDownLatch(1);
        runner.withPropertyValues(modelAndAgent())
                .withBean(TelemetryListener.class, () -> event -> {
                    events.add(event);
                    seen.countDown();
                })
                .run(context -> {
                    TelemetryDispatcher dispatcher = context.getBean(TelemetryDispatcher.class);
                    dispatcher.emit(new TelemetryEvent.RunQueued(new RunId("r1"),
                            new ConfigSnapshotHash("hash-1")));

                    assertThat(seen.await(5L, TimeUnit.SECONDS)).isTrue();
                    assertThat(events).hasSize(1);
                });
    }

    @Test
    void shouldExposeMicrometerTelemetryWhenAMeterRegistryIsPresent() {
        runner.withPropertyValues(modelAndAgent())
                .withBean(SimpleMeterRegistry.class, SimpleMeterRegistry::new)
                .run(context -> assertThat(context.getBean("holdfastMicrometerTelemetry"))
                        .isInstanceOf(MicrometerTelemetry.class));
    }

    @Test
    void shouldRefuseToStartWithoutAStorageAdapter() {
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(HoldfastAutoConfiguration.class))
                .withPropertyValues(modelAndAgent())
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure())
                            .hasStackTraceContaining("holdfast-store-jdbc")
                            .hasStackTraceContaining("spring.datasource.url");
                });
    }

    @Test
    void shouldRefuseToStartWithoutModels() {
        runner.withPropertyValues(
                        "holdfast.agents.assistant.model=default",
                        "holdfast.agents.assistant.budget.max-turns=3",
                        "holdfast.agents.assistant.budget.max-tokens=1000")
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure()).hasStackTraceContaining("holdfast.models");
                });
    }

    @Test
    void shouldRefuseToStartWithoutAgents() {
        runner.withPropertyValues(
                        "holdfast.models.default.base-url=http://127.0.0.1:1/v1",
                        "holdfast.models.default.model=fake-model")
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure()).hasStackTraceContaining("holdfast.agents");
                });
    }

    @Test
    void virtualThreadsShouldFollowTheRunningJdk() {
        runner.withPropertyValues(modelAndAgent())
                .withPropertyValues("holdfast.executor.mode=virtual")
                .run(context -> {
                    if (Runtime.version().feature() < 21) {
                        assertThat(context).hasFailed();
                        assertThat(context.getStartupFailure())
                                .hasStackTraceContaining("虚拟线程模式需要 JDK 21");
                    } else {
                        assertThat(context).hasNotFailed();
                        assertThat(context).hasSingleBean(AgentClient.class);
                    }
                });
    }

    private static String[] modelAndAgent() {
        return new String[] {
                "holdfast.models.default.provider=openai-compatible",
                "holdfast.models.default.base-url=http://127.0.0.1:1/v1",
                "holdfast.models.default.model=fake-model",
                "holdfast.models.default.max-concurrent-calls=7",
                "holdfast.models.default.context-window=1024",
                "holdfast.models.default.endpoints[0]=http://127.0.0.1:1/v1",
                "holdfast.executor.max-concurrent-runs=3",
                "holdfast.agents.assistant.system-prompt=你是助理。",
                "holdfast.agents.assistant.model=default",
                "holdfast.agents.assistant.mode=react",
                "holdfast.agents.assistant.budget.max-turns=3",
                "holdfast.agents.assistant.budget.max-tool-calls=2",
                "holdfast.agents.assistant.budget.max-tokens=1000",
                "holdfast.agents.assistant.budget.max-wall-clock=2m"
        };
    }

    /**
     * 一个不执行任何操作的宿主门面，用来验证自动装配退让。
     */
    static final class NoopAgentClient implements AgentClient {

        /**
         * 不支持打开会话。
         *
         * @param spec 会话规格
         * @return 不会返回
         */
        @Override
        public AgentSession open(SessionSpec spec) {
            throw new UnsupportedOperationException("测试替身");
        }

        /**
         * 不支持一次性运行。
         *
         * @param spec 运行规格
         * @return 不会返回
         */
        @Override
        public RunHandle start(RunSpec spec) {
            throw new UnsupportedOperationException("测试替身");
        }

        /**
         * 不支持查看会话。
         *
         * @param sessionId 会话标识
         * @return 不会返回
         */
        @Override
        public SessionRecord session(SessionId sessionId) {
            throw new UnsupportedOperationException("测试替身");
        }

        /**
         * 不支持查看运行。
         *
         * @param runId 运行标识
         * @return 不会返回
         */
        @Override
        public RunRecord run(RunId runId) {
            throw new UnsupportedOperationException("测试替身");
        }

        /**
         * 不支持取消运行。
         *
         * @param runId  运行标识
         * @param reason 取消原因
         * @return 不会返回
         */
        @Override
        public RunStatus cancel(RunId runId, String reason) {
            throw new UnsupportedOperationException("测试替身");
        }

        /**
         * 不支持订阅事件。
         *
         * @param runId 运行标识
         * @return 不会返回
         */
        @Override
        public Flow.Publisher<AgentEvent> events(RunId runId) {
            throw new UnsupportedOperationException("测试替身");
        }
    }

    /**
     * 提供一个内存执行存储，避免装配测试依赖数据库。
     */
    @Configuration(proxyBeanMethods = false)
    static class StoreConfiguration {

        /**
         * 内存执行存储。
         *
         * @return 执行存储
         */
        @Bean
        ExecutionStore executionStore() {
            return new InMemoryExecutionStore(new SystemClock());
        }
    }
}

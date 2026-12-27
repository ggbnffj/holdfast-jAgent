package io.github.ggbnffj.holdfast.springboot;

import io.github.ggbnffj.holdfast.AdmissionRejectedException;
import io.github.ggbnffj.holdfast.AgentClient;
import io.github.ggbnffj.holdfast.AgentEvent;
import io.github.ggbnffj.holdfast.AgentSession;
import io.github.ggbnffj.holdfast.AgentTool;
import io.github.ggbnffj.holdfast.OperationsClient;
import io.github.ggbnffj.holdfast.RunHandle;
import io.github.ggbnffj.holdfast.RunSpec;
import io.github.ggbnffj.holdfast.SessionSpec;
import io.github.ggbnffj.holdfast.TaskClient;
import io.github.ggbnffj.holdfast.TelemetryEvent;
import io.github.ggbnffj.holdfast.TelemetryListener;
import io.github.ggbnffj.holdfast.TelemetrySink;
import io.github.ggbnffj.holdfast.ToolContext;
import io.github.ggbnffj.holdfast.internal.governance.ToolCatalog;
import io.github.ggbnffj.holdfast.internal.governance.ToolExecutor;
import io.github.ggbnffj.holdfast.internal.governance.ToolInvocation;
import io.github.ggbnffj.holdfast.internal.port.InMemoryExecutionStore;
import io.github.ggbnffj.holdfast.internal.port.InMemoryQuotaStore;
import io.github.ggbnffj.holdfast.internal.port.SystemClock;
import io.github.ggbnffj.holdfast.internal.runtime.TelemetryDispatcher;
import io.github.ggbnffj.holdfast.metrics.MicrometerTelemetry;
import io.github.ggbnffj.holdfast.port.BlobStore;
import io.github.ggbnffj.holdfast.port.ConfigSnapshotHash;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.JsonCodec;
import io.github.ggbnffj.holdfast.port.QuotaStore;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.SessionId;
import io.github.ggbnffj.holdfast.port.SessionRecord;
import com.zaxxer.hikari.HikariDataSource;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import javax.sql.DataSource;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Flow;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;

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
            assertThat(context).hasSingleBean(TaskClient.class);
            assertThat(context).hasSingleBean(OperationsClient.class);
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
    void shouldBindCredentialFailoverAndBackupKeys() {
        runner.withPropertyValues(modelAndAgent())
                .withPropertyValues("holdfast.models.default.api-keys=k2,k3",
                        "holdfast.models.default.credential-failover=true")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    HoldfastProperties.ModelProperties model =
                            context.getBean(HoldfastProperties.class).models().get("default");
                    assertThat(model.apiKeys()).containsExactly("k2", "k3");
                    assertThat(model.credentialFailover()).isTrue();
                    assertThat(model.endpoints()).as("规范构造仍冻结端点列表").isNotNull();
                });
    }

    @Test
    void shouldLeaveCredentialFailoverOffAndBackupKeysEmptyByDefault() {
        runner.withPropertyValues(modelAndAgent()).run(context -> {
            assertThat(context).hasNotFailed();
            HoldfastProperties.ModelProperties model =
                    context.getBean(HoldfastProperties.class).models().get("default");
            assertThat(model.credentialFailover()).as("未配置时为空，装配按关闭处理").isNull();
            assertThat(model.apiKeys()).isEmpty();
        });
    }

    @Test
    void shouldEnableBlobStoreByDefaultAndKeepSinkAndQuotaOff() {
        runner.withPropertyValues(modelAndAgent()).run(context -> {
            assertThat(context).hasNotFailed();
            assertThat(context).hasSingleBean(BlobStore.class);
            assertThat(context).doesNotHaveBean(TelemetrySink.class);
            assertThat(context).doesNotHaveBean(io.github.ggbnffj.holdfast.port.QuotaStore.class);
            assertThat(context).doesNotHaveBean(io.github.ggbnffj.holdfast.port.EventBroadcast.class);
        });
    }

    @Test
    void shouldSpill300KbToolResultWithTheDefaultBlobSettings() {
        runner.withPropertyValues(modelAndAgent()).run(context -> {
            BlobStore blobs = context.getBean(BlobStore.class);
            assertThat(blobs.maxBytes()).isGreaterThan(300 * 1024);
            String full = "x".repeat(300 * 1024);
            ToolCatalog catalog = new ToolCatalog(context.getBean(JsonCodec.class), new ToolExecutor(2),
                    Duration.ofSeconds(5), 256 * 1024, (toolContext, spec, arguments) -> true, blobs,
                    256 * 1024);
            catalog.register(new BigTool(full));
            ToolContext toolContext = new ToolContext("alice", "assistant", new RunId("r1"), "c1");

            ToolInvocation invocation = catalog.execute(catalog.prepare(toolContext, "big", "{}",
                    Set.of("big"), false));

            assertThat(invocation.blobRef()).isNotNull();
            assertThat(invocation.truncated()).isTrue();
            String hash = BlobStore.hashOf(invocation.blobRef()).orElseThrow();
            assertThat(blobs.get(hash)).isPresent();
            assertThat(blobs.get(hash).orElseThrow().content()).isEqualTo(full);
        });
    }

    @Test
    void shouldRejectABlobAboveTheConfiguredMaximum() {
        runner.withPropertyValues(modelAndAgent()).run(context -> {
            BlobStore blobs = context.getBean(BlobStore.class);
            String oversized = "x".repeat(blobs.maxBytes() + 1);

            assertThatThrownBy(() -> blobs.put("text/plain", oversized))
                    .isInstanceOf(IllegalArgumentException.class);
        });
    }

    @Test
    void shouldDegradeTracingToEmptyWhenNoTracerIsPresent() {
        runner.withPropertyValues(modelAndAgent()).run(context -> {
            assertThat(context).hasNotFailed();
            assertThat(context.getBean(io.github.ggbnffj.holdfast.port.TraceContextSource.class).current()
                    .present()).isFalse();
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
    void shouldBackOffWhenTheHostProvidesItsOwnTaskAndOperationsClients() {
        TaskClient tasks = mock(TaskClient.class);
        OperationsClient operations = mock(OperationsClient.class);
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(HoldfastAutoConfiguration.class))
                .withUserConfiguration(StoreConfiguration.class)
                .withBean(TaskClient.class, () -> tasks)
                .withBean(OperationsClient.class, () -> operations)
                .withPropertyValues(modelAndAgent())
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).hasSingleBean(TaskClient.class);
                    assertThat(context).hasSingleBean(OperationsClient.class);
                    assertThat(context.getBean(TaskClient.class)).isSameAs(tasks);
                    assertThat(context.getBean(OperationsClient.class)).isSameAs(operations);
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
    void shouldBindEveryPhaseOneConfigKey() {
        runner.withPropertyValues(modelAndAgent())
                .withPropertyValues(
                        "holdfast.executor.mode=platform",
                        "holdfast.executor.max-concurrent-runs=7",
                        "holdfast.session.queue-limit=3",
                        "holdfast.session.when-busy=reject",
                        "holdfast.lease.ttl=15s",
                        "holdfast.lease.heartbeat=5s",
                        "holdfast.recovery.enabled=false",
                        "holdfast.recovery.scan-interval=2s",
                        "holdfast.recovery.restart-limit=3",
                        "holdfast.cancel.grace=2s",
                        "holdfast.progress.persist-interval=500ms",
                        "holdfast.model.first-token-timeout=10s",
                        "holdfast.model.idle-timeout=20s",
                        "holdfast.model.total-timeout=30s",
                        "holdfast.tools.timeout=5s",
                        "holdfast.tools.result-max-bytes=1024",
                        "holdfast.store.connection-pool-size=9",
                        "holdfast.store.auto-upgrade=true",
                        "holdfast.events.poll-interval=2s",
                        "holdfast.web.enabled=true",
                        "holdfast.web.base-path=/custom",
                        "holdfast.tables-prefix=custom_",
                        "holdfast.telemetry.enabled=false",
                        "holdfast.agents.assistant.when-busy=steer")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    HoldfastProperties properties = context.getBean(HoldfastProperties.class);
                    assertThat(properties.executor().mode()).isEqualTo("platform");
                    assertThat(properties.executor().maxConcurrentRuns()).isEqualTo(7);
                    assertThat(properties.session().queueLimit()).isEqualTo(3);
                    assertThat(properties.session().whenBusy()).isEqualTo("reject");
                    assertThat(properties.lease().ttl()).isEqualTo(Duration.ofSeconds(15));
                    assertThat(properties.lease().heartbeat()).isEqualTo(Duration.ofSeconds(5));
                    assertThat(properties.recovery().enabled()).isFalse();
                    assertThat(properties.recovery().scanInterval()).isEqualTo(Duration.ofSeconds(2));
                    assertThat(properties.recovery().restartLimit()).isEqualTo(3);
                    assertThat(properties.cancel().grace()).isEqualTo(Duration.ofSeconds(2));
                    assertThat(properties.progress().persistInterval()).isEqualTo(Duration.ofMillis(500));
                    assertThat(properties.model().firstTokenTimeout()).isEqualTo(Duration.ofSeconds(10));
                    assertThat(properties.model().idleTimeout()).isEqualTo(Duration.ofSeconds(20));
                    assertThat(properties.model().totalTimeout()).isEqualTo(Duration.ofSeconds(30));
                    assertThat(properties.tools().timeout()).isEqualTo(Duration.ofSeconds(5));
                    assertThat(properties.tools().resultMaxBytes()).isEqualTo(1024);
                    assertThat(properties.store().connectionPoolSize()).isEqualTo(9);
                    assertThat(properties.store().autoUpgrade()).isTrue();
                    assertThat(properties.events().pollInterval()).isEqualTo(Duration.ofSeconds(2));
                    assertThat(properties.web().enabled()).isTrue();
                    assertThat(properties.web().basePath()).isEqualTo("/custom");
                    assertThat(properties.tablesPrefix()).isEqualTo("custom_");
                    assertThat(properties.telemetry().enabled()).isFalse();
                    assertThat(properties.agents().get("assistant").whenBusy()).isEqualTo("steer");
                });
    }

    @Test
    void shouldBindQuotaTemporaryTtlAndScanInterval() {
        runner.withPropertyValues(modelAndAgent())
                .withBean(QuotaStore.class, InMemoryQuotaStore::new)
                .withPropertyValues("holdfast.quota.enabled=true",
                        "holdfast.quota.period=day",
                        "holdfast.quota.default-runs=1",
                        "holdfast.quota.default-concurrency=1",
                        "holdfast.quota.estimate-tokens=10",
                        "holdfast.quota.temporary-ttl=45s",
                        "holdfast.quota.scan-interval=15s")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    HoldfastProperties properties = context.getBean(HoldfastProperties.class);
                    assertThat(properties.quota().enabled()).isTrue();
                    assertThat(properties.quota().temporaryTtl()).isEqualTo(Duration.ofSeconds(45));
                    assertThat(properties.quota().scanInterval()).isEqualTo(Duration.ofSeconds(15));
                });
    }

    @Test
    void shouldUsePositiveDefaultsWhenQuotaTemporaryTtlAndScanIntervalAreOmitted() {
        runner.withPropertyValues(modelAndAgent())
                .withBean(QuotaStore.class, InMemoryQuotaStore::new)
                .withPropertyValues("holdfast.quota.enabled=true", "holdfast.quota.default-runs=1")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    HoldfastProperties properties = context.getBean(HoldfastProperties.class);
                    assertThat(properties.quota().temporaryTtl()).isNull();
                    assertThat(properties.quota().scanInterval()).isNull();
                });
    }

    @Test
    void shouldRejectNonPositiveQuotaTemporaryTtl() {
        runner.withPropertyValues(modelAndAgent())
                .withBean(QuotaStore.class, InMemoryQuotaStore::new)
                .withPropertyValues("holdfast.quota.enabled=true", "holdfast.quota.temporary-ttl=0s")
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure()).hasStackTraceContaining("临时预占有效期");
                });
    }

    @Test
    void shouldRejectNonPositiveQuotaScanInterval() {
        runner.withPropertyValues(modelAndAgent())
                .withBean(QuotaStore.class, InMemoryQuotaStore::new)
                .withPropertyValues("holdfast.quota.enabled=true", "holdfast.quota.scan-interval=-1s")
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure()).hasStackTraceContaining("扫描间隔");
                });
    }

    @Test
    void safeDefaultsShouldStayOff() {
        runner.withPropertyValues(modelAndAgent()).run(context -> {
            HoldfastProperties properties = context.getBean(HoldfastProperties.class);
            assertThat(properties.executor().mode()).isNull();
            assertThat(properties.store().autoUpgrade()).isNull();
            assertThat(properties.web().enabled()).isNull();
        });
    }

    @Test
    void shouldShutDownGracefullyWhenTheContextCloses() {
        AtomicReference<AgentClient> reference = new AtomicReference<>();
        runner.withPropertyValues(modelAndAgent())
                .run(context -> reference.set(context.getBean(AgentClient.class)));

        assertThatThrownBy(() -> reference.get().open(SessionSpec.of("assistant", "alice")))
                .isInstanceOfSatisfying(AdmissionRejectedException.class, rejected -> assertThat(rejected.reason())
                        .isEqualTo(AdmissionRejectedException.Reason.SHUTTING_DOWN));
    }

    @Test
    void shouldBuildItsOwnPoolWhenTheHostHasNoDataSource() {
        String mysql = System.getProperty("holdfast.test.mysql.url", "");
        Assumptions.assumeTrue(!mysql.isBlank(), "未配置 holdfast.test.mysql.url，跳过数据库用例");
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(HoldfastAutoConfiguration.class))
                .withPropertyValues(modelAndAgent())
                .withPropertyValues(
                        "spring.datasource.url=" + mysql,
                        "spring.datasource.username="
                                + System.getProperty("holdfast.test.mysql.user", "root"),
                        "spring.datasource.password="
                                + System.getProperty("holdfast.test.mysql.password", ""),
                        "holdfast.store.connection-pool-size=3",
                        "holdfast.tables-prefix=pool_test_",
                        "holdfast.store.auto-upgrade=true")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    DataSource dataSource = context.getBean(DataSource.class);
                    assertThat(dataSource).isInstanceOf(HikariDataSource.class);
                    assertThat(((HikariDataSource) dataSource).getMaximumPoolSize()).isEqualTo(3);
                    assertThat(context).hasSingleBean(ExecutionStore.class);
                });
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
     * 返回固定长文本的工具，用来验证默认大对象配置下的转存。
     */
    static final class BigTool {

        /** 工具返回的正文。 */
        private final String text;

        /**
         * 用固定正文构造。
         *
         * @param text 正文
         */
        BigTool(String text) {
            this.text = text;
        }

        /**
         * 返回固定正文。
         *
         * @return 正文
         */
        @AgentTool(name = "big", description = "返回长文本")
        public String big() {
            return text;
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

package io.github.ggbnffj.holdfast.springboot;

import io.github.ggbnffj.holdfast.AgentClient;
import io.github.ggbnffj.holdfast.AgentTool;
import io.github.ggbnffj.holdfast.RunHandle;
import io.github.ggbnffj.holdfast.RunSpec;
import io.github.ggbnffj.holdfast.ToolParam;
import io.github.ggbnffj.holdfast.approval.ApprovalNotifier;
import io.github.ggbnffj.holdfast.approval.ApprovalPolicy;
import io.github.ggbnffj.holdfast.approval.ApprovalRequest;
import io.github.ggbnffj.holdfast.internal.port.InMemoryExecutionStore;
import io.github.ggbnffj.holdfast.internal.port.SystemClock;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.RunStatus;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 审批扩展点的自动装配：宿主提供 ApprovalPolicy 与 ApprovalNotifier Bean 时自动注入，没有时用默认实现。
 *
 * 测试接缝说明：
 * 用内存执行存储与本地假模型服务，不需要数据库。宿主策略把只读调用也判定为需要确认，
 * 如果自动装配没有注入宿主策略，运行不会挂起；通知计数同时证明宿主的通知 Bean 已经接上。
 *
 * @author liushuo
 * @date 2026/12/08
 */
@Timeout(30)
class ApprovalAutoConfigurationTest {

    private static final String DONE = "data: [DONE]\n\n";
    private static final Duration WAIT = Duration.ofSeconds(10L);
    private static final long POLL_MILLIS = 20L;

    @Test
    void shouldUseTheHostApprovalPolicyAndNotifier() throws Exception {
        try (StarterFakeModelServer server = StarterFakeModelServer.start()) {
            server.enqueue(toolCallSse());
            new ApplicationContextRunner()
                    .withConfiguration(AutoConfigurations.of(HoldfastAutoConfiguration.class))
                    .withUserConfiguration(ApprovalHost.class)
                    .withPropertyValues(
                            "holdfast.models.default.provider=openai-compatible",
                            "holdfast.models.default.base-url=" + server.baseUri(),
                            "holdfast.models.default.api-key=test-key",
                            "holdfast.models.default.model=fake-model",
                            "holdfast.agents.assistant.system-prompt=你是助手。",
                            "holdfast.agents.assistant.model=default",
                            "holdfast.agents.assistant.mode=react",
                            "holdfast.agents.assistant.tools=echo",
                            "holdfast.agents.assistant.budget.max-turns=4",
                            "holdfast.agents.assistant.budget.max-tool-calls=2",
                            "holdfast.agents.assistant.budget.max-tokens=1000",
                            "holdfast.agents.assistant.budget.max-wall-clock=2m",
                            "holdfast.executor.mode=platform",
                            "holdfast.telemetry.enabled=false")
                    .run(context -> {
                        assertThat(context).hasNotFailed();
                        AgentClient client = context.getBean(AgentClient.class);
                        ExecutionStore store = context.getBean(ExecutionStore.class);
                        RecordingNotifier notifier = context.getBean(RecordingNotifier.class);
                        RunHandle handle = client.start(RunSpec.builder().agent("assistant").caller("alice")
                                .input("执行只读调用").build());

                        assertThat(awaitStatus(store, handle, RunStatus.WAITING)).as("宿主策略要求只读也确认").isTrue();
                        assertThat(notifier.requested.get()).isEqualTo(1);
                        assertThat(((EchoTool) context.getBean("echoTool")).calls()).isZero();
                        client.cancel(handle.runId(), "测试收尾");
                    });
        }
    }

    private static boolean awaitStatus(ExecutionStore store, RunHandle handle, RunStatus expected)
            throws InterruptedException {
        long deadline = System.nanoTime() + WAIT.toNanos();
        while (System.nanoTime() < deadline) {
            RunRecord record = store.run(handle.runId()).orElse(null);
            if (record != null && record.status() == expected) {
                return true;
            }
            Thread.sleep(POLL_MILLIS);
        }
        return false;
    }

    private static String toolCallSse() {
        String encoded = "{\"text\":\"你好\"}".replace("\\", "\\\\").replace("\"", "\\\"");
        String call = "{\"index\":0,\"id\":\"c1\",\"type\":\"function\",\"function\":"
                + "{\"name\":\"echo\",\"arguments\":\"" + encoded + "\"}}";
        return data("{\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[" + call
                + "]},\"finish_reason\":null}]}")
                + data("{\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"tool_calls\"}]}")
                + data("{\"choices\":[],\"usage\":{\"prompt_tokens\":5,\"completion_tokens\":2}}")
                + DONE;
    }

    private static String data(String json) {
        return "data: " + json + "\n\n";
    }

    /**
     * 宿主配置：内存存储、总是要求确认的审批策略、记录调用的通知与一个只读工具。
     */
    @Configuration(proxyBeanMethods = false)
    static class ApprovalHost {

        @Bean
        ExecutionStore executionStore() {
            return new InMemoryExecutionStore(new SystemClock());
        }

        @Bean
        ApprovalPolicy approvalPolicy() {
            return new AlwaysRequireApproval();
        }

        @Bean
        RecordingNotifier approvalNotifier() {
            return new RecordingNotifier();
        }

        @Bean
        EchoTool echoTool() {
            return new EchoTool();
        }
    }

    /**
     * 总是要求确认的宿主策略，用来区分默认策略。
     */
    static final class AlwaysRequireApproval implements ApprovalPolicy {

        /**
         * 任何调用都需要确认。
         *
         * @param request 审批请求
         * @return 总是 true
         */
        @Override
        public boolean requiresApproval(ApprovalRequest request) {
            return true;
        }

        /**
         * 非空审批人都可以裁决。
         *
         * @param request     审批请求
         * @param approverRef 审批人标识
         * @return 审批人非空白时为 true
         */
        @Override
        public boolean canDecide(ApprovalRequest request, String approverRef) {
            return approverRef != null && !approverRef.isBlank();
        }

        /**
         * 超时拒绝并继续。
         *
         * @param request 审批请求
         * @return 拒绝并继续
         */
        @Override
        public TimeoutAction onTimeout(ApprovalRequest request) {
            return TimeoutAction.REJECT_AND_CONTINUE;
        }
    }

    /**
     * 记录待确认通知次数的宿主通知。
     */
    static final class RecordingNotifier implements ApprovalNotifier {

        private final AtomicInteger requested = new AtomicInteger();

        /**
         * 记下一次待确认通知。
         *
         * @param request 审批请求
         */
        @Override
        public void requested(ApprovalRequest request) {
            requested.incrementAndGet();
        }
    }

    /**
     * 只读测试工具。
     */
    static final class EchoTool {

        private final List<String> calls = new CopyOnWriteArrayList<>();

        /**
         * 回显输入并记录被调用。
         *
         * @param text 输入文本
         * @return 回显结果
         */
        @AgentTool(name = "echo", description = "回显输入")
        public String echo(@ToolParam("文本") String text) {
            calls.add(text);
            return "echo:" + text;
        }

        int calls() {
            return calls.size();
        }
    }
}

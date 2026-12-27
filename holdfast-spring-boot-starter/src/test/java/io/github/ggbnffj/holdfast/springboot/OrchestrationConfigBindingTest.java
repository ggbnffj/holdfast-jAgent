package io.github.ggbnffj.holdfast.springboot;

import io.github.ggbnffj.holdfast.AgentClient;
import io.github.ggbnffj.holdfast.AgentSession;
import io.github.ggbnffj.holdfast.Message;
import io.github.ggbnffj.holdfast.RunOutcome;
import io.github.ggbnffj.holdfast.SessionSpec;
import io.github.ggbnffj.holdfast.internal.port.InMemoryExecutionStore;
import io.github.ggbnffj.holdfast.internal.port.SystemClock;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.skill.SkillTools;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 二期编排定义与技能策略的配置绑定：chained/dag 配置可翻译，技能来源与策略按配置生效，非法配置在启动时失败。
 *
 * 测试接缝说明：
 * 用 ApplicationContextRunner 只跑自动配置，存储用内存实现，模型侧用本机假服务。合法配置断言绑定后的阶段、
 * 节点与依赖边，或断言技能目录与加载后的提示词；非法配置断言上下文启动失败，不进入运行。
 *
 * @author liushuo
 * @date 2026/12/08
 */
@Timeout(30)
class OrchestrationConfigBindingTest {

    /** 事件流结束帧。 */
    private static final String DONE = "data: [DONE]\n\n";

    private final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(HoldfastAutoConfiguration.class))
            .withUserConfiguration(StoreConfiguration.class);

    @Test
    void shouldBindChainedStagesAndTranslateThem() {
        runner.withPropertyValues(modelAndAgent())
                .withPropertyValues(
                        "holdfast.agents.assistant.mode=chained",
                        "holdfast.agents.assistant.system-prompt=你是引导员。",
                        "holdfast.agents.assistant.chained.stages[0].name=understand",
                        "holdfast.agents.assistant.chained.stages[0].model=default",
                        "holdfast.agents.assistant.chained.stages[0].system-prompt=先理解需求",
                        "holdfast.agents.assistant.chained.stages[0].gate.instruction=判断能否继续",
                        "holdfast.agents.assistant.chained.stages[0].gate.targets[0]=collect",
                        "holdfast.agents.assistant.chained.stages[0].gate.on-invalid=stay",
                        "holdfast.agents.assistant.chained.stages[0].skippable=true",
                        "holdfast.agents.assistant.chained.stages[1].name=collect",
                        "holdfast.agents.assistant.chained.stages[1].model=default",
                        "holdfast.agents.assistant.chained.stages[1].system-prompt=再收集信息")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    HoldfastProperties properties = context.getBean(HoldfastProperties.class);
                    HoldfastProperties.ChainedProperties chained =
                            properties.agents().get("assistant").chained();
                    assertThat(chained.stages()).hasSize(2);
                    assertThat(chained.stages().get(0).name()).isEqualTo("understand");
                    assertThat(chained.stages().get(0).gate().targets()).containsExactly("collect");
                    assertThat(chained.stages().get(0).skippable()).isTrue();
                    assertThat(chained.stages().get(1).name()).isEqualTo("collect");
                });
    }

    @Test
    void shouldBindDagNodesAndEdgesAndTranslateThem() {
        runner.withPropertyValues(modelAndAgent())
                .withPropertyValues(
                        "holdfast.agents.assistant.mode=dag",
                        "holdfast.agents.assistant.system-prompt=你是流程编排员。",
                        "holdfast.agents.assistant.dag.nodes[0].id=fetch",
                        "holdfast.agents.assistant.dag.nodes[0].type=model",
                        "holdfast.agents.assistant.dag.nodes[0].ref=default",
                        "holdfast.agents.assistant.dag.nodes[0].output-key=draft",
                        "holdfast.agents.assistant.dag.nodes[1].id=summarize",
                        "holdfast.agents.assistant.dag.nodes[1].type=model",
                        "holdfast.agents.assistant.dag.nodes[1].ref=default",
                        "holdfast.agents.assistant.dag.nodes[1].inputs.fetch=draft",
                        "holdfast.agents.assistant.dag.nodes[1].output-key=summary",
                        "holdfast.agents.assistant.dag.edges[0].from=fetch",
                        "holdfast.agents.assistant.dag.edges[0].to=summarize")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    HoldfastProperties properties = context.getBean(HoldfastProperties.class);
                    HoldfastProperties.DagPlanProperties dag = properties.agents().get("assistant").dag();
                    assertThat(dag.nodes()).hasSize(2);
                    assertThat(dag.nodes().get(1).inputs()).containsEntry("fetch", "draft");
                    assertThat(dag.edges()).extracting(HoldfastProperties.EdgeProperties::to)
                            .containsExactly("summarize");
                });
    }

    @Test
    void shouldBindDagNodeBudgetSwitchAndEnforceNodeBudget() throws Exception {
        try (StarterFakeModelServer server = StarterFakeModelServer.start()) {
            server.enqueue(finalSse("完成"));
            runner.withPropertyValues(modelAndAgent(server.baseUri().toString()))
                    .withPropertyValues(dagNodeBudget("5", "holdfast.dag.node-budget-enabled=true"))
                    .run(context -> {
                        assertThat(context).hasNotFailed();
                        HoldfastProperties properties = context.getBean(HoldfastProperties.class);
                        assertThat(properties.dag().nodeBudgetEnabled()).isTrue();
                        HoldfastProperties.NodeProperties node = properties.agents().get("assistant").dag().nodes()
                                .get(0);
                        assertThat(node.budget().maxTokens()).isEqualTo(5L);
                        RunOutcome outcome = run(context);
                        assertThat(outcome.status()).isEqualTo(RunStatus.FAILED);
                        assertThat(outcome.cause()).isEqualTo(io.github.ggbnffj.holdfast.port.FinishCause
                                .BUDGET_EXHAUSTED);
                        assertThat(server.requests()).hasSize(1);
                    });
        }
    }

    @Test
    void shouldKeepNodeBudgetIgnoredWhenTheSwitchIsNotSet() throws Exception {
        try (StarterFakeModelServer server = StarterFakeModelServer.start()) {
            server.enqueue(finalSse("完成"));
            runner.withPropertyValues(modelAndAgent(server.baseUri().toString()))
                    .withPropertyValues(dagNodeBudget("5"))
                    .run(context -> {
                        assertThat(context).hasNotFailed();
                        HoldfastProperties properties = context.getBean(HoldfastProperties.class);
                        assertThat(properties.dag().nodeBudgetEnabled()).isNull();
                        RunOutcome outcome = run(context);
                        assertThat(outcome.status()).as("默认关闭时节点预算字段不生效").isEqualTo(RunStatus.COMPLETED);
                        assertThat(server.requests()).hasSize(1);
                    });
        }
    }

    @Test
    void shouldFailAtStartupWhenNodeBudgetIsNotPositive() {
        runner.withPropertyValues(modelAndAgent())
                .withPropertyValues(dagNodeBudget("0", "holdfast.dag.node-budget-enabled=true"))
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure()).hasStackTraceContaining("预算");
                });
    }

    @Test
    void shouldKeepTheLegacyDagPropertiesConstructorWithNodeBudgetOff() {
        HoldfastProperties.DagProperties legacy = new HoldfastProperties.DagProperties(6);

        assertThat(legacy.parallelism()).isEqualTo(6);
        assertThat(legacy.nodeBudgetEnabled()).as("旧构造不开启节点预算").isNull();
    }

    @Test
    void shouldFailAtStartupWhenChainedStagesAreInvalid() {
        runner.withPropertyValues(modelAndAgent())
                .withPropertyValues(
                        "holdfast.agents.assistant.mode=chained",
                        "holdfast.agents.assistant.chained.stages[0].name=same",
                        "holdfast.agents.assistant.chained.stages[0].model=default",
                        "holdfast.agents.assistant.chained.stages[0].system-prompt=第一阶段",
                        "holdfast.agents.assistant.chained.stages[1].name=same",
                        "holdfast.agents.assistant.chained.stages[1].model=default",
                        "holdfast.agents.assistant.chained.stages[1].system-prompt=第二阶段")
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure()).hasStackTraceContaining("阶段名重复");
                });
    }

    @Test
    void shouldFailAtStartupWhenDagHasACycle() {
        runner.withPropertyValues(modelAndAgent())
                .withPropertyValues(
                        "holdfast.agents.assistant.mode=dag",
                        "holdfast.agents.assistant.dag.nodes[0].id=a",
                        "holdfast.agents.assistant.dag.nodes[0].type=model",
                        "holdfast.agents.assistant.dag.nodes[0].ref=default",
                        "holdfast.agents.assistant.dag.nodes[0].inputs.b=draft",
                        "holdfast.agents.assistant.dag.nodes[0].output-key=draft",
                        "holdfast.agents.assistant.dag.nodes[1].id=b",
                        "holdfast.agents.assistant.dag.nodes[1].type=model",
                        "holdfast.agents.assistant.dag.nodes[1].ref=default",
                        "holdfast.agents.assistant.dag.nodes[1].inputs.a=draft",
                        "holdfast.agents.assistant.dag.nodes[1].output-key=draft",
                        "holdfast.agents.assistant.dag.edges[0].from=a",
                        "holdfast.agents.assistant.dag.edges[0].to=b",
                        "holdfast.agents.assistant.dag.edges[1].from=b",
                        "holdfast.agents.assistant.dag.edges[1].to=a")
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure()).hasStackTraceContaining("存在环");
                });
    }

    @Test
    void shouldFailAtStartupWhenAModeHasNoMatchingDefinition() {
        runner.withPropertyValues(modelAndAgent())
                .withPropertyValues("holdfast.agents.assistant.mode=chained")
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure()).hasStackTraceContaining("必须提供链式定义");
                });
    }

    @Test
    void shouldAdvertiseAndLoadSkillsWhenOnlySourcesAreConfigured(@TempDir Path skills) throws Exception {
        skill(skills, "alpha", "alpha 描述", "alpha-body");
        try (StarterFakeModelServer server = StarterFakeModelServer.start()) {
            server.enqueue(toolCallSse("c1", SkillTools.LOAD, "{\"name\":\"alpha\"}"));
            server.enqueue(finalSse("完成"));
            runner.withPropertyValues(modelAndAgent(server.baseUri().toString()))
                    .withPropertyValues("holdfast.skills.sources=" + skills.toAbsolutePath())
                    .run(context -> {
                        assertThat(context).hasNotFailed();
                        RunOutcome outcome = run(context);
                        assertThat(outcome.status()).isEqualTo(RunStatus.COMPLETED);
                        assertThat(server.requests()).hasSize(2);
                        assertThat(server.requests().get(0).body()).contains("alpha 描述");
                        assertThat(server.requests().get(1).body()).contains("alpha-body");
                    });
        }
    }

    @Test
    void shouldFailAtStartupWhenRequiredSkillsHaveNoSources() {
        runner.withPropertyValues(modelAndAgent())
                .withPropertyValues("holdfast.skills.required=audit-rules")
                .run(context -> {
                    assertThat(context).hasFailed();
                    assertThat(context.getStartupFailure())
                            .hasStackTraceContaining("技能策略引用了没有扫描到的技能");
                });
    }

    @Test
    void shouldLoadAnExplicitOnlySkillOnlyWhenTheToolAsksForIt(@TempDir Path skills) throws Exception {
        skill(skills, "alpha", "alpha 描述", "alpha-body");
        try (StarterFakeModelServer server = StarterFakeModelServer.start()) {
            server.enqueue(toolCallSse("c1", SkillTools.LOAD, "{\"name\":\"alpha\"}"));
            server.enqueue(finalSse("完成"));
            runner.withPropertyValues(modelAndAgent(server.baseUri().toString()))
                    .withPropertyValues(
                            "holdfast.skills.sources=" + skills.toAbsolutePath(),
                            "holdfast.skills.explicit-only=alpha")
                    .run(context -> {
                        assertThat(context).hasNotFailed();
                        RunOutcome outcome = run(context);
                        assertThat(outcome.status()).isEqualTo(RunStatus.COMPLETED);
                        assertThat(server.requests()).hasSize(2);
                        assertThat(server.requests().get(0).body()).doesNotContain("alpha 描述");
                        assertThat(server.requests().get(1).body()).contains("alpha-body");
                    });
        }
    }

    /**
     * 通过门面跑一次最简运行。
     *
     * @param context Spring 上下文
     * @return 运行结果
     * @throws Exception 等待超时或中断
     */
    private static RunOutcome run(org.springframework.context.ApplicationContext context) throws Exception {
        AgentSession session = context.getBean(AgentClient.class).open(SessionSpec.of("assistant", "alice"));
        return session.send(Message.of("开始")).outcome().toCompletableFuture().get(30, TimeUnit.SECONDS);
    }

    /**
     * 写一个技能目录与描述文件。
     *
     * @param root        技能来源根目录
     * @param name        技能名
     * @param description 技能描述
     * @param body        技能正文
     * @throws IOException 写入失败
     */
    private static void skill(Path root, String name, String description, String body) throws IOException {
        Path directory = Files.createDirectories(root.resolve(name));
        Files.writeString(directory.resolve("SKILL.md"),
                "---\nname: " + name + "\ndescription: " + description + "\n---\n" + body,
                StandardCharsets.UTF_8);
    }

    /**
     * 假服务第一次回应一条工具调用。
     *
     * @param callId    调用标识
     * @param toolName  工具名
     * @param arguments 参数 JSON
     * @return 事件流正文
     */
    private static String toolCallSse(String callId, String toolName, String arguments) {
        String encoded = arguments.replace("\\", "\\\\").replace("\"", "\\\"");
        String call = "{\"index\":0,\"id\":\"" + callId + "\",\"type\":\"function\",\"function\":"
                + "{\"name\":\"" + toolName + "\",\"arguments\":\"" + encoded + "\"}}";
        return data("{\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[" + call
                + "]},\"finish_reason\":null}]}")
                + data("{\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"tool_calls\"}]}")
                + data("{\"choices\":[],\"usage\":{\"prompt_tokens\":5,\"completion_tokens\":2}}")
                + DONE;
    }

    /**
     * 假服务回应最终答案。
     *
     * @param text 回答文本
     * @return 事件流正文
     */
    private static String finalSse(String text) {
        return data("{\"choices\":[{\"index\":0,\"delta\":{\"content\":\"" + text + "\"},\"finish_reason\":null}]}")
                + data("{\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}")
                + data("{\"choices\":[],\"usage\":{\"prompt_tokens\":8,\"completion_tokens\":3}}")
                + DONE;
    }

    /**
     * 一条事件流数据帧。
     *
     * @param json 数据正文
     * @return 事件流片段
     */
    private static String data(String json) {
        return "data: " + json + "\n\n";
    }

    private static String[] dagNodeBudget(String maxTokens, String... extra) {
        java.util.List<String> values = new java.util.ArrayList<>();
        values.add("holdfast.agents.assistant.mode=dag");
        values.add("holdfast.agents.assistant.system-prompt=你是流程编排员。");
        values.add("holdfast.agents.assistant.dag.nodes[0].id=only");
        values.add("holdfast.agents.assistant.dag.nodes[0].type=model");
        values.add("holdfast.agents.assistant.dag.nodes[0].ref=default");
        values.add("holdfast.agents.assistant.dag.nodes[0].inputs.goal=text");
        values.add("holdfast.agents.assistant.dag.nodes[0].output-key=out");
        values.add("holdfast.agents.assistant.dag.nodes[0].budget.max-tokens=" + maxTokens);
        values.addAll(java.util.List.of(extra));
        return values.toArray(String[]::new);
    }

    private static String[] modelAndAgent() {
        return modelAndAgent("http://127.0.0.1:1/v1");
    }

    private static String[] modelAndAgent(String baseUrl) {
        return new String[] {
                "holdfast.models.default.provider=openai-compatible",
                "holdfast.models.default.base-url=" + baseUrl,
                "holdfast.models.default.model=fake-model",
                "holdfast.agents.assistant.model=default",
                "holdfast.agents.assistant.budget.max-turns=3",
                "holdfast.agents.assistant.budget.max-tool-calls=2",
                "holdfast.agents.assistant.budget.max-tokens=1000",
                "holdfast.agents.assistant.budget.max-wall-clock=2m"
        };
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

package io.github.ggbnffj.holdfast.internal.governance;

import io.github.ggbnffj.holdfast.AgentTool;
import io.github.ggbnffj.holdfast.ToolContext;
import io.github.ggbnffj.holdfast.ToolOption;
import io.github.ggbnffj.holdfast.ToolParam;
import io.github.ggbnffj.holdfast.ToolPermissionPolicy;
import io.github.ggbnffj.holdfast.UnknownOutcome;
import io.github.ggbnffj.holdfast.port.RiskLevel;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.ToolSpec;
import io.github.ggbnffj.holdfast.port.ToolStatus;
import io.github.ggbnffj.holdfast.testing.FakeTools;
import io.github.ggbnffj.holdfast.testing.SimpleJsonCodec;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 工具注册表的规则测试：注解扫描、参数结构、重复名称与不支持的参数类型。
 *
 * 测试接缝说明：
 * 只构造注册表，不执行工具，所以不建线程、不依赖真实时延。参数结构断言直接看生成的 JSON 文本。
 *
 * @author liushuo
 * @date 2026/12/06
 */
class ToolCatalogTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(30);
    private static final int RESULT_BYTES = 256 * 1024;

    @Test
    void shouldGenerateASpecFromTheAnnotation() {
        ToolCatalog catalog = catalog();
        catalog.register(new FakeTools());

        List<ToolSpec> specs = catalog.specs(Set.of("echo", "longResult"));

        assertThat(specs).extracting(ToolSpec::name).containsExactly("echo", "longResult");
        ToolSpec echo = specs.get(0);
        assertThat(echo.description()).isEqualTo("回显输入文本");
        assertThat(echo.parametersJson()).isEqualTo(
                "{\"type\":\"object\",\"properties\":{\"text\":{\"type\":\"string\",\"description\":\"文本\"}},"
                        + "\"required\":[\"text\"]}");
        ToolSpec longResult = specs.get(1);
        assertThat(longResult.parametersJson()).contains("\"length\":{\"type\":\"integer\"");
    }

    @Test
    void shouldRejectDuplicateToolNames() {
        ToolCatalog catalog = catalog();
        catalog.register(new FakeTools());

        assertThatThrownBy(() -> catalog.register(new DuplicateEcho()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("echo");
    }

    @Test
    void shouldRejectAnUnsupportedParameterType() {
        ToolCatalog catalog = catalog();

        assertThatThrownBy(() -> catalog.register(new UnsupportedParameter()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("工具参数只支持");
    }

    @Test
    void shouldRejectAnObjectWithoutAnnotatedMethods() {
        ToolCatalog catalog = catalog();

        assertThatThrownBy(() -> catalog.register(new Object()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("@AgentTool");
    }

    @Test
    void shouldRejectAnAllowedToolThatIsNotRegistered() {
        ToolCatalog catalog = catalog();

        assertThatThrownBy(() -> catalog.specs(Set.of("missing")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("missing");
    }

    @Test
    void shouldMarkOptionalParametersAsNotRequired() {
        ToolCatalog catalog = catalog();
        catalog.register(new OptionalParameter());

        ToolSpec spec = catalog.specs(Set.of("optional")).get(0);

        assertThat(spec.parametersJson()).contains("\"required\":[]");
        assertThat(spec.parametersJson()).contains("\"text\":{\"type\":\"string\"");
    }

    @Test
    void shouldOmitTheCallContextFromTheModelVisibleSpec() {
        ToolCatalog catalog = catalog();
        catalog.register(new FakeTools());

        ToolSpec spec = catalog.specs(Set.of("context")).get(0);

        assertThat(spec.parametersJson()).isEqualTo(
                "{\"type\":\"object\",\"properties\":{\"text\":{\"type\":\"string\",\"description\":\"文本\"}},"
                        + "\"required\":[\"text\"]}");
    }

    @Test
    void shouldPassTheCallContextToTheTool() {
        ToolCatalog catalog = catalog();
        FakeTools tools = new FakeTools();
        catalog.register(tools);
        ToolContext context = new ToolContext("alice", "assistant", new RunId("run-1"), "c1");

        ToolInvocation invocation = invoke(catalog, context, "context", "{\"text\":\"你好\"}",
                Set.of("context"));

        assertThat(invocation.status()).isEqualTo(ToolStatus.SUCCEEDED);
        assertThat(tools.contexts()).containsExactly(context);
        assertThat(tools.contexts().get(0).idempotencyKey().value()).isEqualTo("run-1:c1");
    }

    @Test
    void shouldRejectAContextParameterAnnotatedAsAToolParameter() {
        ToolCatalog catalog = catalog();

        assertThatThrownBy(() -> catalog.register(new AnnotatedContext()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("@ToolParam");
    }

    @Test
    void shouldApplyRiskDependentDefaultsToToolAttributes() {
        RegisteredTool echo = tool("echo");
        assertThat(echo.idempotent()).isTrue();
        assertThat(echo.replaySafe()).isTrue();
        assertThat(echo.requiresApproval()).isFalse();
        assertThat(echo.onUnknownOutcome()).isEqualTo(UnknownOutcome.STOP_FOR_MANUAL);

        RegisteredTool write = tool("write");
        assertThat(write.idempotent()).isFalse();
        assertThat(write.replaySafe()).isFalse();
        assertThat(write.requiresApproval()).isTrue();
    }

    @Test
    void shouldResolveExplicitToolAttributes() {
        RegisteredTool tool = RegisteredTool.scan(new OverrideAttributes()).get(0);

        assertThat(tool.idempotent()).isTrue();
        assertThat(tool.replaySafe()).isTrue();
        assertThat(tool.requiresApproval()).isFalse();
        assertThat(tool.onUnknownOutcome()).isEqualTo(UnknownOutcome.HAND_BACK_TO_MODEL);
        assertThat(tool.timeoutMs()).isEqualTo(5L);
    }

    @Test
    void shouldRejectWriteToolsThatNeedApproval() {
        FakeTools tools = new FakeTools();
        ToolCatalog catalog = catalog();
        catalog.register(tools);

        ToolCatalog.ToolCallPlan plan = catalog.prepare(context(), "write", "{\"text\":\"你好\"}",
                Set.of("write"), false);

        assertThat(plan.rejectedByApproval()).isTrue();
        assertThat(plan.requiresPermit()).isFalse();
        assertThat(plan.rejection()).hasValueSatisfying(invocation -> {
            assertThat(invocation.status()).isEqualTo(ToolStatus.FAILED);
            assertThat(invocation.content()).contains("需要人工确认");
        });
        assertThat(tools.calls()).isZero();
    }

    @Test
    void shouldRequireAPermitForApprovalFreeWriteTools() {
        FakeTools tools = new FakeTools();
        ToolCatalog catalog = catalog();
        catalog.register(tools);
        Set<String> allowed = Set.of("writeFree");
        String arguments = "{\"text\":\"你好\"}";

        ToolCatalog.ToolCallPlan plan = catalog.prepare(context(), "writeFree", arguments, allowed, false);
        assertThat(plan.rejection()).isEmpty();
        assertThat(plan.requiresPermit()).isTrue();
        assertThat(tools.calls()).as("准备阶段不执行工具").isZero();

        ToolInvocation executed = catalog.execute(plan);
        assertThat(executed.status()).isEqualTo(ToolStatus.SUCCEEDED);
        assertThat(tools.calls()).isEqualTo(1);
    }

    @Test
    void shouldValidateArgumentsBeforeAskingThePermissionPolicy() {
        AtomicBoolean consulted = new AtomicBoolean();
        ToolCatalog catalog = catalog((context, tool, arguments) -> {
            consulted.set(true);
            return true;
        });
        catalog.register(new FakeTools());

        ToolInvocation invocation = invoke(catalog, context(), "echo", "{\"unknown\":\"x\"}",
                Set.of("echo"));

        assertThat(invocation.status()).isEqualTo(ToolStatus.INVALID_ARGUMENTS);
        assertThat(consulted).isFalse();
    }

    @Test
    void shouldRejectWhenThePermissionPolicyDenies() {
        FakeTools tools = new FakeTools();
        ToolCatalog catalog = catalog((context, tool, arguments) -> false);
        catalog.register(tools);

        ToolInvocation invocation = invoke(catalog, context(), "echo", "{\"text\":\"你好\"}",
                Set.of("echo"));

        assertThat(invocation.status()).isEqualTo(ToolStatus.FAILED);
        assertThat(invocation.content()).contains("权限策略");
        assertThat(tools.calls()).isZero();
    }

    @Test
    void shouldTreatAPolicyFailureAsDenial() {
        FakeTools tools = new FakeTools();
        ToolCatalog catalog = catalog((context, tool, arguments) -> {
            throw new IllegalStateException("策略坏了");
        });
        catalog.register(tools);

        ToolInvocation invocation = invoke(catalog, context(), "echo", "{\"text\":\"你好\"}",
                Set.of("echo"));

        assertThat(invocation.status()).isEqualTo(ToolStatus.FAILED);
        assertThat(invocation.content()).contains("策略坏了");
        assertThat(tools.calls()).isZero();
    }

    private static ToolContext context() {
        return new ToolContext("alice", "assistant", new RunId("run-1"), "c1");
    }

    private static ToolInvocation invoke(ToolCatalog catalog, ToolContext context, String toolName,
            String arguments, Set<String> allowed) {
        ToolCatalog.ToolCallPlan plan = catalog.prepare(context, toolName, arguments, allowed, false);
        return plan.rejection().orElseGet(() -> catalog.execute(plan));
    }

    private static RegisteredTool tool(String name) {
        return RegisteredTool.scan(new FakeTools()).stream()
                .filter(candidate -> candidate.name().equals(name))
                .findFirst()
                .orElseThrow();
    }

    private static ToolCatalog catalog() {
        return catalog(ToolPermissionPolicy.allowAll());
    }

    private static ToolCatalog catalog(ToolPermissionPolicy policy) {
        return new ToolCatalog(new SimpleJsonCodec(), new ToolExecutor(2), TIMEOUT, RESULT_BYTES, policy);
    }

    /**
     * 与 FakeTools 重名的工具。
     */
    static final class DuplicateEcho {

        /**
         * 与 FakeTools 的 echo 重名。
         *
         * @param text 文本
         * @return 文本
         */
        @AgentTool(name = "echo", description = "重复的工具")
        public String echo(@ToolParam(value = "文本", name = "text") String text) {
            return text;
        }
    }

    /**
     * 参数类型不在标量范围内的工具。
     */
    static final class UnsupportedParameter {

        /**
         * 参数是列表，注册时应当被拒绝。
         *
         * @param values 字符串列表
         * @return 字符串
         */
        @AgentTool(name = "unsupported", description = "参数类型不支持")
        public String unsupported(@ToolParam(value = "列表", name = "values") List<String> values) {
            return String.join(",", values);
        }
    }

    /**
     * 显式声明全部工具属性的工具。
     */
    static final class OverrideAttributes {

        /**
         * 显式开启幂等与重放、关闭确认、回传中断，并指定超时。
         *
         * @param text 文本
         * @return 文本
         */
        @AgentTool(name = "override", description = "显式属性", riskLevel = RiskLevel.WRITE,
                idempotent = ToolOption.ENABLED, replaySafe = ToolOption.ENABLED,
                requiresApproval = ToolOption.DISABLED, onUnknownOutcome = UnknownOutcome.HAND_BACK_TO_MODEL,
                timeoutMs = 5)
        public String override(@ToolParam(value = "文本", name = "text") String text) {
            return text;
        }
    }

    /**
     * 把内核注入的上下文参数又标成模型参数的工具。
     */
    static final class AnnotatedContext {

        /**
         * 上下文参数不应出现在模型参数结构里，注册时应当被拒绝。
         *
         * @param context 调用上下文
         * @return 文本
         */
        @AgentTool(name = "annotatedContext", description = "上下文参数标错")
        public String annotatedContext(@ToolParam(value = "上下文", name = "context") ToolContext context) {
            return context.idempotencyKey().value();
        }
    }

    /**
     * 带一个可选参数的工具。
     */
    static final class OptionalParameter {

        /**
         * 文本参数可选。
         *
         * @param text 文本
         * @return 文本
         */
        @AgentTool(name = "optional", description = "可选参数")
        public String optional(@ToolParam(value = "文本", name = "text", required = false) String text) {
            return text;
        }
    }
}

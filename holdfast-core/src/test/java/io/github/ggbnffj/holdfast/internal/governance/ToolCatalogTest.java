package io.github.ggbnffj.holdfast.internal.governance;

import io.github.ggbnffj.holdfast.AgentTool;
import io.github.ggbnffj.holdfast.ToolParam;
import io.github.ggbnffj.holdfast.port.ToolSpec;
import io.github.ggbnffj.holdfast.testing.FakeTools;
import io.github.ggbnffj.holdfast.testing.SimpleJsonCodec;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Set;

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

    private static ToolCatalog catalog() {
        return new ToolCatalog(new SimpleJsonCodec(), new ToolExecutor(2), TIMEOUT, RESULT_BYTES);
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

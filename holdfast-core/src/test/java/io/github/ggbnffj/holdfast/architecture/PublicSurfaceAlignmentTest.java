package io.github.ggbnffj.holdfast.architecture;

import io.github.ggbnffj.holdfast.port.EntryType;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Set;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 公开面清单与设计第 20 章出口清单的对齐：门面、扩展点、配置属性、REST 路径与条目类型。
 *
 * 测试接缝说明：
 * 读取内核测试包里的公开面清单，逐类核对设计承诺的内容。清单之外的公开类型由各制品的
 * PublicSurfaceTest 守住，这里不重复扫描源码；配置项与绑定的对照由 HoldfastConfigKeysTest 守住。
 *
 * @author liushuo
 * @date 2026/12/08
 */
class PublicSurfaceAlignmentTest {

    /** 门面接口。 */
    private static final Set<String> FACADE = Set.of(
            "io.github.ggbnffj.holdfast.AgentClient",
            "io.github.ggbnffj.holdfast.AgentSession",
            "io.github.ggbnffj.holdfast.OperationsClient",
            "io.github.ggbnffj.holdfast.RunHandle",
            "io.github.ggbnffj.holdfast.TaskClient",
            "io.github.ggbnffj.holdfast.TaskHandle",
            "io.github.ggbnffj.holdfast.TaskSpec",
            "io.github.ggbnffj.holdfast.TaskView");

    /** 宿主可实现的扩展点接口。 */
    private static final Set<String> EXTENSIONS = Set.of(
            "io.github.ggbnffj.holdfast.port.ModelPort",
            "io.github.ggbnffj.holdfast.port.ExecutionStore",
            "io.github.ggbnffj.holdfast.port.JsonCodec",
            "io.github.ggbnffj.holdfast.port.CredentialProvider",
            "io.github.ggbnffj.holdfast.TelemetryListener",
            "io.github.ggbnffj.holdfast.ToolPermissionPolicy",
            "io.github.ggbnffj.holdfast.AdmissionPermissionPolicy",
            "io.github.ggbnffj.holdfast.approval.ApprovalPolicy",
            "io.github.ggbnffj.holdfast.approval.ApprovalNotifier",
            "io.github.ggbnffj.holdfast.web.CallerResolver");

    /** 设计第 17 章承诺的一期与二期配置项，与 starter 的绑定测试共用同一份常量。 */
    private static final Set<String> PROPERTIES = PublicSurfaceList.DESIGN_PROPERTY_KEYS;

    /** 设计承诺的全部内置端点路径，基础路径取默认的 /agent。 */
    private static final Set<String> PATHS = Set.of(
            "POST /agent/sessions",
            "GET /agent/sessions/{id}",
            "GET /agent/sessions/{id}/entries",
            "POST /agent/sessions/{id}/messages",
            "POST /agent/runs",
            "GET /agent/runs/{runId}",
            "POST /agent/runs/{runId}/cancel",
            "GET /agent/runs/{runId}/events",
            "POST /agent/runs/{runId}/input",
            "GET /agent/approvals",
            "POST /agent/approvals/decide",
            "GET /agent/reconciliations",
            "POST /agent/runs/{runId}/reconcile",
            "POST /agent/runs/{runId}/replay",
            "GET /agent/runs/{runId}/replay-report");

    @Test
    void shouldListTheFacadeAndEveryExtensionPoint() {
        Set<String> classes = PublicSurfaceList.load().classNames();

        assertThat(classes).containsAll(FACADE);
        assertThat(classes).containsAll(EXTENSIONS);
    }

    @Test
    void shouldListEveryDesignConfigProperty() {
        assertThat(values(PublicSurfaceList.Kind.PROPERTY)).isEqualTo(PROPERTIES);
    }

    @Test
    void shouldListEveryDesignEndpoint() {
        assertThat(values(PublicSurfaceList.Kind.PATH)).isEqualTo(PATHS);
    }

    @Test
    void shouldListEveryPhaseOneEntryType() {
        Set<String> codes = Arrays.stream(EntryType.values())
                .map(EntryType::code)
                .collect(Collectors.toSet());

        assertThat(values(PublicSurfaceList.Kind.ENTRY)).isEqualTo(codes);
    }

    /**
     * 取某一类清单值。
     *
     * @param kind 类别
     * @return 该类别的全部值
     */
    private static Set<String> values(PublicSurfaceList.Kind kind) {
        return PublicSurfaceList.load().entries().stream()
                .filter(entry -> entry.kind() == kind)
                .map(PublicSurfaceList.Entry::value)
                .collect(Collectors.toSet());
    }
}

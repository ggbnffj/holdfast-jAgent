package io.github.ggbnffj.holdfast.testing;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 一期回归场景映射的完整性测试：设计 14.4 属于一期的每个场景都必须出现在映射文档里。
 *
 * 测试接缝说明：
 * 直接读仓库里的 agent-runtime/scenario-coverage.md，不启动内核。Maven 在模块目录下运行，
 * IDE 可能在仓库根目录运行，所以两种位置都接受。
 *
 * @author liushuo
 * @date 2026/12/07
 */
class ScenarioCoverageTest {

    private static final List<String> PHASE_ONE = List.of(
            "正常多轮问答",
            "取消后立即发新请求",
            "取消时工具不响应中断",
            "工具迟到",
            "旧持有者晚到",
            "双实例抢占同一会话",
            "杀掉实例",
            "接管时写工具派发中且不可重放",
            "接管时模型请求进行中",
            "反复崩溃的运行",
            "优雅停机",
            "提交途中断连",
            "数据库短暂不可用",
            "连接池耗尽",
            "重复受理",
            "繁忙时插话与跟进",
            "会话队列满",
            "广播丢失",
            "慢的流式消费者",
            "模型渠道限流",
            "端点故障",
            "上下文超长",
            "输出截断且含工具调用",
            "压缩触发",
            "写工具未声明免确认");

    @Test
    void shouldRegisterEveryPhaseOneScenario() throws IOException {
        String mapping = Files.readString(locate(), StandardCharsets.UTF_8);

        for (String scenario : PHASE_ONE) {
            assertThat(mapping).as("场景缺少映射：" + scenario).contains("| " + scenario + " |");
        }
    }

    @Test
    void shouldNameTheFaultInjectionToolsAndTheSlowKillTest() throws IOException {
        String mapping = Files.readString(locate(), StandardCharsets.UTF_8);

        assertThat(mapping).contains("FaultyExecutionStore", "FenceRejectingStore", "FaultyDataSource",
                "VirtualClock", "KillProcessTakeoverTest", "WebSseTest");
    }

    /**
     * 找到映射文档；兼容 Maven 的模块工作目录与 IDE 的仓库根目录。
     *
     * @return 文档路径
     */
    private static Path locate() {
        Path working = Path.of(System.getProperty("user.dir"));
        Path direct = working.resolve("agent-runtime/scenario-coverage.md");
        return Files.exists(direct) ? direct : working.resolve("../agent-runtime/scenario-coverage.md");
    }
}

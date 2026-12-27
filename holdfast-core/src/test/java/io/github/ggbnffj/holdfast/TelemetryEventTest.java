package io.github.ggbnffj.holdfast;

import org.junit.jupiter.api.Test;

import java.lang.reflect.RecordComponent;
import java.util.List;
import java.util.Locale;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 遥测事件的元数据边界：事件结构里不能出现条目正文、提示词或密钥字段。
 *
 * 测试接缝说明：用反射检查密封接口的全部记录分量，新增事件类型时自动纳入检查。
 *
 * @author liushuo
 * @date 2026/12/06
 */
class TelemetryEventTest {

    private static final Set<String> FORBIDDEN = Set.of("text", "content", "apikey", "secret", "password",
            "prompt", "body", "message", "inputtext", "outputtext");

    @Test
    void eventsShouldNotCarryTextOrSecrets() {
        Class<?>[] types = TelemetryEvent.class.getPermittedSubclasses();
        assertThat(types).as("遥测事件必须有具体类型").isNotEmpty();

        for (Class<?> type : types) {
            assertThat(type.isRecord()).as(type.getSimpleName() + " 应是记录").isTrue();
            for (RecordComponent component : type.getRecordComponents()) {
                String name = component.getName().toLowerCase(Locale.ROOT);
                assertThat(FORBIDDEN).as(type.getSimpleName() + "." + component.getName()
                        + " 不是元数据字段").doesNotContain(name);
            }
        }
    }

    @Test
    void eventTypesShouldCoverTheObservedFacts() {
        List<String> types = List.of(TelemetryEvent.class.getPermittedSubclasses()).stream()
                .map(Class::getSimpleName).toList();

        assertThat(types).contains("RunQueued", "RunStarted", "RunFinishing", "RunFinished",
                "RunSuspended", "RunResumed", "RunWaitTimedOut",
                "ModelAttempt", "ToolCall", "StoreCommit", "ChannelWait", "LeaseRenewalFailed",
                "RunTakenOver", "RestartLimitReached", "ModelCallLeftBehind", "ToolLeftBehind",
                "EventsDropped", "ModelLeniency", "ReconciliationDecided", "BudgetExhausted");
    }
}

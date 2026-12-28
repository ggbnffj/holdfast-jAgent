package io.github.ggbnffj.holdfast.architecture;

import io.github.ggbnffj.holdfast.internal.port.InMemoryExecutionStore;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.HolderToken;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 写入口规则的边界测试：带持有者令牌的过闸提交是唯一的写入口。
 *
 * 测试接缝说明：
 * README「写入规则」要求代码里不提供不带令牌的写入方法。受理与获取执行权必然发生在持有者存在之前，
 * 所以它们是白名单里的例外，连同只读方法一起逐个登记。端口上任何新方法只要不带令牌又不在白名单里，
 * 测试就失败，逼着新增的人明确表态它是不是写入口。再核对内存适配器没有在端口之外另开公开的写方法。
 *
 * @author liushuo
 * @date 2026/12/05
 */
class StoreWritePathTest {

    /**
     * 不带令牌也允许存在的方法。
     *
     * 分两类：一是在持有者出现之前发生的受理、获取执行权与取消；二是外部驱动或管理类写入与只读查询，
     * 包括等待与信号的收口、审批决定、运行尝试清理、配额与大对象。审批决定只更新审批行，不追加条目；
     * 条目由唤醒后的持有者在提交里补写，所以它不需要持有者令牌，也不构成第二条会话写路径。
     */
    private static final Set<String> OPERATIONS_WITHOUT_TOKEN = Set.of("createSession", "admitRun", "acquire",
            "requestCancel", "cancelRequested", "cancelQueued", "discardQueued", "session", "run", "findRun",
            "progress", "nextQueuedRun", "queuedRuns", "queuedPosition", "activeRun", "appendRunInput",
            "unconsumedRunInputs", "expiredLeases", "entriesCompatible", "entries", "toolCalls",
            "saveConfigSnapshot", "configSnapshot", "createTask", "task", "taskBySession", "tasks", "closeTask",
            "runWait", "dueRunWaits", "deliverSignal", "closeRunWait", "cancelWaiting", "approvals",
            "pendingApprovals", "queryApprovals", "recordApprovalDecision", "appendRunAttempt", "runAttempts",
            "runsBySession", "successorOf", "reconciliations", "reconciliation", "pendingReconciliations",
            "queryReconciliations", "recordReconciliationDecision", "deleteRunAttemptsBefore", "quotaUsage",
            "addQuotaUsage", "saveBlob", "blob", "deleteBlob", "entriesByNode", "runByQuotaReservation",
            "markQuotaBound", "clearQuotaBinding", "supportsQuotaBinding", "runsPendingQuotaBinding",
            "closeUnboundQuotaRun");

    /** 内存适配器在端口之外仅有的公开方法：两个只读探针与一个测试用的丢弃故障开关。 */
    private static final Set<String> ADAPTER_EXTRAS = Set.of("executionRightHeld", "configSaves", "failDiscard");

    @Test
    void everyOperationShouldCarryAHoldersTokenUnlessItIsListed() {
        for (Method method : ExecutionStore.class.getDeclaredMethods()) {
            if (method.isSynthetic() || Arrays.asList(method.getParameterTypes()).contains(HolderToken.class)) {
                continue;
            }
            assertThat(OPERATIONS_WITHOUT_TOKEN).as(method.toGenericString()).contains(method.getName());
        }
    }

    @Test
    void theListedOperationsShouldStillExistOnThePort() {
        List<String> names = Arrays.stream(ExecutionStore.class.getDeclaredMethods())
                .filter(method -> !method.isSynthetic())
                .map(Method::getName)
                .toList();

        assertThat(names).containsAll(OPERATIONS_WITHOUT_TOKEN);
    }

    @Test
    void theInMemoryAdapterShouldNotExposeOperationsOutsideThePort() {
        Set<String> portSignatures = Arrays.stream(ExecutionStore.class.getMethods())
                .map(StoreWritePathTest::signature)
                .collect(Collectors.toSet());

        for (Method method : InMemoryExecutionStore.class.getDeclaredMethods()) {
            if (!Modifier.isPublic(method.getModifiers()) || method.isSynthetic()) {
                continue;
            }
            boolean onPort = portSignatures.contains(signature(method));
            boolean listed = ADAPTER_EXTRAS.contains(method.getName());
            assertThat(onPort || listed).as(method.toGenericString()).isTrue();
        }
    }

    private static String signature(Method method) {
        String parameters = Arrays.stream(method.getParameterTypes())
                .map(Class::getTypeName)
                .collect(Collectors.joining(","));
        return method.getName() + "(" + parameters + ")";
    }
}

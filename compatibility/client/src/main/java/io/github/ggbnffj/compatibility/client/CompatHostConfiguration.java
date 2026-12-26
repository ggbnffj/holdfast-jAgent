package io.github.ggbnffj.compatibility.client;

import io.github.ggbnffj.holdfast.AdmissionPermissionPolicy;
import io.github.ggbnffj.holdfast.AgentTool;
import io.github.ggbnffj.holdfast.TelemetryListener;
import io.github.ggbnffj.holdfast.ToolPermissionPolicy;
import io.github.ggbnffj.holdfast.approval.ApprovalNotifier;
import io.github.ggbnffj.holdfast.approval.ApprovalPolicy;
import io.github.ggbnffj.holdfast.approval.ApprovalRequest;
import io.github.ggbnffj.holdfast.port.CredentialProvider;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.SessionId;
import io.github.ggbnffj.holdfast.port.SessionRecord;
import io.github.ggbnffj.holdfast.routing.ConfigVersion;
import io.github.ggbnffj.holdfast.routing.HashVariantAssigner;
import io.github.ggbnffj.holdfast.routing.RequestRouter;
import io.github.ggbnffj.holdfast.routing.RouteDecision;
import io.github.ggbnffj.holdfast.routing.VariantAssigner;
import io.github.ggbnffj.holdfast.web.CallerResolver;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.lang.reflect.Proxy;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;

/**
 * 兼容性客户端宿主的装配：只经公开扩展点与配置接入 holdfast，不接触内核内部部件。
 *
 * 职责说明：
 * 提供宿主实现的扩展点 Bean 与一个内存替身执行存储，让旧配置能启动真实自动装配并验证扩展点被接受。
 * 执行存储用动态代理只返回建会话结果，不连接数据库。
 *
 * 约束说明：
 * 本类只出现在兼容性客户端工程里，不是 holdfast 发布制品，也不得被内核或适配器引用。
 *
 * @author liushuo
 * @date 2026/12/26
 */
@Configuration(proxyBeanMethods = false)
@EnableAutoConfiguration(exclude = DataSourceAutoConfiguration.class)
public class CompatHostConfiguration {

    /** 动态代理返回的会话标识。 */
    public static final String SESSION_ID = "s-compat-1";

    /**
     * 内存替身执行存储。
     *
     * @return 执行存储
     */
    @Bean
    public ExecutionStore compatExecutionStore() {
        AtomicReference<SessionRecord> sessions = new AtomicReference<>();
        return (ExecutionStore) Proxy.newProxyInstance(ExecutionStore.class.getClassLoader(),
                new Class<?>[] {ExecutionStore.class}, (proxy, method, arguments) -> {
                    switch (method.getName()) {
                        case "createSession" -> {
                            SessionRecord record = new SessionRecord(new SessionId(SESSION_ID),
                                    (String) arguments[0], (String) arguments[1], (Instant) arguments[2]);
                            sessions.set(record);
                            return record;
                        }
                        case "session" -> {
                            SessionRecord record = sessions.get();
                            if (record != null && record.sessionId().equals(arguments[0])) {
                                return Optional.of(record);
                            }
                            return Optional.empty();
                        }
                        case "saveConfigSnapshot" -> {
                            return true;
                        }
                        case "toString" -> {
                            return "CompatExecutionStore";
                        }
                        case "hashCode" -> {
                            return System.identityHashCode(proxy);
                        }
                        case "equals" -> {
                            return proxy == arguments[0];
                        }
                        default -> {
                        }
                    }
                    return defaultValue(method.getReturnType());
                });
    }

    /**
     * 宿主工具 Bean：提供白名单引用的只读工具。
     *
     * @return 工具 Bean
     */
    @Bean
    public CompatTools compatTools() {
        return new CompatTools();
    }

    /**
     * 宿主工具：只读查询订单状态。
     */
    public static class CompatTools {

        /**
         * 查询订单状态。
         *
         * @return 固定订单状态
         */
        @AgentTool(name = "lookupOrder", description = "查询当前订单状态")
        public String lookupOrder() {
            return "PAID";
        }
    }

    /**
     * 工具权限策略：白名单内放行。
     *
     * @return 工具权限策略
     */
    @Bean
    public ToolPermissionPolicy compatToolPermissionPolicy() {
        return (context, tool, argumentsJson) -> true;
    }

    /**
     * 受理权限策略：允许全部受理。
     *
     * @return 受理权限策略
     */
    @Bean
    public AdmissionPermissionPolicy compatAdmissionPermissionPolicy() {
        return (callerRef, agentKey, sessionId) -> true;
    }

    /**
     * 审批策略：写调用需要确认，原调用者或管理员可裁决，超时拒绝并继续。
     *
     * @return 审批策略
     */
    @Bean
    public ApprovalPolicy compatApprovalPolicy() {
        return new ApprovalPolicy() {
            @Override
            public boolean requiresApproval(ApprovalRequest request) {
                return true;
            }

            @Override
            public boolean canDecide(ApprovalRequest request, String approverRef) {
                return approverRef != null && !approverRef.isBlank();
            }

            @Override
            public TimeoutAction onTimeout(ApprovalRequest request) {
                return TimeoutAction.REJECT_AND_CONTINUE;
            }
        };
    }

    /**
     * 审批通知：忽略通知，只验证扩展点被接受。
     *
     * @return 审批通知
     */
    @Bean
    public ApprovalNotifier compatApprovalNotifier() {
        return new ApprovalNotifier() {
            @Override
            public void requested(ApprovalRequest request) {
            }
        };
    }

    /**
     * 请求路由器：场景信号选择 assistant 与配置版本 v1。
     *
     * @return 请求路由器
     */
    @Bean
    public RequestRouter compatRequestRouter() {
        return (signal, callerRef, scopeRef) -> new RouteDecision("assistant", "v1", "bucket-a", "兼容性路由");
    }

    /**
     * 配置版本 v1。
     *
     * @return 配置版本
     */
    @Bean
    public ConfigVersion compatConfigVersion() {
        return new ConfigVersion("v1", CompatibilityClientMain.assistantDefinition());
    }

    /**
     * 默认 A/B 分配器。
     *
     * @return 分配器
     */
    @Bean
    public VariantAssigner compatVariantAssigner() {
        return new HashVariantAssigner();
    }

    /**
     * 遥测监听器：忽略事件。
     *
     * @return 遥测监听器
     */
    @Bean
    public TelemetryListener compatTelemetryListener() {
        return event -> {
        };
    }

    /**
     * 凭据提供者：运行时返回一个固定密钥。
     *
     * @return 凭据提供者
     */
    @Bean
    public CredentialProvider compatCredentialProvider() {
        return channel -> Optional.of("compat-key");
    }

    /**
     * 调用者解析：固定返回 alice。
     *
     * @return 调用者解析
     */
    @Bean
    public CallerResolver compatCallerResolver() {
        return request -> "alice";
    }

    private static Object defaultValue(Class<?> type) {
        if (type == Optional.class) {
            return Optional.empty();
        }
        if (type == List.class) {
            return List.of();
        }
        if (type == boolean.class || type == Boolean.class) {
            return false;
        }
        if (type == int.class || type == Integer.class) {
            return 0;
        }
        if (type == long.class || type == Long.class) {
            return 0L;
        }
        return null;
    }
}

package io.github.ggbnffj.holdfast.store.jdbc.internal;

import io.github.ggbnffj.holdfast.AgentClient;
import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.AgentSession;
import io.github.ggbnffj.holdfast.Budget;
import io.github.ggbnffj.holdfast.Message;
import io.github.ggbnffj.holdfast.SessionSpec;
import io.github.ggbnffj.holdfast.internal.port.ScriptedFakeModel;
import io.github.ggbnffj.holdfast.internal.runtime.KernelFixture;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.QuotaPolicy;
import io.github.ggbnffj.holdfast.port.QuotaStore;
import io.github.ggbnffj.holdfast.port.Usage;
import io.github.ggbnffj.holdfast.store.jdbc.JdbcQuotaStore;
import io.github.ggbnffj.holdfast.store.jdbc.JdbcStoreConfig;
import io.github.ggbnffj.holdfast.store.jdbc.JdbcStores;
import io.github.ggbnffj.holdfast.testing.SimpleJsonCodec;

import javax.sql.DataSource;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;

/**
 * 配额终态补结跨进程夹具的子进程：用真实 JDBC 存储跑完一次运行，在终态提交之后、结算落库之前或之后直接退出进程。
 *
 * 测试接缝说明：
 * 参数依次是数据库地址、用户名、密码、表前缀、就绪文件与中断模式。before 模式在结算落库前终止进程，
 * 留下已终态运行与未结算凭据；after 模式先结算再终止进程，模拟结算应答丢失。退出前把运行标识写进就绪文件，
 * 父进程用另一个进程里的独立存储实例核对账目与幂等性。
 *
 * @author liushuo
 * @date 2026/12/27
 */
public final class QuotaSettlementChildMain {

    /** 夹具使用的智能体键。 */
    static final String AGENT_KEY = "assistant";

    /** 夹具使用的模型渠道。 */
    static final String CHANNEL = "default";

    /** 夹具使用的调用者。 */
    static final String CALLER = "alice";

    /** 夹具使用的输入。 */
    static final String INPUT = "跨进程终态补结";

    /** 模型回复。 */
    static final String ANSWER = "终态补结完成";

    /** 模型用量。 */
    static final Usage USAGE = new Usage(3, 5);

    /** 估算 token 数。 */
    static final long ESTIMATE = 100L;

    /** 就绪文件里的运行标识前缀。 */
    static final String RUN_PREFIX = "RUN=";

    /** 在结算落库前终止进程的模式。 */
    static final String MODE_BEFORE = "before";

    /** 在结算落库后终止进程的模式。 */
    static final String MODE_AFTER = "after";

    /**
     * 工具类，不允许实例化。
     */
    private QuotaSettlementChildMain() {
    }

    /**
     * 子进程入口：建存储与内核，跑完一次运行并在结算阶段退出进程。
     *
     * @param args 数据库地址、用户名、密码、表前缀、就绪文件与中断模式
     * @throws Exception 建连、启动或等待失败
     */
    public static void main(String[] args) throws Exception {
        String url = args[0];
        String user = args[1];
        String password = args[2];
        String prefix = args[3];
        Path ready = Path.of(args[4]);
        String mode = args[5];
        DataSource dataSource = new DriverManagerDataSource(url, user, password);
        ExecutionStore store = JdbcStores.create(dataSource, new SimpleJsonCodec(), new JdbcStoreConfig(prefix, true));
        JdbcQuotaStore quota = new JdbcQuotaStore(dataSource, prefix);
        QuotaStore crashing = (QuotaStore) Proxy.newProxyInstance(QuotaStore.class.getClassLoader(),
                new Class<?>[] {QuotaStore.class}, (proxy, method, methodArgs) -> {
                    if (method.getDeclaringClass() == Object.class) {
                        return switch (method.getName()) {
                            case "equals" -> proxy == methodArgs[0];
                            case "hashCode" -> System.identityHashCode(proxy);
                            default -> "Crashing(" + quota + ")";
                        };
                    }
                    if ("settle".equals(method.getName())) {
                        if (MODE_BEFORE.equals(mode)) {
                            markReady(ready, (String) methodArgs[0]);
                            Runtime.getRuntime().halt(0);
                        }
                        Object result = invoke(quota, method, methodArgs);
                        markReady(ready, (String) methodArgs[0]);
                        Runtime.getRuntime().halt(0);
                        return result;
                    }
                    return invoke(quota, method, methodArgs);
                });
        ScriptedFakeModel model = new ScriptedFakeModel().willReply(ANSWER, USAGE);
        AgentClient client = KernelFixture.client(store, crashing, policy(), model, definition(),
                Duration.ofSeconds(30), Duration.ZERO);
        AgentSession session = client.open(SessionSpec.of(AGENT_KEY, CALLER));
        session.send(Message.of(INPUT));
        new CountDownLatch(1).await();
        Runtime.getRuntime().halt(2);
    }

    /**
     * 把运行标识写进就绪文件，供父进程核对。
     *
     * @param ready 就绪文件
     * @param runId 运行标识
     * @throws Exception 写入失败
     */
    private static void markReady(Path ready, String runId) throws Exception {
        Files.writeString(ready, RUN_PREFIX + runId + "\n", StandardCharsets.UTF_8);
    }

    /**
     * 把调用原样转给真实存储，并还原被反射包装的异常。
     *
     * @param target 真实存储
     * @param method 方法
     * @param args   参数
     * @return 方法返回值
     * @throws Throwable 原始异常
     */
    private static Object invoke(Object target, Method method, Object[] args) throws Throwable {
        try {
            return method.invoke(target, args);
        } catch (InvocationTargetException exception) {
            throw exception.getCause();
        }
    }

    /**
     * 夹具共用的智能体定义：父进程必须用同一份，配置快照才可能一致。
     *
     * @return 智能体定义
     */
    static AgentDefinition definition() {
        return AgentDefinition.builder()
                .key(AGENT_KEY)
                .systemPrompt("你是助理。")
                .modelChannel(CHANNEL)
                .budget(new Budget(12, 40, 40_000L, Duration.ofDays(365)))
                .build();
    }

    /**
     * 夹具共用的配额策略：启用配额，运行与 token 上限宽松，并发五。
     *
     * @return 配额策略
     */
    static QuotaPolicy policy() {
        return new QuotaPolicy(true, Duration.ofDays(1), 10, 1000L, 5, ESTIMATE, Duration.ofDays(90), false,
                Duration.ofSeconds(120), Duration.ofSeconds(30));
    }
}

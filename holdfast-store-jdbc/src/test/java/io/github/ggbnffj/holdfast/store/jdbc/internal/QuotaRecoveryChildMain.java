package io.github.ggbnffj.holdfast.store.jdbc.internal;

import io.github.ggbnffj.holdfast.AgentClient;
import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.AgentSession;
import io.github.ggbnffj.holdfast.Budget;
import io.github.ggbnffj.holdfast.Message;
import io.github.ggbnffj.holdfast.SessionSpec;
import io.github.ggbnffj.holdfast.internal.port.ScriptedFakeModel;
import io.github.ggbnffj.holdfast.internal.runtime.KernelFixture;
import io.github.ggbnffj.holdfast.port.AdmissionResult;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.QuotaPolicy;
import io.github.ggbnffj.holdfast.port.QuotaStore;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.store.jdbc.JdbcQuotaStore;
import io.github.ggbnffj.holdfast.store.jdbc.JdbcStoreConfig;
import io.github.ggbnffj.holdfast.store.jdbc.JdbcStores;
import io.github.ggbnffj.holdfast.testing.SimpleJsonCodec;

import javax.sql.DataSource;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;

/**
 * 配额补绑跨进程夹具的子进程：用真实 JDBC 存储走一次受理，在受理写库提交之后、绑定确认之前直接退出进程。
 *
 * 测试接缝说明：
 * 参数依次是数据库地址、用户名、密码、表前缀与就绪文件。执行存储外面包一层代理，admitRun 返回后把会话标识、
 * 运行标识与临时预占凭据写进就绪文件，随即调用 halt 终止进程，不执行绑定与调度；父进程看到就绪文件后
 * 用另一个进程里的独立存储实例核对并补绑。
 *
 * @author liushuo
 * @date 2026/12/27
 */
public final class QuotaRecoveryChildMain {

    /** 夹具使用的智能体键。 */
    static final String AGENT_KEY = "assistant";

    /** 夹具使用的模型渠道。 */
    static final String CHANNEL = "default";

    /** 夹具使用的调用者。 */
    static final String CALLER = "alice";

    /** 夹具使用的输入。 */
    static final String INPUT = "跨进程中断";

    /** 夹具使用的请求标识。 */
    static final String REQUEST_ID = "recover-1";

    /** 模型回复。 */
    static final String ANSWER = "恢复完成";

    /** 就绪文件里的会话标识前缀。 */
    static final String SESSION_PREFIX = "SESSION=";

    /** 就绪文件里的运行标识前缀。 */
    static final String RUN_PREFIX = "RUN=";

    /** 就绪文件里的临时预占凭据前缀。 */
    static final String RESERVATION_PREFIX = "RESERVATION=";

    /**
     * 工具类，不允许实例化。
     */
    private QuotaRecoveryChildMain() {
    }

    /**
     * 子进程入口：建存储与内核，受理一个运行并在绑定之前退出进程。
     *
     * @param args 数据库地址、用户名、密码、表前缀与就绪文件
     * @throws Exception 建连或启动失败
     */
    public static void main(String[] args) throws Exception {
        String url = args[0];
        String user = args[1];
        String password = args[2];
        String prefix = args[3];
        Path ready = Path.of(args[4]);
        DataSource dataSource = new DriverManagerDataSource(url, user, password);
        ExecutionStore store = JdbcStores.create(dataSource, new SimpleJsonCodec(), new JdbcStoreConfig(prefix, true));
        QuotaStore quota = new JdbcQuotaStore(dataSource, prefix);
        ExecutionStore crashing = (ExecutionStore) Proxy.newProxyInstance(ExecutionStore.class.getClassLoader(),
                new Class<?>[] {ExecutionStore.class}, (proxy, method, methodArgs) -> {
                    if (method.getDeclaringClass() == Object.class) {
                        return switch (method.getName()) {
                            case "equals" -> proxy == methodArgs[0];
                            case "hashCode" -> System.identityHashCode(proxy);
                            default -> "Crashing(" + store + ")";
                        };
                    }
                    Object result;
                    try {
                        result = method.invoke(store, methodArgs);
                    } catch (InvocationTargetException exception) {
                        throw exception.getCause();
                    }
                    if ("admitRun".equals(method.getName()) && result instanceof AdmissionResult admitted) {
                        RunRecord run = admitted.run();
                        Files.writeString(ready, SESSION_PREFIX + run.sessionId().value() + "\n"
                                + RUN_PREFIX + run.runId().value() + "\n"
                                + RESERVATION_PREFIX + run.quotaReservationId() + "\n", StandardCharsets.UTF_8,
                                StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
                        Runtime.getRuntime().halt(0);
                    }
                    return result;
                });
        AgentClient client = KernelFixture.client(crashing, quota, policy(), new ScriptedFakeModel(), definition(),
                Duration.ofSeconds(30), Duration.ZERO);
        AgentSession session = client.open(SessionSpec.of(AGENT_KEY, CALLER));
        session.send(Message.of(INPUT, REQUEST_ID));
        Runtime.getRuntime().halt(2);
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
                .budget(new Budget(12, 40, 40_000L, Duration.ofMinutes(5)))
                .build();
    }

    /**
     * 夹具共用的配额策略：启用配额，运行与 token 上限宽松，并发五。
     *
     * @return 配额策略
     */
    static QuotaPolicy policy() {
        return new QuotaPolicy(true, Duration.ofDays(1), 10, 1000L, 5, 100L, Duration.ofDays(90), false,
                Duration.ofSeconds(120), Duration.ofSeconds(30));
    }
}

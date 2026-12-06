package io.github.ggbnffj.holdfast.store.jdbc.internal;

import io.github.ggbnffj.holdfast.AgentClient;
import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.AgentSession;
import io.github.ggbnffj.holdfast.Budget;
import io.github.ggbnffj.holdfast.Message;
import io.github.ggbnffj.holdfast.RunHandle;
import io.github.ggbnffj.holdfast.SessionSpec;
import io.github.ggbnffj.holdfast.internal.runtime.KernelFixture;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.ModelChunk;
import io.github.ggbnffj.holdfast.port.ModelPort;
import io.github.ggbnffj.holdfast.port.ModelRequest;
import io.github.ggbnffj.holdfast.store.jdbc.JdbcStoreConfig;
import io.github.ggbnffj.holdfast.store.jdbc.JdbcStores;
import io.github.ggbnffj.holdfast.testing.SimpleJsonCodec;

import javax.sql.DataSource;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.concurrent.Flow;

/**
 * 杀进程夹具的子进程：用 JDBC 存储建一个会话并受理一个运行，模型永不输出，然后停在那里等父进程杀掉。
 *
 * 测试接缝说明：
 * 参数依次是数据库地址、用户名、密码、表前缀、租约毫秒数与就绪文件。受理成功后把会话标识与运行标识写进就绪文件，
 * 模型被订阅时追加 STARTED，父进程据此知道执行权已经到手。心跳关闭，所以子进程被杀之后租约一定会过期。
 *
 * @author liushuo
 * @date 2026/12/06
 */
public final class TakeoverChildMain {

    /** 夹具使用的智能体键。 */
    static final String AGENT_KEY = "assistant";

    /** 夹具使用的模型渠道。 */
    static final String CHANNEL = "default";

    /** 夹具使用的调用者。 */
    static final String CALLER = "child";

    /** 夹具使用的输入。 */
    static final String INPUT = "崩溃现场";

    /** 预算的回合上限。 */
    private static final int MAX_TURNS = 12;

    /** 预算的工具调用上限。 */
    private static final int MAX_TOOL_CALLS = 40;

    /** token 预算。 */
    private static final long TOKEN_BUDGET = 40000L;

    /** 墙钟时限。 */
    private static final Duration WALL_CLOCK = Duration.ofMinutes(5);

    /**
     * 工具类，不允许实例化。
     */
    private TakeoverChildMain() {
    }

    /**
     * 子进程入口：建存储与内核，受理一个运行，把标识写进就绪文件后永久等待。
     *
     * @param args 数据库地址、用户名、密码、表前缀、租约毫秒数与就绪文件
     * @throws Exception 建连或启动失败
     */
    public static void main(String[] args) throws Exception {
        String url = args[0];
        String user = args[1];
        String password = args[2];
        String prefix = args[3];
        long leaseMillis = Long.parseLong(args[4]);
        Path ready = Path.of(args[5]);
        DataSource dataSource = new DriverManagerDataSource(url, user, password);
        ExecutionStore store = JdbcStores.create(dataSource, new SimpleJsonCodec(), new JdbcStoreConfig(prefix, true));
        AgentClient client = KernelFixture.client(store, new BlockingModel(ready), definition(),
                Duration.ofMillis(leaseMillis), Duration.ZERO);
        AgentSession session = client.open(SessionSpec.of(AGENT_KEY, CALLER));
        RunHandle handle = session.send(Message.of(INPUT));
        append(ready, "SESSION=" + session.sessionId().value());
        append(ready, "RUN=" + handle.runId().value());
        Thread.sleep(Long.MAX_VALUE);
    }

    /**
     * 往就绪文件追加一行并立即落盘。
     *
     * @param file 就绪文件
     * @param line 一行文本
     */
    private static void append(Path file, String line) {
        try {
            Files.writeString(file, line + "\n", StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        } catch (IOException exception) {
            throw new IllegalStateException("写就绪文件失败：" + file, exception);
        }
    }

    /**
     * 父子进程共用的智能体定义，保证配置快照哈希一致。
     *
     * @return 智能体定义
     */
    static AgentDefinition definition() {
        return AgentDefinition.builder()
                .key(AGENT_KEY)
                .systemPrompt("你是助理。")
                .modelChannel(CHANNEL)
                .budget(new Budget(MAX_TURNS, MAX_TOOL_CALLS, TOKEN_BUDGET, WALL_CLOCK))
                .build();
    }

    /**
     * 永不输出的模型：订阅时打印 STARTED，之后一直不送片段，运行线程停在等待里。
     */
    private static final class BlockingModel implements ModelPort {

        /** 就绪文件，订阅时往里追加 STARTED。 */
        private final Path ready;

        /**
         * 用就绪文件构造。
         *
         * @param ready 就绪文件
         */
        BlockingModel(Path ready) {
            this.ready = ready;
        }

        /**
         * 订阅之后不送任何片段，只把 STARTED 追加到就绪文件。接口说明见模型端口。
         *
         * @param request 模型输入
         * @return 片段流
         */
        @Override
        public Flow.Publisher<ModelChunk> stream(ModelRequest request) {
            return subscriber -> {
                subscriber.onSubscribe(new Flow.Subscription() {

                    /**
                     * 申请数不被使用，片段永远不来。
                     *
                     * @param count 申请数
                     */
                    @Override
                    public void request(long count) {
                    }

                    /**
                     * 取消之后仍然不送片段。
                     */
                    @Override
                    public void cancel() {
                    }
                });
                append(ready, "STARTED");
            };
        }
    }
}

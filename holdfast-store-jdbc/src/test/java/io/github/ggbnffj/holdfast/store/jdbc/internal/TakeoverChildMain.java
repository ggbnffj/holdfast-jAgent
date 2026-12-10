package io.github.ggbnffj.holdfast.store.jdbc.internal;

import io.github.ggbnffj.holdfast.AgentClient;
import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.AgentSession;
import io.github.ggbnffj.holdfast.AgentTool;
import io.github.ggbnffj.holdfast.Budget;
import io.github.ggbnffj.holdfast.Message;
import io.github.ggbnffj.holdfast.RunHandle;
import io.github.ggbnffj.holdfast.SessionSpec;
import io.github.ggbnffj.holdfast.ToolOption;
import io.github.ggbnffj.holdfast.ToolParam;
import io.github.ggbnffj.holdfast.internal.runtime.KernelFixture;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.FinishReason;
import io.github.ggbnffj.holdfast.port.ModelChunk;
import io.github.ggbnffj.holdfast.port.ModelPort;
import io.github.ggbnffj.holdfast.port.ModelRequest;
import io.github.ggbnffj.holdfast.port.RiskLevel;
import io.github.ggbnffj.holdfast.port.ToolCall;
import io.github.ggbnffj.holdfast.port.Usage;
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
import java.util.List;
import java.util.concurrent.Flow;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * 杀进程夹具的子进程：用 JDBC 存储建一个会话并受理一个运行，然后停在那里等父进程杀掉。
 *
 * 测试接缝说明：
 * 参数依次是数据库地址、用户名、密码、表前缀、租约毫秒数、就绪文件、模式与标记文件。
 * 模式为 model 时模型永不输出，停在那里等父进程杀掉；模式为 write 时模型发起一次不可重放的写调用，
 * 工具先在标记文件里留一行再长时间不返回，父进程看到标记后杀掉进程。受理成功后把会话标识与
 * 运行标识写进就绪文件，模型被订阅时追加 STARTED，父进程据此知道执行权已经到手。心跳关闭，
 * 所以子进程被杀之后租约一定会过期。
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

    /** 模型永不输出的模式。 */
    static final String MODE_MODEL = "model";

    /** 模型发起一次写调用的模式。 */
    static final String MODE_WRITE = "write";

    /** 模型发起一次需要审批的写调用的模式。 */
    static final String MODE_APPROVAL = "approval";

    /** 写模式的工具名。 */
    static final String TRANSFER_TOOL = "transfer";

    /** 写模式的调用标识。 */
    static final String TRANSFER_CALL_ID = "call-1";

    /** 写模式的参数。 */
    static final String TRANSFER_ARGUMENTS = "{\"amount\":\"100\"}";

    /** 工具进入时写进标记文件的一行。 */
    static final String CALLED = "CALLED";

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
     * @param args 数据库地址、用户名、密码、表前缀、租约毫秒数、就绪文件、模式与标记文件
     * @throws Exception 建连或启动失败
     */
    public static void main(String[] args) throws Exception {
        String url = args[0];
        String user = args[1];
        String password = args[2];
        String prefix = args[3];
        long leaseMillis = Long.parseLong(args[4]);
        Path ready = Path.of(args[5]);
        String mode = args.length > 6 ? args[6] : MODE_MODEL;
        Path marker = args.length > 7 && !args[7].isBlank() ? Path.of(args[7]) : null;
        DataSource dataSource = new DriverManagerDataSource(url, user, password);
        ExecutionStore store = JdbcStores.create(dataSource, new SimpleJsonCodec(), new JdbcStoreConfig(prefix, true));
        AgentClient client;
        AgentDefinition definition;
        if (MODE_WRITE.equals(mode)) {
            definition = writeDefinition();
            client = KernelFixture.client(store, new WriteThenBlockModel(ready), definition,
                    Duration.ofMillis(leaseMillis), Duration.ZERO, new SimpleJsonCodec(),
                    new ChildWriteTool(marker));
        } else if (MODE_APPROVAL.equals(mode)) {
            definition = approvalDefinition();
            client = KernelFixture.client(store, new WriteThenBlockModel(ready), definition,
                    Duration.ofMillis(leaseMillis), Duration.ZERO, new SimpleJsonCodec(),
                    new ChildApprovalTool(marker));
        } else {
            definition = definition();
            client = KernelFixture.client(store, new BlockingModel(ready), definition,
                    Duration.ofMillis(leaseMillis), Duration.ZERO);
        }
        AgentSession session = client.open(SessionSpec.of(AGENT_KEY, CALLER));
        RunHandle handle = session.send(Message.of(INPUT));
        append(ready, "SESSION=" + session.sessionId().value());
        append(ready, "RUN=" + handle.runId().value());
        Thread.sleep(Long.MAX_VALUE);
    }

    /**
     * 审批模式共用的智能体定义：写工具需要人工确认，父进程必须用同一份，配置快照才可能一致。
     *
     * @return 带需要审批写工具的智能体定义
     */
    static AgentDefinition approvalDefinition() {
        return AgentDefinition.builder()
                .key(AGENT_KEY)
                .systemPrompt("你是助理。")
                .modelChannel(CHANNEL)
                .tools(TRANSFER_TOOL)
                .budget(new Budget(MAX_TURNS, MAX_TOOL_CALLS, TOKEN_BUDGET, WALL_CLOCK))
                .build();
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
     * 写模式共用的智能体定义，父进程必须用同一份，配置快照与工具参数结构才可能一致。
     *
     * @return 带写工具的智能体定义
     */
    static AgentDefinition writeDefinition() {
        return AgentDefinition.builder()
                .key(AGENT_KEY)
                .systemPrompt("你是助理。")
                .modelChannel(CHANNEL)
                .tools(TRANSFER_TOOL)
                .budget(new Budget(MAX_TURNS, MAX_TOOL_CALLS, TOKEN_BUDGET, WALL_CLOCK))
                .build();
    }

    /**
     * 子进程的免确认写工具：一进入就往标记文件里写一行，然后长时间不返回，等父进程杀掉进程。
     */
    static final class ChildWriteTool {

        /** 标记文件。 */
        private final Path marker;

        /**
         * 用标记文件构造。
         *
         * @param marker 标记文件
         */
        ChildWriteTool(Path marker) {
            this.marker = marker;
        }

        /**
         * 写一行标记后挂起，模拟已经发出但没有结果的写调用。
         *
         * @param amount 金额
         * @return 不会返回
         * @throws InterruptedException 进程被中断
         */
        @AgentTool(name = TRANSFER_TOOL, description = "转账", riskLevel = RiskLevel.WRITE,
                requiresApproval = ToolOption.DISABLED)
        public String transfer(@ToolParam(value = "金额", name = "amount") String amount)
                throws InterruptedException {
            append(marker, CALLED);
            Thread.sleep(Long.MAX_VALUE);
            return "transferred:" + amount;
        }
    }

    /**
     * 审批模式的写工具：默认需要人工确认，审批期间不会进入方法体。
     */
    static final class ChildApprovalTool {

        /** 标记文件。 */
        private final Path marker;

        /**
         * 用标记文件构造。
         *
         * @param marker 标记文件
         */
        ChildApprovalTool(Path marker) {
            this.marker = marker;
        }

        /**
         * 被真正执行时留下痕迹。
         *
         * @param amount 金额
         * @return 转账结果
         */
        @AgentTool(name = TRANSFER_TOOL, description = "转账", riskLevel = RiskLevel.WRITE)
        public String transfer(@ToolParam(value = "金额", name = "amount") String amount) {
            append(marker, CALLED);
            return "transferred:" + amount;
        }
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

    /**
     * 只发起一次写调用的模型：第一次订阅吐出工具调用并完成，之后的订阅永远不送片段。
     */
    private static final class WriteThenBlockModel implements ModelPort {

        /** 就绪文件，第一次订阅时往里追加 STARTED。 */
        private final Path ready;

        /** 是否已经吐出过工具调用。 */
        private final AtomicBoolean first = new AtomicBoolean(true);

        /**
         * 用就绪文件构造。
         *
         * @param ready 就绪文件
         */
        WriteThenBlockModel(Path ready) {
            this.ready = ready;
        }

        /**
         * 第一次订阅吐出写调用，之后不送任何片段。接口说明见模型端口。
         *
         * @param request 模型输入
         * @return 片段流
         */
        @Override
        public Flow.Publisher<ModelChunk> stream(ModelRequest request) {
            if (!first.compareAndSet(true, false)) {
                return subscriber -> subscriber.onSubscribe(new Flow.Subscription() {

                    /**
                     * 片段永远不来。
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
            }
            append(ready, "STARTED");
            List<ModelChunk> chunks = List.of(
                    new ModelChunk.ToolCallRequest(new ToolCall(TRANSFER_CALL_ID, TRANSFER_TOOL,
                            TRANSFER_ARGUMENTS)),
                    new ModelChunk.Completed(Usage.NONE, FinishReason.TOOL_CALLS));
            return subscriber -> subscriber.onSubscribe(new Flow.Subscription() {

                /** 是否已经吐完。 */
                private boolean done;

                /**
                 * 一次把脚本片段全部吐出并完成。
                 *
                 * @param count 申请数
                 */
                @Override
                public void request(long count) {
                    if (done) {
                        return;
                    }
                    done = true;
                    for (ModelChunk chunk : chunks) {
                        subscriber.onNext(chunk);
                    }
                    subscriber.onComplete();
                }

                /**
                 * 取消之后不再吐片段。
                 */
                @Override
                public void cancel() {
                    done = true;
                }
            });
        }
    }
}

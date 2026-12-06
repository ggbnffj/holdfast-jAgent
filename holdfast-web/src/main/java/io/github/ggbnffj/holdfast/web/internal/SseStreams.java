package io.github.ggbnffj.holdfast.web.internal;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.ggbnffj.holdfast.AgentClient;
import io.github.ggbnffj.holdfast.AgentSession;
import io.github.ggbnffj.holdfast.TelemetryEmitter;
import io.github.ggbnffj.holdfast.port.RunRecord;
import jakarta.servlet.ServletOutputStream;
import jakarta.servlet.http.HttpServletResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

/**
 * SSE 连接的入口：设置流式响应头，为每条连接建一个有界队列，并在共享的轮询线程上兜底补发。
 *
 * 职责说明：
 * 每条连接各自有一把有界队列与一个写出线程（就是处理这条请求的线程），轮询任务共享一个小调度器。
 * 响应带禁止缓冲的头，适配反向代理；连接结束或断开时取消轮询与实时订阅。本类只在启用内置端点时创建，
 * 关闭时随自动装配一起不出现。
 *
 * 约束说明：
 * 轮询间隔必须为正；调度器只做条目读取与入队，不做网络写。连接结束时调度器关闭，重复调用无副作用。
 *
 * @author liushuo
 * @date 2026/12/06
 */
public final class SseStreams implements AutoCloseable {

    /** 连接日志。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(SseStreams.class);

    /** 连接在提交响应后异常结束时记录的说明。 */
    private static final String CONNECTION_FAILED = "SSE 连接异常结束，客户端可以带游标重连";

    /** 每个连接最多缓冲多少个待发事件。 */
    private static final int QUEUE_CAPACITY = 128;

    /** 轮询线程数，少量连接共用。 */
    private static final int POLL_THREADS = 2;

    /** 轮询线程名前缀。 */
    private static final String THREAD_NAME_PREFIX = "holdfast-sse-poll-";

    /** 轮询线程序号。 */
    private static final AtomicInteger THREAD_SEQUENCE = new AtomicInteger();

    /** 构造线程的方法引用，统一交给下面的工厂命名。 */
    private static final Function<Runnable, Thread> THREAD_CREATOR = Thread::new;

    /** 轮询线程工厂：守护线程，不阻止宿主进程退出。 */
    private static final ThreadFactory THREAD_FACTORY = runnable -> {
        Thread thread = THREAD_CREATOR.apply(runnable);
        thread.setName(THREAD_NAME_PREFIX + THREAD_SEQUENCE.incrementAndGet());
        thread.setDaemon(true);
        return thread;
    };

    /** 流式响应的内容类型。 */
    private static final String CONTENT_TYPE = "text/event-stream";

    /** 禁止代理与浏览器缓存的响应头。 */
    private static final String CACHE_CONTROL = "Cache-Control";

    /** 禁止反向代理缓冲的响应头。 */
    private static final String NO_BUFFER = "X-Accel-Buffering";

    /** 事件编码器。 */
    private final SseEventEncoder encoder;

    /** 轮询调度器。 */
    private final ScheduledExecutorService scheduler;

    /** 轮询间隔。 */
    private final Duration pollInterval;

    /** 遥测发射器。 */
    private final TelemetryEmitter telemetry;

    /**
     * 用 JSON 编码器、轮询间隔与遥测发射器构造。
     *
     * @param mapper       JSON 编码器
     * @param pollInterval 轮询间隔，必须是正数
     * @param telemetry    遥测发射器
     */
    public SseStreams(ObjectMapper mapper, Duration pollInterval, TelemetryEmitter telemetry) {
        Objects.requireNonNull(mapper, "JSON 编码器不能为空");
        Objects.requireNonNull(pollInterval, "轮询间隔不能为空");
        if (pollInterval.isZero() || pollInterval.isNegative()) {
            throw new IllegalArgumentException("轮询间隔必须是正数，实际是 " + pollInterval);
        }
        this.encoder = new SseEventEncoder(mapper);
        this.pollInterval = pollInterval;
        this.telemetry = telemetry == null ? TelemetryEmitter.NONE : telemetry;
        ScheduledThreadPoolExecutor executor = new ScheduledThreadPoolExecutor(POLL_THREADS, THREAD_FACTORY);
        executor.setRemoveOnCancelPolicy(true);
        this.scheduler = executor;
    }

    /**
     * 开一条 SSE 连接，阻塞到运行结束、连接断开或出错。
     *
     * @param client   内核门面
     * @param session  会话
     * @param run      运行记录
     * @param afterSeq 初始游标
     * @param response 响应
     * @throws IOException 写出失败
     */
    public void stream(AgentClient client, AgentSession session, RunRecord run, long afterSeq,
            HttpServletResponse response) throws IOException {
        ServletOutputStream output = configure(response);
        SseConnection connection = new SseConnection(client, session, run, afterSeq,
                new SseOutboundQueue(QUEUE_CAPACITY), encoder, scheduler, pollInterval, output, telemetry);
        try {
            connection.run();
        } catch (RuntimeException exception) {
            LOGGER.warn(CONNECTION_FAILED, exception);
        }
    }

    /**
     * 关闭轮询调度器。重复调用无副作用。
     */
    @Override
    public void close() {
        scheduler.shutdownNow();
    }

    /**
     * 设置流式响应头并取出输出流。
     *
     * @param response 响应
     * @return 输出流
     * @throws IOException 取输出流失败
     */
    private static ServletOutputStream configure(HttpServletResponse response) throws IOException {
        response.setStatus(HttpServletResponse.SC_OK);
        response.setContentType(CONTENT_TYPE);
        response.setCharacterEncoding(StandardCharsets.UTF_8.name());
        response.setHeader(CACHE_CONTROL, "no-cache");
        response.setHeader(NO_BUFFER, "no");
        ServletOutputStream output = response.getOutputStream();
        response.flushBuffer();
        return output;
    }
}

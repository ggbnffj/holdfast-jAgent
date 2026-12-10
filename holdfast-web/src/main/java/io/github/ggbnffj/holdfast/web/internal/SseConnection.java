package io.github.ggbnffj.holdfast.web.internal;

import io.github.ggbnffj.holdfast.AgentClient;
import io.github.ggbnffj.holdfast.AgentEvent;
import io.github.ggbnffj.holdfast.AgentSession;
import io.github.ggbnffj.holdfast.RunOutcome;
import io.github.ggbnffj.holdfast.TelemetryEmitter;
import io.github.ggbnffj.holdfast.TelemetryEvent;
import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.EntryPayload;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.RunStatus;
import jakarta.servlet.ServletOutputStream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.concurrent.Flow;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

/**
 * 一条 SSE 连接：先补发游标之后的条目，再接本实例的实时事件，并用轮询兜底跨实例与丢失的广播。
 *
 * 职责说明：
 * 连接只做三件事：把条目翻译成事件放进有界队列，把本实例的实时事件放进同一个队列，在写出线程上序列化并发送。
 * 运行线程与轮询线程只入队，不写网络；队列满时按文本增量可丢、持久事件断开重连的规则处理。
 * 运行进入终态、条目读完、终态事件送出后连接正常结束。
 *
 * 约束说明：
 * 断线补发与轮询都从条目存储读，游标是「会话标识:顺序号」。本实例不持有的运行不会收到实时事件，
 * 但轮询仍能补发持久事件；文本增量可以丢。客户端断开时写出抛异常，连接在收尾里取消订阅与轮询。
 *
 * @author liushuo
 * @date 2026/12/06
 */
final class SseConnection {

    /** 连接日志。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(SseConnection.class);

    /** 轮询读取条目失败时的说明。 */
    private static final String POLL_FAILED = "SSE 连接轮询条目失败，已断开";

    /** 实时事件流异常时的说明。 */
    private static final String LIVE_FAILED = "SSE 连接订阅实时事件失败，改由轮询兜底";

    /** 轮询任务被拒绝时的说明。 */
    private static final String POLL_REJECTED = "SSE 轮询任务被拒绝，已断开";

    /** 订阅实时事件失败时的说明。 */
    private static final String SUBSCRIBE_FAILED = "SSE 连接无法订阅实时事件，改由轮询兜底";

    /** 内置端点进入内核的门面。 */
    private final AgentClient client;

    /** 会话，用于读条目。 */
    private final AgentSession session;

    /** 这条连接对应的运行。 */
    private final RunRecord run;

    /** 初始游标：只补发顺序号大于它的条目。 */
    private final long afterSeq;

    /** 有界发送队列。 */
    private final SseOutboundQueue queue;

    /** 事件编码器。 */
    private final SseEventEncoder encoder;

    /** 轮询调度器。 */
    private final ScheduledExecutorService scheduler;

    /** 轮询间隔。 */
    private final Duration pollInterval;

    /** 连接的响应输出。 */
    private final ServletOutputStream output;

    /** 遥测发射器。 */
    private final TelemetryEmitter telemetry;

    /** 保护投递状态、游标与实时订阅的锁。 */
    private final Object deliveryLock = new Object();

    /** 调用标识到工具名的映射，补发工具结果时用来还原工具名。 */
    private final Map<String, String> toolNames = new HashMap<>();

    /** 已经从条目存储读到的最大顺序号。 */
    private long readSeq;

    /** 已经投递或跳过的最大持久事件顺序号，用来去重。 */
    private long deliveredSeq;

    /** 连接关闭或断开时置为 true。 */
    private boolean closed;

    /** 这次连接里是否已经送出运行的终态事件。 */
    private boolean runFinished;

    /** 最新的助手回复文本，构造终态事件时使用。 */
    private String assistantText = "";

    /** 实时事件订阅的凭证。 */
    private Flow.Subscription liveSubscription;

    /** 轮询任务的句柄。 */
    private ScheduledFuture<?> polling;

    /**
     * 用门面、会话、运行与输出构造一条连接。
     *
     * @param client       内核门面
     * @param session      会话
     * @param run          运行记录
     * @param afterSeq     初始游标
     * @param queue        有界发送队列
     * @param encoder      事件编码器
     * @param scheduler    轮询调度器
     * @param pollInterval 轮询间隔
     * @param output       响应输出
     * @param telemetry    遥测发射器
     */
    SseConnection(AgentClient client, AgentSession session, RunRecord run, long afterSeq, SseOutboundQueue queue,
            SseEventEncoder encoder, ScheduledExecutorService scheduler, Duration pollInterval,
            ServletOutputStream output, TelemetryEmitter telemetry) {
        this.client = client;
        this.session = session;
        this.run = run;
        this.afterSeq = afterSeq;
        this.queue = queue;
        this.encoder = encoder;
        this.scheduler = scheduler;
        this.pollInterval = pollInterval;
        this.output = output;
        this.telemetry = telemetry;
        this.readSeq = afterSeq;
        this.deliveredSeq = afterSeq;
    }

    /**
     * 跑完这条连接：补发、订阅、轮询、写出，直到运行结束或客户端断开。
     *
     * @throws IOException 写出失败，通常是客户端断开
     */
    void run() throws IOException {
        try {
            deliverEntries(session.entries(afterSeq));
            subscribe();
            polling = scheduler.scheduleWithFixedDelay(this::pollSafely, pollInterval.toNanos(),
                    pollInterval.toNanos(), TimeUnit.NANOSECONDS);
            pollSafely();
            write();
        } finally {
            release();
        }
    }

    /**
     * 订阅本实例的实时事件。运行不在本实例时收到一个立即结束的空流，轮询照常继续。
     */
    private void subscribe() {
        try {
            client.events(run.runId()).subscribe(new LiveSubscriber());
        } catch (RuntimeException exception) {
            LOGGER.warn(SUBSCRIBE_FAILED, exception);
            schedulePoll();
        }
    }

    /**
     * 轮询一次；失败时断开连接，让客户端带游标重连。
     */
    private void pollSafely() {
        try {
            poll();
        } catch (RuntimeException exception) {
            LOGGER.warn(POLL_FAILED, exception);
            finish();
        }
    }

    /**
     * 读游标之后的条目，并在运行进入终态时收尾。存储读取在投递锁外完成，避免拖慢实时事件的分发。
     */
    private void poll() {
        long cursor;
        synchronized (deliveryLock) {
            if (closed) {
                return;
            }
            cursor = readSeq;
        }
        List<Entry> entries = session.entries(cursor);
        RunRecord current;
        try {
            current = client.run(run.runId());
        } catch (NoSuchElementException exception) {
            finish();
            return;
        }
        List<Entry> tail = List.of();
        String fallbackText = "";
        if (current.status().terminal()) {
            long next = cursor;
            for (Entry entry : entries) {
                next = Math.max(next, entry.seq());
            }
            tail = session.entries(next);
            synchronized (deliveryLock) {
                fallbackText = assistantText;
            }
            if (fallbackText.isEmpty()) {
                fallbackText = lastAssistantText();
            }
        }
        synchronized (deliveryLock) {
            if (closed) {
                return;
            }
            deliverEntriesLocked(entries);
            deliverEntriesLocked(tail);
            if (assistantText.isEmpty()) {
                assistantText = fallbackText;
            }
            if (!current.status().terminal()) {
                return;
            }
            if (current.status() == RunStatus.CANCELLED && !runFinished) {
                RunOutcome outcome = new RunOutcome(current.runId(), current.sessionId(), current.status(),
                        current.finishCause(), assistantText, current.usage());
                queue.offerOther(new AgentEvent.RunCancelled(current.sessionId(), current.runId(), outcome));
                runFinished = true;
            }
            finishLocked();
        }
    }

    /**
     * 从会话的全部条目里找这个运行的最后一条助手回复，供游标已越过回复时构造终态事件。
     *
     * @return 助手回复文本，没有时为空串
     */
    private String lastAssistantText() {
        String text = "";
        for (Entry entry : session.entries(0L)) {
            if (entry.runId().equals(run.runId())
                    && entry.payload() instanceof EntryPayload.AssistantMessage message) {
                text = message.text();
            }
        }
        return text;
    }

    /**
     * 补发一批条目。
     *
     * @param entries 条目
     */
    private void deliverEntries(List<Entry> entries) {
        synchronized (deliveryLock) {
            deliverEntriesLocked(entries);
        }
    }

    /**
     * 补发一批条目。调用方必须持有投递锁。
     *
     * @param entries 条目
     */
    private void deliverEntriesLocked(List<Entry> entries) {
        for (Entry entry : entries) {
            if (closed) {
                return;
            }
            if (entry.seq() <= readSeq) {
                continue;
            }
            readSeq = entry.seq();
            if (!entry.runId().equals(run.runId())) {
                continue;
            }
            if (entry.payload() instanceof EntryPayload.AssistantMessage message) {
                assistantText = message.text();
            }
            if (entry.payload() instanceof EntryPayload.ToolCallRequest call) {
                toolNames.put(call.callId(), call.toolName());
            }
            AgentEvent event = SseEntryEvents.toEvent(entry, toolNames, assistantText);
            if (event == null) {
                continue;
            }
            if (event instanceof AgentEvent.Persistent persistent) {
                if (persistent.seq() <= deliveredSeq) {
                    continue;
                }
                deliveredSeq = persistent.seq();
                if (!queue.offerPersistent(persistent)) {
                    closed = true;
                    return;
                }
                if (persistent instanceof AgentEvent.RunCompleted || persistent instanceof AgentEvent.RunFailed) {
                    runFinished = true;
                }
            } else {
                queue.offerOther(event);
                if (event instanceof AgentEvent.RunCancelled) {
                    runFinished = true;
                }
            }
        }
    }

    /**
     * 投递一个实时事件；持久事件按顺序号去重，文本增量直接入队。
     *
     * @param event 实时事件
     */
    private void deliverLive(AgentEvent event) {
        synchronized (deliveryLock) {
            if (closed) {
                return;
            }
            if (event instanceof AgentEvent.Persistent persistent) {
                if (persistent.seq() <= deliveredSeq) {
                    return;
                }
                deliveredSeq = persistent.seq();
                if (event instanceof AgentEvent.MessageCompleted completed) {
                    assistantText = completed.text();
                }
                if (!queue.offerPersistent(persistent)) {
                    closed = true;
                    return;
                }
                if (persistent instanceof AgentEvent.RunCompleted || persistent instanceof AgentEvent.RunFailed) {
                    runFinished = true;
                }
            } else if (event instanceof AgentEvent.MessageDelta delta) {
                queue.offerDelta(delta);
            } else {
                queue.offerOther(event);
                if (event instanceof AgentEvent.RunCancelled) {
                    runFinished = true;
                }
            }
        }
    }

    /**
     * 写出线程：从队列取事件，编码并发送，直到队列结束。
     *
     * @throws IOException 写出失败
     */
    private void write() throws IOException {
        while (true) {
            AgentEvent event;
            try {
                event = queue.take();
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
                return;
            }
            if (event == null) {
                return;
            }
            output.write(encoder.encode(event).getBytes(StandardCharsets.UTF_8));
            output.flush();
        }
    }

    /**
     * 收尾：取消轮询与实时订阅，结束队列并记录丢弃事件的遥测。
     */
    private void release() {
        ScheduledFuture<?> task;
        Flow.Subscription subscription;
        synchronized (deliveryLock) {
            closed = true;
            task = polling;
            subscription = liveSubscription;
        }
        if (task != null) {
            task.cancel(false);
        }
        if (subscription != null) {
            subscription.cancel();
        }
        queue.finish();
        logDropped();
    }

    /**
     * 在投递锁内收尾。
     */
    private void finishLocked() {
        closed = true;
        queue.finish();
    }

    /**
     * 收尾连接。
     */
    private void finish() {
        synchronized (deliveryLock) {
            finishLocked();
        }
    }

    /**
     * 立即安排一次轮询，用于实时流完成或出错后的终态确认。
     */
    private void schedulePoll() {
        try {
            scheduler.execute(this::pollSafely);
        } catch (RuntimeException exception) {
            LOGGER.warn(POLL_REJECTED, exception);
            finish();
        }
    }

    /**
     * 收到广播唤醒：立即安排一次补读。连接已经关闭时是无操作。
     */
    void wake() {
        boolean open;
        synchronized (deliveryLock) {
            open = !closed;
        }
        if (open) {
            schedulePoll();
        }
    }

    /**
     * 记录这次连接丢弃的事件数，供遥测适配器转成指标。
     */
    private void logDropped() {
        long droppedDeltas = queue.droppedDeltas();
        long droppedOther = queue.droppedOther();
        long droppedPersistent = queue.droppedPersistent();
        long total = droppedDeltas + droppedOther + droppedPersistent;
        if (total > 0L) {
            telemetry.emit(new TelemetryEvent.EventsDropped("sse", total));
        }
    }

    /**
     * 实时事件的订阅者：只把事件交给连接，投递失败由队列与收尾处理。
     */
    private final class LiveSubscriber implements Flow.Subscriber<AgentEvent> {

        /**
         * 保存订阅凭证并申请全部事件；连接已经关闭时直接取消。
         *
         * @param subscription 订阅凭证
         */
        @Override
        public void onSubscribe(Flow.Subscription subscription) {
            boolean cancelled;
            synchronized (deliveryLock) {
                cancelled = closed;
                if (!cancelled) {
                    liveSubscription = subscription;
                }
            }
            if (cancelled) {
                subscription.cancel();
            } else {
                subscription.request(Long.MAX_VALUE);
            }
        }

        /**
         * 投递一个实时事件。
         *
         * @param event 事件
         */
        @Override
        public void onNext(AgentEvent event) {
            deliverLive(event);
        }

        /**
         * 实时流出错时改由轮询兜底，并确认终态。
         *
         * @param throwable 错误
         */
        @Override
        public void onError(Throwable throwable) {
            LOGGER.warn(LIVE_FAILED, throwable);
            schedulePoll();
        }

        /**
         * 实时流结束后确认终态。
         */
        @Override
        public void onComplete() {
            schedulePoll();
        }
    }
}

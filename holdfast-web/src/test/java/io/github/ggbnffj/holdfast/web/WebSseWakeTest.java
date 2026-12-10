package io.github.ggbnffj.holdfast.web;

import io.github.ggbnffj.holdfast.AgentClient;
import io.github.ggbnffj.holdfast.AgentEvent;
import io.github.ggbnffj.holdfast.AgentSession;
import io.github.ggbnffj.holdfast.SessionSpec;
import io.github.ggbnffj.holdfast.port.ConfigSnapshotHash;
import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.EntryPayload;
import io.github.ggbnffj.holdfast.port.EventBroadcast;
import io.github.ggbnffj.holdfast.port.FinishCause;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.SessionId;
import io.github.ggbnffj.holdfast.port.Usage;
import io.github.ggbnffj.holdfast.webapp.WebTestApplication;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Flow;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * SSE 由 Redis 广播唤醒的契约：广播只带会话标识与顺序号，连接被唤醒后仍从条目存储补读；重复与乱序信号不会重复输出。
 *
 * 测试接缝说明：
 * 轮询间隔特意设成十秒，远大于用例等待时间，因此条目能出现只能归因于广播唤醒。假广播只保存监听器并记录信号，
 * 不传递任何正文；条目与运行状态由 Mockito 替身逐例编排。内核实时事件流刻意不结束，避免它触发额外补读。
 *
 * @author liushuo
 * @date 2026/12/10
 */
@SpringBootTest(classes = WebTestApplication.class, webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {"holdfast.web.enabled=true", "holdfast.events.poll-interval=10s"})
@Import({WebSseWakeTest.CallerConfiguration.class, WebSseWakeTest.BroadcastConfiguration.class})
class WebSseWakeTest {

    private static final String CALLER = "alice";
    private static final String CALLER_HEADER = "X-Caller";
    private static final SessionId SESSION_ID = new SessionId("s1");
    private static final RunId RUN_ID = new RunId("r1");
    private static final ConfigSnapshotHash CONFIG_HASH = new ConfigSnapshotHash("hash-1");
    private static final Usage USAGE = new Usage(5, 8);
    private static final Instant CREATED_AT = Instant.parse("2026-12-10T00:00:00Z");
    private static final Instant FINISHED_AT = CREATED_AT.plusSeconds(3);
    private static final String STORED_REPLY = "来自条目存储的答复";
    private static final long WAIT_SECONDS = 5L;

    @LocalServerPort
    private int port;

    @MockBean
    private AgentClient client;

    @Autowired
    private FakeBroadcast broadcast;

    private final AgentSession session = mock(AgentSession.class);

    private final HttpClient http = HttpClient.newHttpClient();

    private final AtomicInteger reads = new AtomicInteger();

    private volatile RunRecord run;

    private volatile List<Entry> entries;

    @BeforeEach
    void setUp() {
        reads.set(0);
        broadcast.reset();
        when(client.open(any(SessionSpec.class))).thenReturn(session);
        when(session.sessionId()).thenReturn(SESSION_ID);
        when(client.run(RUN_ID)).thenAnswer(invocation -> run);
        when(client.events(RUN_ID)).thenAnswer(invocation -> idle());
        when(session.entries(anyLong())).thenAnswer(invocation -> {
            long afterSeq = invocation.getArgument(0);
            List<Entry> current = entries;
            List<Entry> result = current.stream().filter(entry -> entry.seq() > afterSeq).toList();
            reads.incrementAndGet();
            return result;
        });
        run = runningRecord();
        entries = List.of(started(1L));
    }

    /**
     * 广播一个 sessionId+seq 后，连接立即从条目存储补读出后续条目，而不是把信号当成正文。
     *
     * @throws Exception 等待流结束时出错
     */
    @Test
    void shouldWakeAndReadEntriesFromStorage() throws Exception {
        broadcast.awaitSubscribed();
        CompletableFuture<HttpResponse<String>> future = http.sendAsync(request(),
                HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        awaitReads();

        entries = List.of(started(1L), assistant(2L), finished(3L));
        run = completedRecord();
        broadcast.emit(SESSION_ID.value(), 2L);

        HttpResponse<String> response = future.get(WAIT_SECONDS, TimeUnit.SECONDS);
        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.body()).contains("id: s1:2", "id: s1:3", "event: RunCompleted", STORED_REPLY);
        assertThat(broadcast.signals()).containsExactly(new EventBroadcast.Signal("s1", 2L));
    }

    /**
     * 重复与乱序的信号（先 3 再 2 再 3）不会重复输出同一条条目，补读仍按存储顺序进行。
     *
     * @throws Exception 等待流结束时出错
     */
    @Test
    void shouldNotDuplicateEntriesWhenSignalsRepeatOrArriveOutOfOrder() throws Exception {
        broadcast.awaitSubscribed();
        CompletableFuture<HttpResponse<String>> future = http.sendAsync(request(),
                HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        awaitReads();

        entries = List.of(started(1L), assistant(2L), finished(3L));
        run = completedRecord();
        broadcast.emit(SESSION_ID.value(), 3L);
        broadcast.emit(SESSION_ID.value(), 2L);
        broadcast.emit(SESSION_ID.value(), 3L);

        HttpResponse<String> response = future.get(WAIT_SECONDS, TimeUnit.SECONDS);
        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(occurrences(response.body(), "id: s1:2")).isEqualTo(1);
        assertThat(occurrences(response.body(), "id: s1:3")).isEqualTo(1);
    }

    /**
     * 等待连接完成首轮读取与立即轮询；此后只有广播能触发下一次补读。
     *
     * @throws InterruptedException 等待被中断
     */
    private void awaitReads() throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(WAIT_SECONDS);
        while (System.nanoTime() < deadline && reads.get() < 2) {
            Thread.onSpinWait();
        }
        assertThat(reads.get()).isGreaterThanOrEqualTo(2);
    }

    /**
     * 统计子串出现次数。
     *
     * @param text   文本
     * @param needle 子串
     * @return 次数
     */
    private static int occurrences(String text, String needle) {
        int count = 0;
        int index = text.indexOf(needle);
        while (index >= 0) {
            count++;
            index = text.indexOf(needle, index + needle.length());
        }
        return count;
    }

    private HttpRequest request() {
        return HttpRequest.newBuilder()
                .uri(URI.create("http://127.0.0.1:" + port + "/agent/runs/r1/events"))
                .timeout(Duration.ofSeconds(10L))
                .header(CALLER_HEADER, CALLER)
                .GET()
                .build();
    }

    private static RunRecord completedRecord() {
        return new RunRecord(RUN_ID, SESSION_ID, RunStatus.COMPLETED, CALLER, null, CONFIG_HASH, "问题",
                FinishCause.GOAL_REACHED, 1, 0, USAGE, CREATED_AT, FINISHED_AT);
    }

    private static RunRecord runningRecord() {
        return new RunRecord(RUN_ID, SESSION_ID, RunStatus.RUNNING, CALLER, null, CONFIG_HASH, "问题",
                null, 0, 0, Usage.NONE, CREATED_AT, null);
    }

    private static Entry started(long seq) {
        return new Entry(SESSION_ID, RUN_ID, seq, 0, new EntryPayload.RunStarted(CONFIG_HASH));
    }

    private static Entry assistant(long seq) {
        return new Entry(SESSION_ID, RUN_ID, seq, 1, new EntryPayload.AssistantMessage(STORED_REPLY, USAGE));
    }

    private static Entry finished(long seq) {
        return new Entry(SESSION_ID, RUN_ID, seq, 1,
                new EntryPayload.RunFinished(RunStatus.COMPLETED, FinishCause.GOAL_REACHED, USAGE));
    }

    /**
     * 不结束也不发事件的实时流：避免它触发额外补读，保证条目只可能由广播唤醒后读出。
     *
     * @return 实时事件流
     */
    private static Flow.Publisher<AgentEvent> idle() {
        return subscriber -> subscriber.onSubscribe(new Flow.Subscription() {

            /**
             * 不发出任何事件。
             *
             * @param count 申请的事件数
             */
            @Override
            public void request(long count) {
            }

            /**
             * 取消订阅。
             */
            @Override
            public void cancel() {
            }
        });
    }

    /**
     * 给测试宿主提供假广播的调用者解析。
     */
    @TestConfiguration
    static class CallerConfiguration {

        /**
         * 读请求头的调用者解析扩展点。
         *
         * @return 调用者解析
         */
        @Bean
        CallerResolver callerResolver() {
            return request -> request.getHeader(CALLER_HEADER);
        }
    }

    /**
     * 注册一个可观测的假广播，SseStreams 会自动订阅它。
     */
    @TestConfiguration
    static class BroadcastConfiguration {

        /**
         * 假广播。
         *
         * @return 假广播
         */
        @Bean
        FakeBroadcast fakeBroadcast() {
            return new FakeBroadcast();
        }
    }

    /**
     * 假广播：只记录监听器与信号，不携带任何条目正文。
     */
    static final class FakeBroadcast implements EventBroadcast {

        /** 订阅监听器。 */
        private final List<Consumer<Signal>> listeners = new CopyOnWriteArrayList<>();

        /** 发出的信号。 */
        private final List<Signal> signals = new CopyOnWriteArrayList<>();

        /** 订阅建立闩。 */
        private final CountDownLatch subscribed = new CountDownLatch(1);

        /**
         * 发出一个信号。
         *
         * @param sessionId 会话标识
         * @param seq       顺序号
         */
        void emit(String sessionId, long seq) {
            Signal signal = new Signal(sessionId, seq);
            signals.add(signal);
            for (Consumer<Signal> listener : listeners) {
                listener.accept(signal);
            }
        }

        /**
         * 已经发出的信号。
         *
         * @return 信号列表
         */
        List<Signal> signals() {
            return List.copyOf(signals);
        }

        /**
         * 清空已发出的信号，避免用例之间互相影响。监听器保留。
         */
        void reset() {
            signals.clear();
        }

        /**
         * 发布信号，行为与广播一致。
         *
         * @param sessionId 会话标识
         * @param seq       顺序号
         */
        @Override
        public void publish(String sessionId, long seq) {
            emit(sessionId, seq);
        }

        /**
         * 记录监听器。
         *
         * @param listener 信号监听器
         * @return 取消订阅凭据
         */
        @Override
        public AutoCloseable subscribe(Consumer<Signal> listener) {
            listeners.add(listener);
            subscribed.countDown();
            return () -> listeners.remove(listener);
        }

        /**
         * 等待订阅建立。
         *
         * @throws InterruptedException 等待被中断
         */
        void awaitSubscribed() throws InterruptedException {
            assertThat(subscribed.await(WAIT_SECONDS, TimeUnit.SECONDS)).isTrue();
        }

        /**
         * 关闭广播。
         */
        @Override
        public void close() {
            listeners.clear();
        }
    }
}

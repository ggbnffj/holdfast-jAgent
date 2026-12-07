package io.github.ggbnffj.holdfast.web;

import io.github.ggbnffj.holdfast.AgentClient;
import io.github.ggbnffj.holdfast.AgentEvent;
import io.github.ggbnffj.holdfast.AgentSession;
import io.github.ggbnffj.holdfast.SessionSpec;
import io.github.ggbnffj.holdfast.port.ConfigSnapshotHash;
import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.EntryPayload;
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
import java.util.NoSuchElementException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Flow;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * SSE 事件流与断线续传的对外契约：事件标识、补发、轮询兜底、实时推送、响应头与错误映射。
 *
 * 测试接缝说明：
 * 跑在内嵌 Tomcat 上，用 JDK 的 HTTP 客户端真实读取流。内核门面用 Mockito 替身，条目与运行状态可逐例编排；
 * 实时事件用一个同步发布者模拟，避免依赖真实时延。轮询兜底用 50 毫秒间隔的独立上下文验证。
 *
 * @author liushuo
 * @date 2026/12/06
 */
@SpringBootTest(classes = WebTestApplication.class, webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {"holdfast.web.enabled=true", "holdfast.events.poll-interval=50ms"})
@Import(WebSseTest.HeaderCallerConfiguration.class)
class WebSseTest {

    private static final String CALLER = "alice";
    private static final String CALLER_HEADER = "X-Caller";
    private static final String LAST_EVENT_ID = "Last-Event-ID";
    private static final String QUESTION = "问题";
    private static final SessionId SESSION_ID = new SessionId("s1");
    private static final RunId RUN_ID = new RunId("r1");
    private static final ConfigSnapshotHash CONFIG_HASH = new ConfigSnapshotHash("hash-1");
    private static final Usage USAGE = new Usage(5, 8);
    private static final Instant CREATED_AT = Instant.parse("2026-12-06T00:00:00Z");
    private static final Instant FINISHED_AT = CREATED_AT.plusSeconds(3);
    private static final long WAIT_SECONDS = 5L;

    @LocalServerPort
    private int port;

    @MockBean
    private AgentClient client;

    private final AgentSession session = mock(AgentSession.class);

    private final HttpClient http = HttpClient.newHttpClient();

    private final AtomicReference<RunRecord> run = new AtomicReference<>();

    private final AtomicReference<List<Entry>> entries = new AtomicReference<>(List.of());

    private final AtomicReference<Flow.Publisher<AgentEvent>> live = new AtomicReference<>(completed());

    @BeforeEach
    void setUp() {
        when(client.open(any(SessionSpec.class))).thenReturn(session);
        when(session.sessionId()).thenReturn(SESSION_ID);
        when(client.run(RUN_ID)).thenAnswer(invocation -> run.get());
        when(client.events(RUN_ID)).thenAnswer(invocation -> live.get());
        when(session.entries(anyLong())).thenAnswer(invocation -> {
            long afterSeq = invocation.getArgument(0);
            return entries.get().stream().filter(entry -> entry.seq() > afterSeq).toList();
        });
        run.set(completedRecord());
        entries.set(List.of(started(1L), assistant(2L), finished(3L)));
        live.set(completed());
    }

    @Test
    void shouldReplayEntriesWithCursorIdsAndNoBufferHeaders() throws Exception {
        HttpResponse<String> response = sse(null, CALLER);

        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.headers().firstValue("content-type").orElse("")).startsWith("text/event-stream");
        assertThat(response.headers().firstValue("cache-control").orElse("")).isEqualTo("no-cache");
        assertThat(response.headers().firstValue("x-accel-buffering").orElse("")).isEqualTo("no");
        String body = response.body();
        assertThat(body).contains("id: s1:1", "event: RunStarted");
        assertThat(body).contains("id: s1:2", "event: MessageCompleted");
        assertThat(body).contains("id: s1:3", "event: RunCompleted");
        assertThat(body.indexOf("id: s1:1")).isLessThan(body.indexOf("id: s1:2"));
        assertThat(body.indexOf("id: s1:2")).isLessThan(body.indexOf("id: s1:3"));
    }

    @Test
    void shouldResumeAfterTheLastEventId() throws Exception {
        HttpResponse<String> response = sse("s1:1", CALLER);

        assertThat(response.statusCode()).isEqualTo(200);
        String body = response.body();
        assertThat(body).doesNotContain("id: s1:1");
        assertThat(body).contains("id: s1:2", "id: s1:3");
    }

    @Test
    void shouldRejectAMalformedLastEventId() throws Exception {
        HttpResponse<String> response = sse("bad", CALLER);

        assertThat(response.statusCode()).isEqualTo(400);
        assertThat(response.body()).contains("INVALID_REQUEST");
    }

    @Test
    void shouldRejectAnAnonymousCaller() throws Exception {
        HttpResponse<String> response = sse(null, null);

        assertThat(response.statusCode()).isEqualTo(401);
        assertThat(response.body()).contains("INVALID_CALLER");
    }

    @Test
    void shouldReportAMissingRun() throws Exception {
        when(client.run(RUN_ID)).thenThrow(new NoSuchElementException("运行不存在"));

        HttpResponse<String> response = sse(null, CALLER);

        assertThat(response.statusCode()).isEqualTo(404);
        assertThat(response.body()).contains("NOT_FOUND");
    }

    /**
     * 广播丢失：实时事件流为空，终态与条目只能靠轮询补发，连接仍能正常结束。
     *
     * @throws Exception 等待流结束时出错
     */
    @Test
    void shouldPollUntilTheRunFinishes() throws Exception {
        run.set(runningRecord());
        entries.set(List.of(started(1L)));
        CountDownLatch firstRead = new CountDownLatch(1);
        when(session.entries(anyLong())).thenAnswer(invocation -> {
            firstRead.countDown();
            long afterSeq = invocation.getArgument(0);
            return entries.get().stream().filter(entry -> entry.seq() > afterSeq).toList();
        });

        CompletableFuture<HttpResponse<String>> future = http.sendAsync(request(null, CALLER),
                HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        assertThat(firstRead.await(WAIT_SECONDS, TimeUnit.SECONDS)).isTrue();
        entries.set(List.of(started(1L), assistant(2L), finished(3L)));
        run.set(completedRecord());

        HttpResponse<String> response = future.get(WAIT_SECONDS, TimeUnit.SECONDS);
        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.body()).contains("id: s1:2", "id: s1:3", "event: RunCompleted");
    }

    @Test
    void shouldPushLiveEventsBeforeTheFinalReplay() throws Exception {
        entries.set(List.of(started(1L), finished(2L)));
        live.set(publisherOf(new AgentEvent.MessageDelta(SESSION_ID, RUN_ID, "实时")));

        HttpResponse<String> response = sse(null, CALLER);

        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.body()).contains("event: MessageDelta", "\"text\":\"实时\"", "id: s1:2");
    }

    private HttpResponse<String> sse(String lastEventId, String caller) throws Exception {
        return http.send(request(lastEventId, caller), HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
    }

    private HttpRequest request(String lastEventId, String caller) {
        HttpRequest.Builder builder = HttpRequest.newBuilder()
                .uri(URI.create("http://127.0.0.1:" + port + "/agent/runs/r1/events"))
                .timeout(Duration.ofSeconds(10L))
                .GET();
        if (caller != null) {
            builder.header(CALLER_HEADER, caller);
        }
        if (lastEventId != null) {
            builder.header(LAST_EVENT_ID, lastEventId);
        }
        return builder.build();
    }

    private static RunRecord completedRecord() {
        return new RunRecord(RUN_ID, SESSION_ID, RunStatus.COMPLETED, CALLER, null, CONFIG_HASH, QUESTION,
                FinishCause.GOAL_REACHED, 1, 0, USAGE, CREATED_AT, FINISHED_AT);
    }

    private static RunRecord runningRecord() {
        return new RunRecord(RUN_ID, SESSION_ID, RunStatus.RUNNING, CALLER, null, CONFIG_HASH, QUESTION,
                null, 0, 0, Usage.NONE, CREATED_AT, null);
    }

    private static Entry started(long seq) {
        return new Entry(SESSION_ID, RUN_ID, seq, 0, new EntryPayload.RunStarted(CONFIG_HASH));
    }

    private static Entry assistant(long seq) {
        return new Entry(SESSION_ID, RUN_ID, seq, 1, new EntryPayload.AssistantMessage("答", USAGE));
    }

    private static Entry finished(long seq) {
        return new Entry(SESSION_ID, RUN_ID, seq, 1,
                new EntryPayload.RunFinished(RunStatus.COMPLETED, FinishCause.GOAL_REACHED, USAGE));
    }

    private static Flow.Publisher<AgentEvent> completed() {
        return publisherOf();
    }

    private static Flow.Publisher<AgentEvent> publisherOf(AgentEvent... events) {
        return subscriber -> subscriber.onSubscribe(new Flow.Subscription() {

            private final AtomicBoolean requested = new AtomicBoolean();

            /**
             * 第一次申请时发出全部事件并结束。
             *
             * @param count 申请的事件数
             */
            @Override
            public void request(long count) {
                if (requested.compareAndSet(false, true)) {
                    for (AgentEvent event : events) {
                        subscriber.onNext(event);
                    }
                    subscriber.onComplete();
                }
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
     * 用请求头模拟已经由宿主安全框架解析出的调用者。
     */
    @TestConfiguration
    static class HeaderCallerConfiguration {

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
}

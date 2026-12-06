package io.github.ggbnffj.holdfast.web;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.ggbnffj.holdfast.AdmissionRejectedException;
import io.github.ggbnffj.holdfast.AgentClient;
import io.github.ggbnffj.holdfast.AgentSession;
import io.github.ggbnffj.holdfast.BusyPolicy;
import io.github.ggbnffj.holdfast.Message;
import io.github.ggbnffj.holdfast.RunHandle;
import io.github.ggbnffj.holdfast.RunSpec;
import io.github.ggbnffj.holdfast.SessionSpec;
import io.github.ggbnffj.holdfast.port.ConfigSnapshotHash;
import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.EntryPayload;
import io.github.ggbnffj.holdfast.port.FinishCause;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.SessionId;
import io.github.ggbnffj.holdfast.port.SessionRecord;
import io.github.ggbnffj.holdfast.port.Usage;
import io.github.ggbnffj.holdfast.webapp.WebTestApplication;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * 内置 REST 端点的对外契约：路径、方法、状态码、错误映射与调用者解析。
 *
 * 测试接缝说明：
 * 跑在内嵌的 Servlet 容器上，经真实的 HTTP 请求验证端点。内核门面换成 Mockito 替身，
 * 只验证 web 制品的路由与翻译，不重复测内核的执行逻辑；调用者解析换成读请求头的实现，便于制造匿名身份。
 *
 * @author liushuo
 * @date 2026/12/06
 */
@SpringBootTest(classes = WebTestApplication.class, webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = "holdfast.web.enabled=true")
@Import(WebEndpointsTest.HeaderCallerConfiguration.class)
class WebEndpointsTest {

    private static final String AGENT = "assistant";
    private static final String CALLER = "alice";
    private static final String QUESTION = "你好";
    private static final String REQUEST_ID = "req-1";
    private static final String CALLER_HEADER = "X-Caller";
    private static final String IDEMPOTENCY_HEADER = "Idempotency-Key";
    private static final SessionId SESSION_ID = new SessionId("s1");
    private static final RunId RUN_ID = new RunId("r1");
    private static final Instant CREATED_AT = Instant.parse("2026-12-06T00:00:00Z");
    private static final Instant FINISHED_AT = CREATED_AT.plusSeconds(5);
    private static final ConfigSnapshotHash CONFIG_HASH = new ConfigSnapshotHash("hash-1");
    private static final int INPUT_TOKENS = 10;
    private static final int OUTPUT_TOKENS = 20;

    @Autowired
    private TestRestTemplate rest;

    @Autowired
    private ObjectMapper mapper;

    @MockBean
    private AgentClient client;

    private final AgentSession session = mock(AgentSession.class);

    private final RunHandle handle = mock(RunHandle.class);

    @BeforeEach
    void setUp() {
        when(client.open(any(SessionSpec.class))).thenReturn(session);
        when(session.sessionId()).thenReturn(SESSION_ID);
    }

    @Test
    void shouldCreateASessionForTheResolvedCaller() throws Exception {
        when(client.session(SESSION_ID)).thenReturn(sessionRecord());

        ResponseEntity<String> response = post("/agent/sessions", Map.of("agentKey", AGENT), CALLER, null);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(response.getHeaders().getLocation()).isNotNull();
        assertThat(response.getHeaders().getLocation().toString()).endsWith("/agent/sessions/s1");
        JsonNode body = json(response);
        assertThat(body.path("sessionId").asText()).isEqualTo("s1");
        assertThat(body.path("agentKey").asText()).isEqualTo(AGENT);
        assertThat(body.path("callerRef").asText()).isEqualTo(CALLER);
        verify(client).open(new SessionSpec(AGENT, CALLER, null));
    }

    @Test
    void shouldRejectAnAnonymousCaller() throws Exception {
        ResponseEntity<String> response = get("/agent/sessions/s1", null);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.UNAUTHORIZED);
        assertThat(json(response).path("code").asText()).isEqualTo("INVALID_CALLER");
    }

    @Test
    void shouldViewASession() throws Exception {
        when(client.session(SESSION_ID)).thenReturn(sessionRecord());

        ResponseEntity<String> response = get("/agent/sessions/s1", CALLER);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(json(response).path("agentKey").asText()).isEqualTo(AGENT);
        verify(client).open(new SessionSpec(null, CALLER, SESSION_ID));
    }

    @Test
    void shouldReadEntriesAfterTheGivenSequence() throws Exception {
        Entry entry = new Entry(SESSION_ID, RUN_ID, 6L, 1, new EntryPayload.UserMessage(QUESTION));
        when(session.entries(5L)).thenReturn(List.of(entry));

        ResponseEntity<String> response = get("/agent/sessions/s1/entries?afterSeq=5", CALLER);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
        JsonNode body = json(response);
        assertThat(body.isArray()).isTrue();
        assertThat(body.size()).isEqualTo(1);
        assertThat(body.get(0).path("type").asText()).isEqualTo("message.user");
        assertThat(body.get(0).path("payload").path("text").asText()).isEqualTo(QUESTION);
        verify(session).entries(5L);
    }

    @Test
    void shouldRejectANegativeSequence() throws Exception {
        ResponseEntity<String> response = get("/agent/sessions/s1/entries?afterSeq=-1", CALLER);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(json(response).path("code").asText()).isEqualTo("INVALID_REQUEST");
    }

    @Test
    void shouldAdmitAMessageWithAnIdempotencyKeyAndBusyPolicy() throws Exception {
        when(handle.runId()).thenReturn(RUN_ID);
        when(handle.duplicate()).thenReturn(false);
        when(handle.queuePosition()).thenReturn(2);
        when(session.send(any(Message.class))).thenReturn(handle);

        ResponseEntity<String> response = post("/agent/sessions/s1/messages?whenBusy=steer",
                Map.of("text", QUESTION), CALLER, REQUEST_ID);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
        JsonNode body = json(response);
        assertThat(body.path("runId").asText()).isEqualTo("r1");
        assertThat(body.path("queuePosition").asInt()).isEqualTo(2);
        assertThat(body.path("duplicate").asBoolean()).isFalse();
        ArgumentCaptor<Message> message = ArgumentCaptor.forClass(Message.class);
        verify(session).send(message.capture());
        assertThat(message.getValue()).isEqualTo(new Message(QUESTION, REQUEST_ID, BusyPolicy.STEER));
    }

    @Test
    void shouldReturnOkForARepeatedAdmission() throws Exception {
        when(handle.runId()).thenReturn(RUN_ID);
        when(handle.duplicate()).thenReturn(true);
        when(session.send(any(Message.class))).thenReturn(handle);

        ResponseEntity<String> response = post("/agent/sessions/s1/messages",
                Map.of("text", QUESTION), CALLER, REQUEST_ID);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(json(response).path("duplicate").asBoolean()).isTrue();
    }

    @Test
    void shouldParseAHyphenatedBusyPolicy() throws Exception {
        when(handle.runId()).thenReturn(RUN_ID);
        when(handle.duplicate()).thenReturn(false);
        when(session.send(any(Message.class))).thenReturn(handle);

        ResponseEntity<String> response = post("/agent/sessions/s1/messages?whenBusy=busy-only",
                Map.of("text", QUESTION), CALLER, null);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
        ArgumentCaptor<Message> message = ArgumentCaptor.forClass(Message.class);
        verify(session).send(message.capture());
        assertThat(message.getValue().whenBusy()).isEqualTo(BusyPolicy.BUSY_ONLY);
    }

    @Test
    void shouldReportAnIdempotencyConflict() throws Exception {
        when(session.send(any(Message.class))).thenThrow(new AdmissionRejectedException(
                AdmissionRejectedException.Reason.IDEMPOTENCY_CONFLICT, "冲突"));

        ResponseEntity<String> response = post("/agent/sessions/s1/messages",
                Map.of("text", QUESTION), CALLER, REQUEST_ID);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        assertThat(json(response).path("code").asText()).isEqualTo("IDEMPOTENCY_CONFLICT");
    }

    @Test
    void shouldReportAQueueFullAsTooManyRequests() throws Exception {
        assertRejected(AdmissionRejectedException.Reason.QUEUE_FULL, HttpStatus.TOO_MANY_REQUESTS);
    }

    @Test
    void shouldReportARejectedBusyPolicyAsTooManyRequests() throws Exception {
        assertRejected(AdmissionRejectedException.Reason.SESSION_BUSY, HttpStatus.TOO_MANY_REQUESTS);
    }

    @Test
    void shouldReportPermissionDenied() throws Exception {
        when(client.open(any(SessionSpec.class))).thenThrow(new AdmissionRejectedException(
                AdmissionRejectedException.Reason.PERMISSION_DENIED, "拒绝"));

        ResponseEntity<String> response = post("/agent/sessions/s1/messages",
                Map.of("text", QUESTION), CALLER, null);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN);
        assertThat(json(response).path("code").asText()).isEqualTo("PERMISSION_DENIED");
    }

    @Test
    void shouldAdmitAOneOffRun() throws Exception {
        when(handle.runId()).thenReturn(RUN_ID);
        when(handle.duplicate()).thenReturn(false);
        when(client.start(any(RunSpec.class))).thenReturn(handle);

        ResponseEntity<String> response = post("/agent/runs",
                Map.of("agentKey", AGENT, "input", QUESTION), CALLER, REQUEST_ID);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
        ArgumentCaptor<RunSpec> spec = ArgumentCaptor.forClass(RunSpec.class);
        verify(client).start(spec.capture());
        assertThat(spec.getValue().agentKey()).isEqualTo(AGENT);
        assertThat(spec.getValue().callerRef()).isEqualTo(CALLER);
        assertThat(spec.getValue().input()).isEqualTo(QUESTION);
        assertThat(spec.getValue().requestId()).isEqualTo(REQUEST_ID);
    }

    @Test
    void shouldReturnOkForARepeatedOneOffRun() throws Exception {
        when(handle.runId()).thenReturn(RUN_ID);
        when(handle.duplicate()).thenReturn(true);
        when(client.start(any(RunSpec.class))).thenReturn(handle);

        ResponseEntity<String> response = post("/agent/runs",
                Map.of("agentKey", AGENT, "input", QUESTION), CALLER, REQUEST_ID);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(json(response).path("duplicate").asBoolean()).isTrue();
    }

    @Test
    void shouldViewARun() throws Exception {
        when(client.run(RUN_ID)).thenReturn(completedRecord());

        ResponseEntity<String> response = get("/agent/runs/r1", CALLER);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
        JsonNode body = json(response);
        assertThat(body.path("runId").asText()).isEqualTo("r1");
        assertThat(body.path("status").asText()).isEqualTo("COMPLETED");
        assertThat(body.path("finishCause").asText()).isEqualTo("GOAL_REACHED");
        assertThat(body.path("usage").path("inputTokens").asInt()).isEqualTo(INPUT_TOKENS);
        verify(client).open(new SessionSpec(null, CALLER, SESSION_ID));
    }

    @Test
    void shouldCancelARunAndReturnTheCurrentStatusOnRepeats() throws Exception {
        when(client.run(RUN_ID)).thenReturn(runningRecord());
        when(client.cancel(RUN_ID, "改主意")).thenReturn(RunStatus.RUNNING, RunStatus.CANCELLED);

        ResponseEntity<String> first = post("/agent/runs/r1/cancel", Map.of("reason", "改主意"), CALLER, null);
        ResponseEntity<String> repeated = post("/agent/runs/r1/cancel", Map.of("reason", "改主意"), CALLER, null);

        assertThat(first.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(json(first).path("status").asText()).isEqualTo("RUNNING");
        assertThat(repeated.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(json(repeated).path("status").asText()).isEqualTo("CANCELLED");
    }

    @Test
    void shouldCancelWithoutAReasonBody() throws Exception {
        when(client.run(RUN_ID)).thenReturn(runningRecord());
        when(client.cancel(RUN_ID, "")).thenReturn(RunStatus.CANCELLED);

        ResponseEntity<String> response = post("/agent/runs/r1/cancel", null, CALLER, null);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(json(response).path("status").asText()).isEqualTo("CANCELLED");
    }

    @Test
    void shouldReportAMissingSessionOrRunAsNotFound() throws Exception {
        when(client.session(SESSION_ID)).thenThrow(new NoSuchElementException("会话不存在"));
        when(client.run(RUN_ID)).thenThrow(new NoSuchElementException("运行不存在"));

        assertThat(get("/agent/sessions/s1", CALLER).getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
        assertThat(get("/agent/runs/r1", CALLER).getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
    }

    @Test
    void shouldRejectAnUnknownBusyPolicy() throws Exception {
        ResponseEntity<String> response = post("/agent/sessions/s1/messages?whenBusy=whatever",
                Map.of("text", QUESTION), CALLER, null);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(json(response).path("code").asText()).isEqualTo("INVALID_REQUEST");
    }

    @Test
    void shouldRejectBlankInput() throws Exception {
        ResponseEntity<String> response = post("/agent/sessions/s1/messages",
                Map.of("text", " "), CALLER, null);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(json(response).path("code").asText()).isEqualTo("INVALID_REQUEST");
    }

    private void assertRejected(AdmissionRejectedException.Reason reason, HttpStatus expected) throws Exception {
        when(session.send(any(Message.class))).thenThrow(new AdmissionRejectedException(reason, "拒绝"));

        ResponseEntity<String> response = post("/agent/sessions/s1/messages",
                Map.of("text", QUESTION), CALLER, null);

        assertThat(response.getStatusCode()).isEqualTo(expected);
        assertThat(json(response).path("code").asText()).isEqualTo(reason.name());
    }

    private ResponseEntity<String> get(String path, String caller) {
        HttpHeaders headers = new HttpHeaders();
        if (caller != null) {
            headers.set(CALLER_HEADER, caller);
        }
        return rest.exchange(path, HttpMethod.GET, new HttpEntity<>(headers), String.class);
    }

    private ResponseEntity<String> post(String path, Object body, String caller, String idempotencyKey) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        if (caller != null) {
            headers.set(CALLER_HEADER, caller);
        }
        if (idempotencyKey != null) {
            headers.set(IDEMPOTENCY_HEADER, idempotencyKey);
        }
        return rest.exchange(path, HttpMethod.POST, new HttpEntity<>(body, headers), String.class);
    }

    private JsonNode json(ResponseEntity<String> response) throws Exception {
        return mapper.readTree(response.getBody());
    }

    private static SessionRecord sessionRecord() {
        return new SessionRecord(SESSION_ID, AGENT, CALLER, CREATED_AT);
    }

    private static RunRecord completedRecord() {
        return new RunRecord(RUN_ID, SESSION_ID, RunStatus.COMPLETED, CALLER, null, CONFIG_HASH, QUESTION,
                FinishCause.GOAL_REACHED, 1, 0, new Usage(INPUT_TOKENS, OUTPUT_TOKENS), CREATED_AT, FINISHED_AT);
    }

    private static RunRecord runningRecord() {
        return new RunRecord(RUN_ID, SESSION_ID, RunStatus.RUNNING, CALLER, null, CONFIG_HASH, QUESTION,
                null, 0, 0, Usage.NONE, CREATED_AT, null);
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

package io.github.ggbnffj.holdfast.web;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.ggbnffj.holdfast.AgentClient;
import io.github.ggbnffj.holdfast.AgentSession;
import io.github.ggbnffj.holdfast.OperationsClient;
import io.github.ggbnffj.holdfast.SessionSpec;
import io.github.ggbnffj.holdfast.port.ApprovalRecord;
import io.github.ggbnffj.holdfast.port.ApprovalStatus;
import io.github.ggbnffj.holdfast.port.ConfigSnapshotHash;
import io.github.ggbnffj.holdfast.port.FinishCause;
import io.github.ggbnffj.holdfast.port.ReconciliationDecision;
import io.github.ggbnffj.holdfast.port.ReconciliationRecord;
import io.github.ggbnffj.holdfast.port.RiskLevel;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.SessionId;
import io.github.ggbnffj.holdfast.port.SignalDelivery;
import io.github.ggbnffj.holdfast.port.Usage;
import io.github.ggbnffj.holdfast.replay.ReplayMode;
import io.github.ggbnffj.holdfast.replay.ReplayReport;
import io.github.ggbnffj.holdfast.webapp.WebTestApplication;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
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
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * 二期内置端点的对外契约：输入投递、审批与对账的查询和裁决、鉴权、分页与错误映射。
 *
 * 测试接缝说明：
 * 跑在内嵌 Servlet 容器上，经真实 HTTP 请求验证路径、参数翻译与状态码。内核门面与管理类操作门面换成替身，
 * 只验证 web 制品的路由与翻译；调用者解析换成读请求头的实现，便于制造匿名身份。
 *
 * @author liushuo
 * @date 2026/12/08
 */
@SpringBootTest(classes = WebTestApplication.class, webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = "holdfast.web.enabled=true")
@Import(WebOperationsEndpointsTest.HeaderCallerConfiguration.class)
class WebOperationsEndpointsTest {

    private static final String CALLER = "alice";
    private static final String CALLER_HEADER = "X-Caller";
    private static final String SCOPE = "tenant-a";
    private static final String CALL_BACK_ID = "c1";
    private static final String TOOL_NAME = "write";
    private static final String PARAMETERS = "{\"x\":1}";
    private static final String QUESTION = "你好";
    private static final String REASON = "同意";
    private static final SessionId SESSION_ID = new SessionId("s1");
    private static final RunId RUN_ID = new RunId("r1");
    private static final RunId SUCCESSOR_ID = new RunId("r2");
    private static final Instant CREATED_AT = Instant.parse("2026-12-08T00:00:00Z");
    private static final Instant DECIDED_AT = CREATED_AT.plusSeconds(5);
    private static final ConfigSnapshotHash CONFIG_HASH = new ConfigSnapshotHash("hash-1");
    private static final int LIMIT_ONE = 1;

    @Autowired
    private TestRestTemplate rest;

    @Autowired
    private ObjectMapper mapper;

    @MockBean
    private AgentClient client;

    @MockBean
    private OperationsClient operations;

    private final AgentSession session = mock(AgentSession.class);

    @BeforeEach
    void setUp() {
        when(client.open(any(SessionSpec.class))).thenReturn(session);
        when(client.run(RUN_ID)).thenReturn(waitingRecord());
    }

    @Test
    void shouldDeliverInputToASuspendedRun() {
        when(operations.deliverInput(RUN_ID, "approval:c1", QUESTION)).thenReturn(SignalDelivery.DELIVERED);

        ResponseEntity<String> response = post("/agent/runs/r1/input",
                Map.of("signalKey", "approval:c1", "input", QUESTION), CALLER);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
        JsonNode body = json(response);
        assertThat(body.path("runId").asText()).isEqualTo("r1");
        assertThat(body.path("result").asText()).isEqualTo("DELIVERED");
        verify(operations).deliverInput(RUN_ID, "approval:c1", QUESTION);
        verify(client).open(new SessionSpec(null, CALLER, SESSION_ID));
    }

    @Test
    void shouldReportAnUnknownRunAsNotFoundForInput() {
        when(client.run(RUN_ID)).thenThrow(new NoSuchElementException("运行不存在"));

        ResponseEntity<String> response = post("/agent/runs/r1/input",
                Map.of("signalKey", "approval:c1"), CALLER);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
    }

    @Test
    void shouldListPendingApprovalsByScopeAndPassTheCursorThrough() {
        ApprovalRecord approval = approval("PENDING");
        when(operations.approvals(eq(SCOPE), eq(ApprovalStatus.PENDING), isNull(), isNull(), isNull(), isNull(),
                eq(LIMIT_ONE))).thenReturn(new OperationsClient.ApprovalPage(List.of(approval), "next-page"));
        when(operations.approvals(eq(SCOPE), eq(ApprovalStatus.PENDING), isNull(), isNull(), isNull(), eq("next-page"),
                eq(LIMIT_ONE))).thenReturn(new OperationsClient.ApprovalPage(List.of(), null));

        ResponseEntity<String> first = get("/agent/approvals?scopeRef=" + SCOPE + "&limit=1", CALLER);
        ResponseEntity<String> second = get("/agent/approvals?scopeRef=" + SCOPE + "&limit=1&cursor=next-page",
                CALLER);

        assertThat(first.getStatusCode()).isEqualTo(HttpStatus.OK);
        JsonNode body = json(first);
        assertThat(body.path("items")).hasSize(1);
        assertThat(body.path("items").get(0).path("runId").asText()).isEqualTo("r1");
        assertThat(body.path("items").get(0).path("callId").asText()).isEqualTo("c1");
        assertThat(body.path("nextCursor").asText()).isEqualTo("next-page");
        assertThat(second.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(json(second).path("nextCursor").isNull()).isTrue();
    }

    @Test
    void shouldRejectAnApprovalListWithoutScope() {
        ResponseEntity<String> response = get("/agent/approvals", CALLER);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
    }

    @Test
    void shouldDecideAnApprovalAndMapConflictsAndAuthorization() {
        when(operations.decideApproval(any(), any(), any(), any(), any()))
                .thenReturn(new OperationsClient.ApprovalDecision(
                        OperationsClient.ApprovalDecision.Outcome.DECIDED, approval("APPROVED")))
                .thenReturn(new OperationsClient.ApprovalDecision(
                        OperationsClient.ApprovalDecision.Outcome.CONFLICT, approval("REJECTED")))
                .thenReturn(new OperationsClient.ApprovalDecision(
                        OperationsClient.ApprovalDecision.Outcome.UNAUTHORIZED, approval("PENDING")));

        ResponseEntity<String> decided = post("/agent/approvals/decide?runId=r1&callId=c1",
                Map.of("decision", "approve", "reason", REASON), CALLER);
        ResponseEntity<String> conflict = post("/agent/approvals/decide?runId=r1&callId=c1",
                Map.of("decision", "approve"), CALLER);
        ResponseEntity<String> unauthorized = post("/agent/approvals/decide?runId=r1&callId=c1",
                Map.of("decision", "approve"), "mallory");

        assertThat(decided.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(json(decided).path("outcome").asText()).isEqualTo("DECIDED");
        assertThat(conflict.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        assertThat(unauthorized.getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN);
    }

    @Test
    void shouldDecodeACallIdContainingAColonFromTheQueryParameter() {
        when(operations.decideApproval(eq(RUN_ID), eq("c1:x"), eq(CALLER), eq(ApprovalStatus.APPROVED), isNull()))
                .thenReturn(new OperationsClient.ApprovalDecision(
                        OperationsClient.ApprovalDecision.Outcome.DECIDED, approval("APPROVED")));

        ResponseEntity<String> response = post("/agent/approvals/decide?runId=r1&callId=c1:x",
                Map.of("decision", "approve"), CALLER);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
        verify(operations).decideApproval(RUN_ID, "c1:x", CALLER, ApprovalStatus.APPROVED, null);
    }

    @Test
    void shouldReportAnUnknownApprovalAsNotFound() {
        when(operations.decideApproval(any(), any(), any(), any(), any()))
                .thenReturn(new OperationsClient.ApprovalDecision(
                        OperationsClient.ApprovalDecision.Outcome.NOT_FOUND, null));

        ResponseEntity<String> response = post("/agent/approvals/decide?runId=r1&callId=c1",
                Map.of("decision", "reject"), CALLER);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
    }

    @Test
    void shouldRejectAnApprovalDecisionWithoutRunOrCallIdentifier() {
        ResponseEntity<String> missingCall = post("/agent/approvals/decide?runId=r1",
                Map.of("decision", "approve"), CALLER);
        ResponseEntity<String> missingRun = post("/agent/approvals/decide?callId=c1",
                Map.of("decision", "approve"), CALLER);

        assertThat(missingCall.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(missingRun.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
    }

    @Test
    void shouldListReconciliationsByScopeAndExposeACursor() {
        OperationsClient.ReconciliationCall call = new OperationsClient.ReconciliationCall(CALL_BACK_ID, TOOL_NAME,
                PARAMETERS, PARAMETERS, "r1:c1", RiskLevel.WRITE);
        when(operations.reconciliations(eq(SCOPE), isNull(), isNull(), isNull(), eq(LIMIT_ONE)))
                .thenReturn(new OperationsClient.ReconciliationPage(
                        List.of(new OperationsClient.ReconciliationView(failedRecord(), List.of(call))), "next-page"));

        ResponseEntity<String> response = get("/agent/reconciliations?scopeRef=" + SCOPE + "&limit=1", CALLER);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
        JsonNode body = json(response);
        assertThat(body.path("items")).hasSize(1);
        assertThat(body.path("items").get(0).path("runId").asText()).isEqualTo("r1");
        assertThat(body.path("items").get(0).path("calls").get(0).path("callId").asText()).isEqualTo("c1");
        assertThat(body.path("nextCursor").asText()).isEqualTo("next-page");
    }

    @Test
    void shouldRejectAReconciliationListWithoutScope() {
        ResponseEntity<String> response = get("/agent/reconciliations", CALLER);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
    }

    @Test
    void shouldReconcileARunAndReturnTheSuccessor() {
        when(operations.reconcile(RUN_ID, CALL_BACK_ID, CALLER, ReconciliationDecision.SUCCEEDED, REASON))
                .thenReturn(new OperationsClient.ReconciliationResult(
                        OperationsClient.ReconciliationResult.Outcome.DECIDED, reconciliation(), SUCCESSOR_ID));

        ResponseEntity<String> response = post("/agent/runs/r1/reconcile",
                Map.of("callId", CALL_BACK_ID, "decision", "succeeded", "reason", REASON), CALLER);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
        JsonNode body = json(response);
        assertThat(body.path("outcome").asText()).isEqualTo("DECIDED");
        assertThat(body.path("successorRunId").asText()).isEqualTo("r2");
        verify(client).open(new SessionSpec(null, CALLER, SESSION_ID));
    }

    @Test
    void shouldReportAReconciliationConflictAndNotFound() {
        when(operations.reconcile(any(), any(), any(), any(), any()))
                .thenReturn(new OperationsClient.ReconciliationResult(
                        OperationsClient.ReconciliationResult.Outcome.CONFLICT, reconciliation(), null))
                .thenReturn(new OperationsClient.ReconciliationResult(
                        OperationsClient.ReconciliationResult.Outcome.NOT_FOUND, null, null));

        ResponseEntity<String> conflict = post("/agent/runs/r1/reconcile",
                Map.of("callId", CALL_BACK_ID, "decision", "failed"), CALLER);
        ResponseEntity<String> notFound = post("/agent/runs/r1/reconcile",
                Map.of("callId", CALL_BACK_ID, "decision", "retry"), CALLER);

        assertThat(conflict.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        assertThat(notFound.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
    }

    @Test
    void shouldReplayAFailedRunAndExposeTheReportForDownload() {
        when(client.run(RUN_ID)).thenReturn(completedRecord());
        ReplayReport report = replayReport(null);
        when(operations.replay(RUN_ID, ReplayMode.FULL, SCOPE, "key-1")).thenReturn(report);
        when(operations.replayReport(RUN_ID)).thenReturn(report);

        ResponseEntity<String> response = post("/agent/runs/r1/replay",
                Map.of("mode", "FULL", "scopeRef", SCOPE, "idempotencyKey", "key-1"), CALLER);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
        JsonNode body = json(response);
        assertThat(body.path("replayRunId").asText()).isEqualTo("r3");
        assertThat(body.path("reportUrl").asText()).isEqualTo("/agent/runs/r1/replay-report");
        assertThat(body.path("report").path("mode").asText()).isEqualTo("FULL");
        verify(operations).replay(RUN_ID, ReplayMode.FULL, SCOPE, "key-1");

        ResponseEntity<String> download = get("/agent/runs/r1/replay-report", CALLER);
        assertThat(download.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(json(download).path("status").asText()).isEqualTo("COMPLETED");
    }

    @Test
    void shouldReturnConflictWhenReplayMaterialIsMissing() {
        when(client.run(RUN_ID)).thenReturn(completedRecord());
        when(operations.replay(RUN_ID, ReplayMode.FULL, SCOPE, null)).thenReturn(replayReport("配置快照缺失"));

        ResponseEntity<String> response = post("/agent/runs/r1/replay",
                Map.of("mode", "FULL", "scopeRef", SCOPE), CALLER);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        JsonNode body = json(response);
        assertThat(body.path("replayRunId").isMissingNode() || body.path("replayRunId").isNull()).isTrue();
        assertThat(body.path("failureReason").asText()).contains("配置快照缺失");
        assertThat(body.path("reportUrl").isMissingNode() || body.path("reportUrl").isNull()).isTrue();
    }

    @Test
    void shouldRejectAReplayWhenTheScopeDoesNotMatch() {
        when(client.run(RUN_ID)).thenReturn(completedRecord());

        ResponseEntity<String> response = post("/agent/runs/r1/replay",
                Map.of("mode", "FULL", "scopeRef", "tenant-b"), CALLER);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN);
        assertThat(json(response).path("failureReason").asText()).contains("作用域");
    }

    @Test
    void shouldReportAReplayReportAsNotFoundAndRejectAnonymousReplay() {
        when(operations.replayReport(RUN_ID)).thenThrow(new NoSuchElementException("回放报告不存在"));

        ResponseEntity<String> report = get("/agent/runs/r1/replay-report", CALLER);
        ResponseEntity<String> anonymous = get("/agent/runs/r1/replay-report", null);

        assertThat(report.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
        assertThat(anonymous.getStatusCode()).isEqualTo(HttpStatus.UNAUTHORIZED);
    }

    @Test
    void shouldRejectAnUnknownReplayMode() {
        ResponseEntity<String> response = post("/agent/runs/r1/replay", Map.of("mode", "FAST"), CALLER);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
    }

    @Test
    void shouldRejectAnAnonymousCaller() {
        ResponseEntity<String> response = get("/agent/approvals?scopeRef=" + SCOPE, null);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.UNAUTHORIZED);
    }

    private ResponseEntity<String> get(String path, String caller) {
        HttpHeaders headers = new HttpHeaders();
        if (caller != null) {
            headers.set(CALLER_HEADER, caller);
        }
        return rest.exchange(path, HttpMethod.GET, new HttpEntity<>(headers), String.class);
    }

    private ResponseEntity<String> post(String path, Object body, String caller) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        if (caller != null) {
            headers.set(CALLER_HEADER, caller);
        }
        return rest.exchange(path, HttpMethod.POST, new HttpEntity<>(body, headers), String.class);
    }

    private JsonNode json(ResponseEntity<String> response) {
        try {
            return mapper.readTree(response.getBody());
        } catch (Exception exception) {
            throw new IllegalStateException(exception);
        }
    }

    private static ApprovalRecord approval(String status) {
        return new ApprovalRecord(RUN_ID, CALL_BACK_ID, TOOL_NAME, PARAMETERS, "建议", RiskLevel.WRITE, status,
                "APPROVED".equals(status) ? CALLER : null, "APPROVED".equals(status) ? DECIDED_AT : null,
                "APPROVED".equals(status) ? REASON : null, CREATED_AT.plusSeconds(60), SCOPE, CREATED_AT);
    }

    private static ReconciliationRecord reconciliation() {
        return new ReconciliationRecord(RUN_ID, CALL_BACK_ID, TOOL_NAME, PARAMETERS, "r1:c1",
                ReconciliationDecision.SUCCEEDED, CALLER, REASON, SCOPE, DECIDED_AT);
    }

    private static RunRecord waitingRecord() {
        return new RunRecord(RUN_ID, SESSION_ID, RunStatus.WAITING, CALLER, null, CONFIG_HASH, QUESTION, null, 0, 0,
                Usage.NONE, CREATED_AT, null);
    }

    private static RunRecord failedRecord() {
        return new RunRecord(RUN_ID, SESSION_ID, RunStatus.FAILED, CALLER, null, CONFIG_HASH, QUESTION,
                FinishCause.RECONCILIATION_REQUIRED, 1, 0, Usage.NONE, CREATED_AT, DECIDED_AT);
    }

    private static RunRecord completedRecord() {
        return new RunRecord(RUN_ID, SESSION_ID, RunStatus.COMPLETED, CALLER, null, CONFIG_HASH, QUESTION,
                FinishCause.GOAL_REACHED, 1, 0, new Usage(3, 4), CREATED_AT, DECIDED_AT, SCOPE);
    }

    private static ReplayReport replayReport(String failureReason) {
        if (failureReason != null) {
            return new ReplayReport(RUN_ID, null, null, ReplayMode.FULL, RunStatus.FAILED,
                    FinishCause.RECOVERY_FAILED, Usage.NONE, false, false, false, List.of(), List.of(), 1L,
                    failureReason);
        }
        return new ReplayReport(RUN_ID, new RunId("r3"), new SessionId("s3"), ReplayMode.FULL, RunStatus.COMPLETED,
                FinishCause.GOAL_REACHED, new Usage(3, 4), true, true, true, List.of(), List.of(), 2L, null);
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

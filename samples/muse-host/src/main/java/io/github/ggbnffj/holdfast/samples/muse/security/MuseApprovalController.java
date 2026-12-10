package io.github.ggbnffj.holdfast.samples.muse.security;

import cn.dev33.satoken.stp.StpUtil;
import io.github.ggbnffj.holdfast.OperationsClient;
import io.github.ggbnffj.holdfast.port.ApprovalStatus;
import io.github.ggbnffj.holdfast.port.RunId;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;

/**
 * MUSE 侧的审批入口：先用 Sa-Token 登录态与 approver 角色校验，再把决定委托给内核的管理类操作门面。
 *
 * 测试接缝说明：路径是宿主自己的 /approval/decide，经网关 /muse/approval/decide 到达；
 * 与内核 /holdfast/approvals/decide 不冲突。审批页、审批人名单与登录态都归宿主，内核只收审批人标识与结论。
 *
 * @author liushuo
 * @date 2026/12/10
 */
@RestController
public class MuseApprovalController {

    /** 登录态缺失时的错误码。 */
    private static final String UNAUTHORIZED = "UNAUTHORIZED";

    /** 角色不足时的错误码。 */
    private static final String FORBIDDEN = "FORBIDDEN";

    /** 参数不合法时的错误码。 */
    private static final String INVALID_REQUEST = "INVALID_REQUEST";

    /** 内核管理类操作门面。 */
    private final OperationsClient operations;

    /**
     * 用管理类操作门面构造审批入口。
     *
     * @param operations 管理类操作门面
     */
    public MuseApprovalController(OperationsClient operations) {
        this.operations = operations;
    }

    /**
     * 批准或拒绝一次待确认审批。
     *
     * @param runId  运行标识
     * @param callId 工具调用标识
     * @param body   裁决请求体
     * @return 裁决结果；匿名 401、非审批人 403、参数不合法 400、冲突 409、不存在 404
     */
    @PostMapping("/approval/decide")
    public ResponseEntity<Map<String, Object>> decide(
            @RequestParam(name = "runId", required = false) String runId,
            @RequestParam(name = "callId", required = false) String callId,
            @RequestBody(required = false) DecideBody body) {
        if (!StpUtil.isLogin()) {
            return error(HttpStatus.UNAUTHORIZED, UNAUTHORIZED, "审批入口需要登录态");
        }
        if (!StpUtil.hasRole(MuseStpInterface.APPROVER_ROLE)) {
            return error(HttpStatus.FORBIDDEN, FORBIDDEN, "只有审批人可以裁决");
        }
        if (runId == null || runId.isBlank() || callId == null || callId.isBlank()) {
            return error(HttpStatus.BAD_REQUEST, INVALID_REQUEST, "runId 与 callId 不能为空白");
        }
        ApprovalStatus decision = decision(body == null ? null : body.decision());
        if (decision == null) {
            return error(HttpStatus.BAD_REQUEST, INVALID_REQUEST, "decision 只能是 approve 或 reject");
        }
        String approver = StpUtil.getLoginId().toString();
        OperationsClient.ApprovalDecision result = operations.decideApproval(new RunId(runId), callId, approver,
                decision, body.reason());
        Map<String, Object> response = new LinkedHashMap<>();
        response.put("outcome", result.outcome().name());
        response.put("status", result.approval() == null ? null : result.approval().status());
        return switch (result.outcome()) {
            case DECIDED, DUPLICATE -> ResponseEntity.ok(response);
            case CONFLICT, NOT_DUE -> ResponseEntity.status(HttpStatus.CONFLICT).body(response);
            case UNAUTHORIZED -> ResponseEntity.status(HttpStatus.FORBIDDEN).body(response);
            case NOT_FOUND -> ResponseEntity.status(HttpStatus.NOT_FOUND).body(response);
        };
    }

    /**
     * 把请求里的裁决文本翻译成内核的审批状态。
     *
     * @param value 裁决文本
     * @return 审批状态，不认识的裁决返回空
     */
    private static ApprovalStatus decision(String value) {
        if (value == null || value.isBlank()) {
            return null;
        }
        String normalized = value.replace('-', '_').toUpperCase(Locale.ROOT);
        return switch (normalized) {
            case "APPROVE", "APPROVED" -> ApprovalStatus.APPROVED;
            case "REJECT", "REJECTED" -> ApprovalStatus.REJECTED;
            default -> null;
        };
    }

    /**
     * 拼一个错误响应。
     *
     * @param status  HTTP 状态
     * @param code    错误码
     * @param message 错误说明
     * @return 响应
     */
    private static ResponseEntity<Map<String, Object>> error(HttpStatus status, String code, String message) {
        return ResponseEntity.status(status).body(Map.<String, Object>of("code", code, "message", message));
    }

    /**
     * 审批裁决的请求体。
     *
     * @param decision 批准或拒绝
     * @param reason   决定理由，可空
     */
    public record DecideBody(String decision, String reason) {
    }
}

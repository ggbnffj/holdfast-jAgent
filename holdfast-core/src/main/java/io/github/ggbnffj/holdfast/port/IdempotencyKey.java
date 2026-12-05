package io.github.ggbnffj.holdfast.port;

import java.util.Objects;

/**
 * 幂等键的值对象：调用者加请求标识，同一把键只受理一次。
 *
 * 职责说明：
 * 由调用方提供请求标识，内核拼上调用者组成键，随运行记录一直有效。键相同且受理内容一致时返回已有的运行，
 * 不带请求标识等于不去重。查重与冲突判定见后续受理幂等的部分，这里只提供不可变的值。
 *
 * @param callerRef 调用者标识
 * @param requestId 请求标识
 * @author liushuo
 * @date 2026/12/05
 */
public record IdempotencyKey(String callerRef, String requestId) {

    /** 调用者标识缺失或为空白时报告的原因。 */
    private static final String CALLER_BLANK = "调用者标识不能为空白";
    /** 请求标识缺失或为空白时报告的原因。 */
    private static final String REQUEST_BLANK = "请求标识不能为空白";

    /**
     * 校验两个组成部分都存在且不为空白。
     */
    public IdempotencyKey {
        Objects.requireNonNull(callerRef, CALLER_BLANK);
        Objects.requireNonNull(requestId, REQUEST_BLANK);
        if (callerRef.isBlank() || requestId.isBlank()) {
            throw new IllegalArgumentException(CALLER_BLANK + "，" + REQUEST_BLANK);
        }
    }

    /**
     * 由调用者与请求标识拼出一把幂等键。
     *
     * @param callerRef 调用者标识
     * @param requestId 请求标识
     * @return 幂等键
     */
    public static IdempotencyKey of(String callerRef, String requestId) {
        return new IdempotencyKey(callerRef, requestId);
    }
}

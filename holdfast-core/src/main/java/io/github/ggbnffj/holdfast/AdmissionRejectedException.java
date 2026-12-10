package io.github.ggbnffj.holdfast;

import java.util.Objects;

/**
 * 受理被拒：受控入口在运行落库之前拒绝这次请求。
 *
 * 职责说明：
 * 带上拒绝原因，宿主据此给出不同的响应：调用者无效、权限不足、幂等键冲突、会话队列已满、会话忙或空闲。
 * 已有幂等键命中时正常返回已有的运行，不抛本异常。
 *
 * @author liushuo
 * @date 2026/12/06
 */
public final class AdmissionRejectedException extends RuntimeException {

    /** 拒绝原因。 */
    private final Reason reason;

    /**
     * 拒绝原因。
     */
    public enum Reason {

        /** 调用者匿名或无效。 */
        INVALID_CALLER,

        /** 权限策略拒绝了这次受理。 */
        PERMISSION_DENIED,

        /** 幂等键相同但受理内容不一致。 */
        IDEMPOTENCY_CONFLICT,

        /** 会话排队运行数达到上限。 */
        QUEUE_FULL,

        /** 策略为拒绝，或策略为仅忙时接受但当前运行已经不能再并入。 */
        SESSION_BUSY,

        /** 策略为仅忙时接受，而会话空闲。 */
        SESSION_IDLE,

        /** 实例正在优雅停机，不再接收新的受理。 */
        SHUTTING_DOWN,

        /** 并发数超过配额上限，按速率拒绝。 */
        RATE_LIMITED,

        /** 周期内的运行次数或 token 已经耗尽。 */
        BUDGET_EXHAUSTED,

        /** 配额存储不可用，按故障姿态拒绝。 */
        QUOTA_UNAVAILABLE
    }

    /**
     * 用原因与说明构造。
     *
     * @param reason  拒绝原因
     * @param message 说明
     */
    public AdmissionRejectedException(Reason reason, String message) {
        super(message);
        this.reason = Objects.requireNonNull(reason, "拒绝原因不能为空");
    }

    /**
     * 拒绝原因。
     *
     * @return 原因
     */
    public Reason reason() {
        return reason;
    }
}

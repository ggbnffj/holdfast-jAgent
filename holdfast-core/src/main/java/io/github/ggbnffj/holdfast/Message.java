package io.github.ggbnffj.holdfast;

import java.util.Objects;

/**
 * 发给会话的一条消息：用户输入，可以带一个请求标识。
 *
 * 职责说明：
 * 请求标识参与受理幂等：调用者加请求标识组成幂等键，同一把键只受理一次。不带请求标识等于不去重。
 * 繁忙策略按次指定；不指定时取智能体配置的默认值。
 *
 * @param text      用户输入的文本
 * @param requestId 请求标识，不带时为空
 * @param whenBusy  繁忙策略，不指定时为空，表示取智能体的默认值
 * @author liushuo
 * @date 2026/12/05
 */
public record Message(String text, String requestId, BusyPolicy whenBusy) {

    /** 用户输入缺失或为空白时报告的原因。 */
    private static final String TEXT_REQUIRED = "用户输入不能为空白";

    /** 请求标识带了却是空白时报告的原因。 */
    private static final String REQUEST_BLANK = "请求标识不带时传空，带了不能是空白";

    /**
     * 校验文本存在且不为空白；请求标识带了就不能是空白。
     */
    public Message {
        Objects.requireNonNull(text, TEXT_REQUIRED);
        if (text.isBlank()) {
            throw new IllegalArgumentException(TEXT_REQUIRED);
        }
        if (requestId != null && requestId.isBlank()) {
            throw new IllegalArgumentException(REQUEST_BLANK);
        }
    }

    /**
     * 一条带请求标识、不指定繁忙策略的消息。
     *
     * @param text      用户输入的文本
     * @param requestId 请求标识
     */
    public Message(String text, String requestId) {
        this(text, requestId, null);
    }

    /**
     * 一条不带请求标识、不指定繁忙策略的消息。
     *
     * @param text 用户输入的文本
     * @return 消息
     */
    public static Message of(String text) {
        return new Message(text, null, null);
    }

    /**
     * 一条带请求标识、不指定繁忙策略的消息。
     *
     * @param text      用户输入的文本
     * @param requestId 请求标识
     * @return 消息
     */
    public static Message of(String text, String requestId) {
        return new Message(text, requestId, null);
    }

    /**
     * 一条指定繁忙策略、不带请求标识的消息。
     *
     * @param text     用户输入的文本
     * @param whenBusy 繁忙策略
     * @return 消息
     */
    public static Message of(String text, BusyPolicy whenBusy) {
        return new Message(text, null, whenBusy);
    }
}

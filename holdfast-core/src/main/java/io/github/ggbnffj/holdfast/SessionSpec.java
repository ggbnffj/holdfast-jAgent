package io.github.ggbnffj.holdfast;

import io.github.ggbnffj.holdfast.port.SessionId;

import java.util.Objects;

/**
 * 会话规格：打开一个新会话，或者重新打开已有的会话。
 *
 * 职责说明：
 * 智能体键与会话标识二者必有其一。前者新建会话，后者接着已有的会话继续。调用者是打开会话的人，
 * 也是之后这个会话里运行记录上的调用者标识。
 *
 * @param agentKey  会话归属的智能体，新建时必填
 * @param callerRef 调用者标识
 * @param sessionId 已有的会话标识，重新打开时必填
 * @author liushuo
 * @date 2026/12/05
 */
public record SessionSpec(String agentKey, String callerRef, SessionId sessionId) {

    /** 调用者标识缺失或为空白时报告的原因。 */
    private static final String CALLER_REQUIRED = "调用者标识不能为空白";

    /** 智能体键与会话标识同时给出或同时缺失时报告的原因。 */
    private static final String EXACTLY_ONE = "智能体键与会话标识必须且只能提供一个";

    /**
     * 校验调用者存在，并且智能体键与会话标识恰好提供了一个。
     */
    public SessionSpec {
        Objects.requireNonNull(callerRef, CALLER_REQUIRED);
        if (callerRef.isBlank()) {
            throw new IllegalArgumentException(CALLER_REQUIRED);
        }
        if ((agentKey == null) == (sessionId == null)) {
            throw new IllegalArgumentException(EXACTLY_ONE);
        }
    }

    /**
     * 新建一个会话的规格，会话归属给定的智能体。
     *
     * @param agentKey  智能体键
     * @param callerRef 调用者标识
     * @return 会话规格
     */
    public static SessionSpec of(String agentKey, String callerRef) {
        return new SessionSpec(agentKey, callerRef, null);
    }

    /**
     * 重新打开已有会话的规格。
     *
     * @param sessionId 已有的会话标识
     * @param callerRef 调用者标识
     * @return 会话规格
     */
    public static SessionSpec resume(SessionId sessionId, String callerRef) {
        return new SessionSpec(null, callerRef, sessionId);
    }
}

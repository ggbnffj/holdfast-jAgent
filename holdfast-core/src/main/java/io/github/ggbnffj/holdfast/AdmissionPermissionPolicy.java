package io.github.ggbnffj.holdfast;

import io.github.ggbnffj.holdfast.port.SessionId;

/**
 * 受理权限策略扩展点：宿主裁定调用者能否使用这个智能体、能否访问这个会话。
 *
 * 职责说明：
 * 受控入口在受理之前询问本策略。默认实现恒为允许；宿主实现它即可接入自有鉴权。
 * 新建会话或一次性运行时还没有会话标识，会话参数为空；打开已有会话与会话内发消息时带上会话标识。
 *
 * 约束说明：
 * 策略在受理线程上被调用，实现必须线程安全，且不应执行耗时操作。实现抛出的运行时异常按拒绝处理，失败关闭。
 *
 * @author liushuo
 * @date 2026/12/06
 */
@FunctionalInterface
public interface AdmissionPermissionPolicy {

    /**
     * 裁定一次受理是否放行。
     *
     * @param callerRef 调用者标识
     * @param agentKey  智能体键
     * @param sessionId 会话标识，新建会话或一次性运行时为空
     * @return 放行时为 true
     */
    boolean permits(String callerRef, String agentKey, SessionId sessionId);

    /**
     * 默认策略：允许全部受理。
     *
     * @return 恒为允许的受理权限策略
     */
    static AdmissionPermissionPolicy allowAll() {
        return (callerRef, agentKey, sessionId) -> true;
    }
}

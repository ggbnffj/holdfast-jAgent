package io.github.ggbnffj.holdfast.port;

import java.time.Instant;
import java.util.Objects;

/**
 * 会话记录：运行在存储里的容器。
 *
 * 职责说明：
 * 会话是运行的容器，也是执行权的归属单位。归属引用由宿主解释，内核不内置租户模型。
 * 执行权的三个字段留在存储的会话行上，通过获取、提交与释放操作变更，不在这里暴露。
 *
 * @param sessionId 会话标识
 * @param agentKey  会话归属的智能体
 * @param ownerRef  归属引用，通常是打开会话的调用者
 * @param createdAt 创建时间
 * @author liushuo
 * @date 2026/12/05
 */
public record SessionRecord(SessionId sessionId, String agentKey, String ownerRef, Instant createdAt) {

    /**
     * 校验各组成部分存在。
     */
    public SessionRecord {
        Objects.requireNonNull(sessionId, "会话标识不能为空");
        Objects.requireNonNull(agentKey, "智能体键不能为空");
        Objects.requireNonNull(ownerRef, "归属引用不能为空");
        Objects.requireNonNull(createdAt, "创建时间不能为空");
    }
}

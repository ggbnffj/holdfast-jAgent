package io.github.ggbnffj.holdfast.port;

import java.time.Instant;
import java.util.Objects;

/**
 * 任务记录：一个业务目标在存储里的状态行。
 *
 * 职责说明：
 * 任务与会话一一对应，承载目标、验收、调用者与作用域；运行仍是唯一的执行状态机。任务没有独立的状态机，
 * 关闭时间只表示业务侧已经结束，不改变它下面运行的状态。
 *
 * 约束说明：
 * 会话唯一由存储约束保证。作用域与关闭时间可空，其余字段必须存在。
 *
 * @param taskId    任务标识，由存储分配
 * @param sessionId 所属会话，与任务一一对应
 * @param agentKey  任务使用的智能体
 * @param callerRef 调用者标识
 * @param scopeRef  作用域引用，宿主自行解释，可空
 * @param goal      业务目标
 * @param acceptance 验收条件
 * @param createdAt 创建时间
 * @param closedAt  关闭时间，未关闭时为空
 * @author liushuo
 * @date 2026/12/08
 */
public record TaskRecord(String taskId, SessionId sessionId, String agentKey, String callerRef, String scopeRef,
        String goal, String acceptance, Instant createdAt, Instant closedAt) {

    /** 任务标识为空白时报告的原因。 */
    private static final String TASK_ID_BLANK = "任务标识不能为空白";

    /** 目标或验收条件为空白时报告的原因。 */
    private static final String CONTENT_BLANK = "任务目标与验收条件不能为空白";

    /** 关闭时间早于创建时间时报告的原因。 */
    private static final String CLOSED_BEFORE_CREATED = "任务的关闭时间不能早于创建时间";

    /**
     * 校验各组成部分存在，内容非空白，关闭时间不早于创建时间。
     */
    public TaskRecord {
        Objects.requireNonNull(taskId, TASK_ID_BLANK);
        Objects.requireNonNull(sessionId, "会话标识不能为空");
        Objects.requireNonNull(agentKey, "智能体键不能为空");
        Objects.requireNonNull(callerRef, "调用者标识不能为空");
        Objects.requireNonNull(goal, "任务目标不能为空");
        Objects.requireNonNull(acceptance, "验收条件不能为空");
        Objects.requireNonNull(createdAt, "创建时间不能为空");
        if (taskId.isBlank()) {
            throw new IllegalArgumentException(TASK_ID_BLANK);
        }
        if (goal.isBlank() || acceptance.isBlank()) {
            throw new IllegalArgumentException(CONTENT_BLANK);
        }
        if (closedAt != null && closedAt.isBefore(createdAt)) {
            throw new IllegalArgumentException(CLOSED_BEFORE_CREATED);
        }
    }
}

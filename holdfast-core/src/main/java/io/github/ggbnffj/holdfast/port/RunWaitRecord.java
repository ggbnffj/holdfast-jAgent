package io.github.ggbnffj.holdfast.port;

import java.time.Instant;
import java.util.List;
import java.util.Objects;

/**
 * 等待记录：一次挂起运行的条件与状态。
 *
 * 职责说明：
 * 挂起时把信号键、截止时间、检查点游标、等待原因与状态落成一行，一个运行最多一行。信号键是运行内的一次性凭据，
 * 检查点只是定位用的游标，事实仍以条目与台账为准。
 *
 * 约束说明：
 * 信号键列表不可变；原因与状态用文本保存。状态取值：OPEN 等待中、SIGNALED 已被信号唤醒、WOKEN 已唤醒续跑、
 * TIMEOUT 截止时间先到、CANCELLED 运行被取消、CLOSED 因其他原因关闭。截止时间、检查点与关闭时间可空。
 *
 * @param runId      所属运行
 * @param signalKeys 等待的信号键，按给出顺序，至少一个
 * @param deadline   截止时间，可空
 * @param checkpoint 检查点游标，可空
 * @param reason     等待原因，例如 APPROVAL、USER_INPUT、EXTERNAL_EVENT
 * @param status     等待状态，取值见上
 * @param createdAt  创建时间
 * @param closedAt   关闭时间，未关闭时为空
 * @author liushuo
 * @date 2026/12/08
 */
public record RunWaitRecord(RunId runId, List<String> signalKeys, Instant deadline, String checkpoint, String reason,
        String status, Instant createdAt, Instant closedAt) {

    /** 等待原因或状态为空白时报告的原因。 */
    private static final String BLANK = "等待原因与等待状态不能为空白";

    /** 信号键为空或含空白时报告的原因。 */
    private static final String SIGNAL_KEYS_INVALID = "信号键不能为空，也不能含空白";

    /**
     * 校验各组成部分存在，冻结信号键列表。
     */
    public RunWaitRecord {
        Objects.requireNonNull(runId, "运行标识不能为空");
        Objects.requireNonNull(signalKeys, "信号键不能为空");
        Objects.requireNonNull(reason, "等待原因不能为空");
        Objects.requireNonNull(status, "等待状态不能为空");
        Objects.requireNonNull(createdAt, "创建时间不能为空");
        if (reason.isBlank() || status.isBlank()) {
            throw new IllegalArgumentException(BLANK);
        }
        if (signalKeys.isEmpty() || signalKeys.stream().anyMatch(String::isBlank)) {
            throw new IllegalArgumentException(SIGNAL_KEYS_INVALID);
        }
        signalKeys = List.copyOf(signalKeys);
    }
}

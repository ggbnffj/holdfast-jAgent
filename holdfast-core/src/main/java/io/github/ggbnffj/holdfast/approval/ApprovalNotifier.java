package io.github.ggbnffj.holdfast.approval;

/**
 * 审批通知：宿主接收审批请求与决定通知的扩展点。
 *
 * 职责说明：
 * 宿主可以接站内信、即时消息或工单。通知失败由内核隔离，不影响审批状态与运行推进。
 *
 * 约束说明：
 * 实现应快速返回，不在通知里做阻塞等待；内核不保证通知顺序，也不重试失败的通知。
 *
 * @author liushuo
 * @date 2026/12/08
 */
public interface ApprovalNotifier {

    /**
     * 新的待确认审批已经落库。
     *
     * @param request 审批请求
     */
    void requested(ApprovalRequest request);

    /**
     * 审批已经裁决。默认实现什么也不做，宿主按需接入。
     *
     * @param request  审批请求
     * @param decision 审批决定
     */
    default void decided(ApprovalRequest request, ApprovalDecision decision) {
    }
}

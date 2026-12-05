package io.github.ggbnffj.holdfast.port;

import java.util.Objects;

/**
 * 受理结果：存储按幂等键与队列上限裁定之后给出的结论。
 *
 * 职责说明：
 * 新运行落库时返回创建成功与排队位置；幂等键相同且内容一致时返回已有的运行；
 * 内容不一致时返回冲突；会话排队数达到上限时返回队列已满。排队位置是这次受理时前面排队的运行数，
 * 已经结束或正在运行的运行没有排队位置。
 *
 * @param run           受理的运行，队列已满时为空
 * @param status        受理结论
 * @param queuePosition 前面排队的运行数，非负
 * @author liushuo
 * @date 2026/12/06
 */
public record AdmissionResult(RunRecord run, Status status, int queuePosition) {

    /** 排队位置为负数时报告的原因。 */
    private static final String NEGATIVE_POSITION = "排队位置不能为负数，实际是 ";

    /**
     * 受理结论。
     */
    public enum Status {

        /** 新运行已落库。 */
        CREATED,

        /** 幂等键相同且内容一致，返回已有的运行。 */
        EXISTING,

        /** 幂等键相同但内容不一致。 */
        CONFLICT,

        /** 会话排队运行数达到上限。 */
        QUEUE_FULL
    }

    /**
     * 校验结论存在，队列已满之外的结论都带运行记录，排队位置非负。
     */
    public AdmissionResult {
        Objects.requireNonNull(status, "受理结论不能为空");
        if (status != Status.QUEUE_FULL) {
            Objects.requireNonNull(run, "受理结论必须带运行记录");
        }
        if (queuePosition < 0) {
            throw new IllegalArgumentException(NEGATIVE_POSITION + queuePosition);
        }
    }

    /**
     * 新运行已落库。
     *
     * @param run           运行记录
     * @param queuePosition 前面排队的运行数
     * @return 受理结果
     */
    public static AdmissionResult created(RunRecord run, int queuePosition) {
        return new AdmissionResult(run, Status.CREATED, queuePosition);
    }

    /**
     * 幂等键命中已有运行。
     *
     * @param run           已有的运行记录
     * @param queuePosition 它当前前面排队的运行数
     * @return 受理结果
     */
    public static AdmissionResult existing(RunRecord run, int queuePosition) {
        return new AdmissionResult(run, Status.EXISTING, queuePosition);
    }

    /**
     * 幂等键相同但内容不一致。
     *
     * @param existing 已有的运行记录
     * @return 受理结果
     */
    public static AdmissionResult conflict(RunRecord existing) {
        return new AdmissionResult(existing, Status.CONFLICT, 0);
    }

    /**
     * 会话排队运行数达到上限。
     *
     * @return 受理结果
     */
    public static AdmissionResult queueFull() {
        return new AdmissionResult(null, Status.QUEUE_FULL, 0);
    }
}

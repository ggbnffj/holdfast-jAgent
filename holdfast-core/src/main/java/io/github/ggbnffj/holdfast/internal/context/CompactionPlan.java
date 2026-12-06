package io.github.ggbnffj.holdfast.internal.context;

import io.github.ggbnffj.holdfast.port.ModelMessage;

import java.util.List;
import java.util.Objects;

/**
 * 一次压缩的计划：压缩前的规模、上一份摘要与按顺序生成的摘要段。
 *
 * 职责说明：
 * 规划只做计算，不调用模型。每个摘要段带一段按消息投影好的旧内容，以及落库后近期条目从这里开始的顺序号；
 * 段按顺序生成，后一段的请求会带上前一段的结果，所以最后一条摘要覆盖全部被压缩的历史。
 * 通常只有一个段；单个用户消息段超过保留预算时有两个段：此前的历史与该段的前半。
 *
 * 约束说明：
 * 属于内核内部，不在公开面上。段为空表示没有可压缩的内容，调用方不得发出摘要请求。
 *
 * @param sizeBefore      压缩前的估算规模，按字符数计
 * @param previousSummary 上一次压缩留下的摘要正文，没有时为空串
 * @param segments        摘要段，按生成顺序
 * @author liushuo
 * @date 2026/12/06
 */
public record CompactionPlan(int sizeBefore, String previousSummary, List<Segment> segments) {

    /** 压缩前的规模为负数时报告的原因。 */
    private static final String SIZE_NEGATIVE = "压缩前的规模不能是负数，实际是 ";

    /**
     * 校验规模非负、上一份摘要存在，并冻结摘要段列表。
     */
    public CompactionPlan {
        if (sizeBefore < 0) {
            throw new IllegalArgumentException(SIZE_NEGATIVE + sizeBefore);
        }
        Objects.requireNonNull(previousSummary, "上一份摘要不能为空，没有时用空串");
        segments = List.copyOf(segments);
    }

    /**
     * 没有可压缩内容时的空计划。
     *
     * @param sizeBefore      压缩前的估算规模
     * @param previousSummary 上一次压缩留下的摘要正文，没有时为空串
     * @return 空计划
     */
    public static CompactionPlan empty(int sizeBefore, String previousSummary) {
        return new CompactionPlan(sizeBefore, previousSummary, List.of());
    }

    /**
     * 一个摘要段：要压缩的旧内容与落库后近期条目的起点。
     *
     * @param firstRetainedSeq 首个不被这一段压缩的条目顺序号，近期条目从这里开始
     * @param messages         这一段要交给模型压缩的消息，按顺序
     */
    public record Segment(long firstRetainedSeq, List<ModelMessage> messages) {

        /** 首个保留条目的顺序号不是正数时报告的原因。 */
        private static final String SEQ_REQUIRED = "首个保留条目的顺序号必须是正数，实际是 ";

        /**
         * 校验保留位置的顺序号为正数，并冻结消息列表。
         */
        public Segment {
            if (firstRetainedSeq < 1L) {
                throw new IllegalArgumentException(SEQ_REQUIRED + firstRetainedSeq);
            }
            Objects.requireNonNull(messages, "摘要段的消息不能为空");
            messages = List.copyOf(messages);
        }
    }
}

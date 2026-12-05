package io.github.ggbnffj.holdfast.port;

import java.util.Objects;

/**
 * 模型流的片段：内核从模型端口拉到的内容。
 *
 * 职责说明：
 * 一次流式对话由若干文本增量、若干完整的工具调用与一个完成片段组成。工具调用增量由模型适配器拼成完整形式，
 * 内核只处理拼好的调用。完成片段带用量与结束原因，是流的最后一片。
 *
 * @author liushuo
 * @date 2026/12/05
 */
public sealed interface ModelChunk {

    /** 文本增量。 @param text 这一片的文本 */
    record TextDelta(String text) implements ModelChunk {

        /** 文本增量缺失时报告的原因。 */
        private static final String TEXT_REQUIRED = "文本增量不能为空";

        /**
         * 校验文本存在。
         */
        public TextDelta {
            Objects.requireNonNull(text, TEXT_REQUIRED);
        }
    }

    /** 一个完整的工具调用请求。 @param call 拼好的调用 */
    record ToolCallRequest(ToolCall call) implements ModelChunk {

        /** 调用缺失时报告的原因。 */
        private static final String CALL_REQUIRED = "工具调用不能为空";

        /**
         * 校验调用存在。
         */
        public ToolCallRequest {
            Objects.requireNonNull(call, CALL_REQUIRED);
        }
    }

    /**
     * 完成片段，流到这里结束。
     *
     * @param usage  这次回复的用量
     * @param reason 结束原因
     */
    record Completed(Usage usage, FinishReason reason) implements ModelChunk {

        /** 用量缺失时报告的原因。 */
        private static final String USAGE_REQUIRED = "用量不能为空";

        /**
         * 校验用量与结束原因存在。
         */
        public Completed {
            Objects.requireNonNull(usage, USAGE_REQUIRED);
            Objects.requireNonNull(reason, "结束原因不能为空");
        }

        /**
         * 正常结束的完成片段。
         *
         * @param usage 这次回复的用量
         */
        public Completed(Usage usage) {
            this(usage, FinishReason.STOP);
        }
    }
}

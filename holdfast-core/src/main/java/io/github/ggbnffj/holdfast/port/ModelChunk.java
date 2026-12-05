package io.github.ggbnffj.holdfast.port;

import java.util.List;
import java.util.Objects;

/**
 * 模型流的片段：内核从模型端口拉到的内容。
 *
 * 职责说明：
 * 一次流式对话由若干文本增量与一个完成片段组成。完成片段带用量，是流的最后一片。
 * 工具调用的片段在只读工具循环的部分加入。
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

    /** 完成片段，流到这里结束。 @param usage 这次回复的用量 */
    record Completed(Usage usage) implements ModelChunk {

        /** 用量缺失时报告的原因。 */
        private static final String USAGE_REQUIRED = "用量不能为空";

        /**
         * 校验用量存在。
         */
        public Completed {
            Objects.requireNonNull(usage, USAGE_REQUIRED);
        }
    }
}

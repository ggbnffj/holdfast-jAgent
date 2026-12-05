package io.github.ggbnffj.holdfast.port;

import java.util.Objects;

/**
 * 一条模型输入消息：由某条条目投影而来。
 *
 * 职责说明：
 * 条目是事实，消息是发给模型看的投影，两者分开。条目可以被裁剪或替换，投影随之变化。
 *
 * @param role    角色
 * @param content 文本内容
 * @author liushuo
 * @date 2026/12/05
 */
public record ModelMessage(Role role, String content) {

    /** 消息内容缺失时报告的原因。 */
    private static final String CONTENT_REQUIRED = "消息内容不能为空";

    /**
     * 校验角色与内容都存在。
     */
    public ModelMessage {
        Objects.requireNonNull(role, "消息角色不能为空");
        Objects.requireNonNull(content, CONTENT_REQUIRED);
    }

    /**
     * 造一条用户消息。
     *
     * @param text 文本内容
     * @return 用户消息
     */
    public static ModelMessage user(String text) {
        return new ModelMessage(Role.USER, text);
    }

    /**
     * 造一条助手消息。
     *
     * @param text 文本内容
     * @return 助手消息
     */
    public static ModelMessage assistant(String text) {
        return new ModelMessage(Role.ASSISTANT, text);
    }

    /**
     * 消息的角色。
     */
    public enum Role {

        /** 用户输入。 */
        USER,

        /** 助手回复。 */
        ASSISTANT
    }
}

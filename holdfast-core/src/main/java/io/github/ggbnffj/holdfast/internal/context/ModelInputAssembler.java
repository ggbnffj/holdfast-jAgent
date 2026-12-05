package io.github.ggbnffj.holdfast.internal.context;

import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.EntryPayload;
import io.github.ggbnffj.holdfast.port.ModelMessage;
import io.github.ggbnffj.holdfast.port.ModelRequest;

import java.util.ArrayList;
import java.util.List;

/**
 * 模型输入装配：由条目投影出这一次真正发给模型的内容。
 *
 * 职责说明：
 * 条目是事实，模型输入是投影，两者分开：事实不可裁剪，输入可以裁剪。目前把系统提示词与按顺序排列的
 * 用户条目、助手条目交给模型，生命周期条目不进入模型输入。
 *
 * 约束说明：
 * 属于内核内部，不在公开面上，仅供编排层使用。
 *
 * @author liushuo
 * @date 2026/12/05
 */
public final class ModelInputAssembler {

    /**
     * 创建一个装配器，它不带状态，可以复用。
     */
    public ModelInputAssembler() {
    }

    /**
     * 由智能体定义与会话条目装配模型输入。
     *
     * @param definition 智能体定义
     * @param entries    已落库的条目，按顺序号升序
     * @return 模型输入
     */
    public ModelRequest assemble(AgentDefinition definition, List<Entry> entries) {
        List<ModelMessage> messages = new ArrayList<>(entries.size());
        for (Entry entry : entries) {
            EntryPayload payload = entry.payload();
            if (payload instanceof EntryPayload.UserMessage user) {
                messages.add(ModelMessage.user(user.text()));
            } else if (payload instanceof EntryPayload.AssistantMessage assistant) {
                messages.add(ModelMessage.assistant(assistant.text()));
            }
        }
        return new ModelRequest(definition.systemPrompt(), messages);
    }
}

package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.internal.context.ModelInputAssembler;
import io.github.ggbnffj.holdfast.internal.state.ConfigSnapshots;
import io.github.ggbnffj.holdfast.port.ConfigSnapshot;
import io.github.ggbnffj.holdfast.port.ModelChannelConfig;
import io.github.ggbnffj.holdfast.port.ModelChannelFactory;
import io.github.ggbnffj.holdfast.port.ModelPort;

import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 按运行钉住的配置快照还原模型端口与输入预算的解析器。
 *
 * 职责说明：
 * 受理时钉住的快照记录每个引用渠道的实际模型标识、生成参数、输入预算与投影策略版本。接管、唤醒与继续执行时，
 * 这里按快照里的渠道配置构造模型端口与装配器，而不是使用接管实例的当前默认值。快照里的渠道配置已知时，与当前
 * 配置一致就复用当前端口，不一致就通过模型渠道工厂按钉住值重建；快照未知（旧格式快照或未登记配置的旧装配）时，
 * 只有当前实例同样未知才沿用旧行为，当前实例已知就明确失败，不用当前默认值冒充历史值。
 *
 * 约束说明：
 * 属于内核内部，不在公开面上。任何无法证明的还原都在发起外部模型调用前抛出
 * PinnedConfigException，原因取自固定枚举，由调用方把运行收口为恢复失败。解析器只按一次运行使用，
 * 端口按渠道缓存；它不保存凭据，异常里也不带凭据或端点地址。
 *
 * @author liushuo
 * @date 2026/12/26
 */
final class PinnedChannels {

    /** 内核。 */
    private final Kernel kernel;

    /** 运行钉住的配置快照。 */
    private final ConfigSnapshot snapshot;

    /** 已经解析过的模型端口，按渠道名缓存。 */
    private final Map<String, ModelPort> resolved = new ConcurrentHashMap<>();

    /**
     * 用内核与钉住的配置快照构造。
     *
     * @param kernel   内核
     * @param snapshot 配置快照
     */
    PinnedChannels(Kernel kernel, ConfigSnapshot snapshot) {
        this.kernel = Objects.requireNonNull(kernel, "内核不能为空");
        this.snapshot = Objects.requireNonNull(snapshot, "配置快照不能为空");
    }

    /**
     * 按钉住的配置取模型渠道的模型端口；当前配置与快照一致时复用，不一致时通过渠道工厂按钉住值重建。
     *
     * @param channel 渠道名
     * @return 模型端口
     * @throws PinnedConfigException 渠道不可用，或快照缺少无法证明的配置
     */
    ModelPort model(String channel) {
        ModelPort cached = resolved.get(channel);
        if (cached != null) {
            return cached;
        }
        ModelPort port = resolve(channel);
        ModelPort raced = resolved.putIfAbsent(channel, port);
        return raced == null ? port : raced;
    }

    /**
     * 解析一个渠道的模型端口。
     *
     * @param channel 渠道名
     * @return 模型端口
     */
    private ModelPort resolve(String channel) {
        ModelChannelConfig pinned = snapshot.channelConfigs().get(channel);
        ModelChannelConfig current = kernel.currentChannelConfig(channel);
        if (pinned != null && pinned.known()) {
            if (pinned.equals(current)) {
                return kernel.model(channel);
            }
            return restore(channel, pinned);
        }
        if (current == null) {
            throw PinnedConfigException.unavailable(channel, "渠道已不在当前实例上");
        }
        if (current.known()) {
            throw PinnedConfigException.channelUnknown(channel);
        }
        return kernel.model(channel);
    }

    /**
     * 通过模型渠道工厂按钉住的描述符重建端口；没有登记工厂、工厂返回空或抛出异常都算渠道不可还原。
     *
     * @param channel 渠道名
     * @param pinned  钉住的渠道配置
     * @return 重建的模型端口
     */
    private ModelPort restore(String channel, ModelChannelConfig pinned) {
        ModelChannelFactory factory = kernel.channelFactory();
        if (factory == null) {
            throw PinnedConfigException.unavailable(channel, "当前配置不同且没有登记模型渠道工厂");
        }
        Optional<ModelPort> created;
        try {
            created = factory.create(pinned);
        } catch (RuntimeException exception) {
            throw PinnedConfigException.unavailable(channel,
                    "模型渠道工厂无法按钉住值重建：" + exception.getClass().getSimpleName());
        }
        if (created == null || created.isEmpty()) {
            throw PinnedConfigException.unavailable(channel, null);
        }
        return created.get();
    }

    /**
     * 按钉住的配置取上下文窗口 token 数；快照未知且当前实例也未知时沿用旧默认值。
     *
     * @param channel 渠道名
     * @return 上下文窗口，按 token 计
     * @throws PinnedConfigException 当前实例已知而快照未知
     */
    int contextWindow(String channel) {
        ModelChannelConfig pinned = snapshot.channelConfigs().get(channel);
        if (pinned != null && pinned.contextWindowTokens() != null) {
            return pinned.contextWindowTokens();
        }
        ModelChannelConfig current = kernel.currentChannelConfig(channel);
        if (current != null && current.contextWindowTokens() != null) {
            throw PinnedConfigException.budgetUnknown(channel);
        }
        return kernel.contextWindow(channel);
    }

    /**
     * 按钉住的配置取模型输入字符预算；快照未知且当前实例也未知时按旧默认口径换算。
     *
     * @param channel 渠道名
     * @return 模型输入字符预算
     * @throws PinnedConfigException 当前实例已知而快照未知
     */
    int inputCharBudget(String channel) {
        ModelChannelConfig pinned = snapshot.channelConfigs().get(channel);
        if (pinned != null && pinned.inputCharBudget() != null) {
            return pinned.inputCharBudget();
        }
        ModelChannelConfig current = kernel.currentChannelConfig(channel);
        if (current != null && current.inputCharBudget() != null) {
            throw PinnedConfigException.budgetUnknown(channel);
        }
        return ModelInputAssembler.charBudget(contextWindow(channel));
    }

    /**
     * 校验钉住的投影策略版本与当前实现一致；快照未知且当前实例也未知时沿用当前实现。
     *
     * @param channel 渠道名
     * @throws PinnedConfigException 投影策略版本无法还原
     */
    void checkProjectionVersion(String channel) {
        ModelChannelConfig pinned = snapshot.channelConfigs().get(channel);
        String version = pinned == null ? null : pinned.projectionStrategyVersion();
        if (version != null) {
            if (!ModelInputAssembler.PROJECTION_STRATEGY_VERSION.equals(version)) {
                throw PinnedConfigException.projectionUnsupported(channel, version);
            }
            return;
        }
        ModelChannelConfig current = kernel.currentChannelConfig(channel);
        if (current != null && current.projectionStrategyVersion() != null) {
            throw PinnedConfigException.projectionUnknown(channel);
        }
    }

    /**
     * 按钉住的输入预算为一次运行创建模型输入装配器。
     *
     * @param definition 智能体定义
     * @return 装配器
     * @throws PinnedConfigException 输入预算无法还原
     */
    ModelInputAssembler assembler(AgentDefinition definition) {
        int budget = inputCharBudget(definition.modelChannel());
        return new ModelInputAssembler(budget, kernel.skillCatalog().advertised(kernel.skillPolicy()));
    }

    /**
     * 预检定义实际引用的全部渠道都能按钉住的配置还原；在发起任何外部模型调用前发现不可还原的情况。
     *
     * @param definition 智能体定义
     * @throws PinnedConfigException 任一引用渠道无法还原
     */
    void requireRestorable(AgentDefinition definition) {
        for (String channel : ConfigSnapshots.referencedChannels(definition)) {
            checkProjectionVersion(channel);
            contextWindow(channel);
            inputCharBudget(channel);
            model(channel);
        }
    }
}

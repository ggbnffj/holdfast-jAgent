package io.github.ggbnffj.holdfast.port;

import java.util.Optional;

/**
 * 模型渠道工厂：按配置快照里钉住的渠道有效配置还原模型端口。
 *
 * 职责说明：
 * 跨实例接管时，运行必须按受理时钉住的模型标识、生成参数与输入预算发请求，不能改用接管实例的当前默认值。
 * 内核不认识具体适配器，宿主或 starter 在装配时登记这个工厂，按钉住的描述符重建模型端口；渠道已下线、
 * 模型不可用或适配器无法按该描述符创建时返回空或抛出异常，内核在发起外部调用前明确失败。
 *
 * 约束说明：
 * 实现必须快速返回，只按描述符与宿主当前可用的接入信息（如端点与凭据提供者）构造端口，不把凭据写进端口配置或异常。
 *
 * @author liushuo
 * @date 2026/12/26
 */
@FunctionalInterface
public interface ModelChannelFactory {

    /**
     * 按钉住的渠道配置还原模型端口。
     *
     * @param config 钉住的渠道有效配置
     * @return 模型端口；渠道不可用或无法还原时为空
     */
    Optional<ModelPort> create(ModelChannelConfig config);
}

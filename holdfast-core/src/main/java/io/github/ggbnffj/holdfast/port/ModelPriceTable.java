package io.github.ggbnffj.holdfast.port;

/**
 * 单价表：把一次模型调用的用量折算成成本。
 *
 * 职责说明：
 * 内核每次模型尝试结束时调用一次，把成本写进尝试的遥测事件。成本以货币的百万分之一为单位，
 * 避免浮点数进入运行结果。单价表随模型适配器提供默认实现，宿主可以按自己的合同价覆盖；
 * 没有配置价格的渠道返回零。
 *
 * 约束说明：
 * 实现必须无状态、可被多个线程同时调用，并且不抛异常。
 *
 * @author liushuo
 * @date 2026/12/06
 */
@FunctionalInterface
public interface ModelPriceTable {

    /** 全部渠道都按零成本计算的实现。 */
    ModelPriceTable NONE = (channel, usage) -> 0L;

    /**
     * 折算一次用量的成本。
     *
     * @param channel 模型渠道名
     * @param usage   这次调用的用量
     * @return 成本，货币的百万分之一
     */
    long costMicros(String channel, Usage usage);
}

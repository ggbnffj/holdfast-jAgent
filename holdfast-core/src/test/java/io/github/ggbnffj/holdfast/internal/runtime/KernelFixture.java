package io.github.ggbnffj.holdfast.internal.runtime;

import io.github.ggbnffj.holdfast.AgentClient;
import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.port.ExecutionStore;
import io.github.ggbnffj.holdfast.port.JsonCodec;
import io.github.ggbnffj.holdfast.port.ModelPort;
import io.github.ggbnffj.holdfast.port.QuotaPolicy;
import io.github.ggbnffj.holdfast.port.QuotaStore;

import java.time.Duration;

/**
 * 跨制品的测试装配：给另一个制品的测试（例如杀进程夹具）一个不需要访问内核包私有构建器的小入口。
 *
 * 测试接缝说明：
 * 只配置测试需要的几项：执行存储、模型端口、智能体定义、租约时长与巡检周期。心跳关闭，
 * 这样被杀掉的子进程不会再续租，租约到期后才能观察到接管。需要工具的用例另外提供 JSON 编解码器与工具对象。
 *
 * @author liushuo
 * @date 2026/12/06
 */
public final class KernelFixture {

    /**
     * 工具类，不允许实例化。
     */
    private KernelFixture() {
    }

    /**
     * 构造一个关闭心跳、按给定周期巡检的内核。
     *
     * @param store        执行存储
     * @param model        模型端口
     * @param definition   智能体定义
     * @param leaseTtl     租约时长
     * @param scanInterval 巡检周期，零表示不巡检
     * @return 门面
     */
    public static AgentClient client(ExecutionStore store, ModelPort model, AgentDefinition definition,
            Duration leaseTtl, Duration scanInterval) {
        return Kernel.builder()
                .executionStore(store)
                .scanInterval(scanInterval)
                .leaseTtl(leaseTtl)
                .leaseRenewInterval(Duration.ZERO)
                .model(definition.modelChannel(), model)
                .agent(definition)
                .build();
    }

    /**
     * 构造一个登记了工具、关闭心跳并按给定周期巡检的内核。
     *
     * @param store        执行存储
     * @param model        模型端口
     * @param definition   智能体定义
     * @param leaseTtl     租约时长
     * @param scanInterval 巡检周期，零表示不巡检
     * @param codec        JSON 编解码器
     * @param toolBeans    工具对象
     * @return 门面
     */
    public static AgentClient client(ExecutionStore store, ModelPort model, AgentDefinition definition,
            Duration leaseTtl, Duration scanInterval, JsonCodec codec, Object... toolBeans) {
        return Kernel.builder()
                .executionStore(store)
                .scanInterval(scanInterval)
                .leaseTtl(leaseTtl)
                .leaseRenewInterval(Duration.ZERO)
                .jsonCodec(codec)
                .tools(toolBeans)
                .model(definition.modelChannel(), model)
                .agent(definition)
                .build();
    }

    /**
     * 构造一个启用配额、关闭心跳并按给定周期巡检的内核。
     *
     * @param store        执行存储
     * @param quotaStore   配额存储
     * @param quotaPolicy  配额策略
     * @param model        模型端口
     * @param definition   智能体定义
     * @param leaseTtl     租约时长
     * @param scanInterval 巡检周期，零表示不巡检
     * @return 门面
     */
    public static AgentClient client(ExecutionStore store, QuotaStore quotaStore, QuotaPolicy quotaPolicy,
            ModelPort model, AgentDefinition definition, Duration leaseTtl, Duration scanInterval) {
        return Kernel.builder()
                .executionStore(store)
                .quota(quotaPolicy, quotaStore)
                .scanInterval(scanInterval)
                .leaseTtl(leaseTtl)
                .leaseRenewInterval(Duration.ZERO)
                .model(definition.modelChannel(), model)
                .agent(definition)
                .build();
    }

    /**
     * 让门面所在实例立即执行一次巡检：补绑等待配额绑定的运行、推进排队运行并接管过期租约。
     *
     * @param client 由本夹具创建的门面
     */
    public static void sweep(AgentClient client) {
        ((Kernel) client).sweepQueuedRuns();
    }

    /**
     * 关掉由本夹具创建的内核。跨制品用例在结束时必须调用，否则它的巡检线程会继续扫同一个库，
     * 抢走下一个用例刚受理的运行。
     *
     * @param client 由本夹具创建的门面
     */
    public static void shutdown(AgentClient client) {
        ((Kernel) client).shutdown();
    }
}

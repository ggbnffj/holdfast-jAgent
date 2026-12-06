package io.github.ggbnffj.holdfast;

import java.util.List;

/**
 * 遥测监听器扩展点：接收内核与适配器发出的元数据事件。
 *
 * 职责说明：
 * 宿主实现本接口并注册为 Bean，就能把运行、模型、工具与治理事件接到自己的监控。内核内置一个日志监听器，
 * metrics 制品提供 Micrometer 适配器。事件经进程内的有界队列异步投递，绝不在运行线程上调用监听器。
 *
 * 约束说明：
 * 实现必须线程安全、立即返回，不执行耗时操作。抛出的运行时异常会被上报，其余监听器照常运行。
 * 事件只带元数据，不包含条目正文、密钥或模型输入输出。
 *
 * @author liushuo
 * @date 2026/12/06
 */
@FunctionalInterface
public interface TelemetryListener {

    /**
     * 处理一个遥测事件。
     *
     * @param event 遥测事件
     */
    void onEvent(TelemetryEvent event);

    /**
     * 批量处理一组遥测事件。默认逐个调用单条方法；适配器可以覆盖以减少重复开销。
     *
     * @param events 同一批事件，按发生顺序
     */
    default void onBatch(List<TelemetryEvent> events) {
        for (TelemetryEvent event : events) {
            onEvent(event);
        }
    }
}

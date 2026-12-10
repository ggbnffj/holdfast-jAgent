package io.github.ggbnffj.holdfast;

import java.util.List;

/**
 * 遥测 sink 扩展点：把元数据事件可选出到宿主的审计或调试存储。
 *
 * 职责说明：
 * 默认关闭。宿主启用后由 holdfast-store-jdbc 提供只存元数据的实现；它不替代条目与专用表，
 * 只用于排障与审计关联。事件仍由遥测调度器异步投递，单个 sink 失败不影响其他监听器与主流程。
 *
 * 约束说明：
 * 实现必须线程安全、只写元数据，不保存条目正文、工具参数全文、模型输出或密钥。抛出运行时异常时由调度器隔离。
 *
 * @author liushuo
 * @date 2026/12/09
 */
public interface TelemetrySink extends TelemetryListener, AutoCloseable {

    /**
     * 关闭 sink，释放底层资源。默认什么也不做。
     */
    @Override
    default void close() {
    }

    /**
     * 批量处理一组事件。默认逐个处理。
     *
     * @param events 同一批事件
     */
    @Override
    default void onBatch(List<TelemetryEvent> events) {
        for (TelemetryEvent event : events) {
            onEvent(event);
        }
    }
}

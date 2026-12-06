package io.github.ggbnffj.holdfast;

/**
 * 遥测发射器：把事件放进进程内的有界队列，由后台线程异步投递。
 *
 * 职责说明：
 * 内核、内置端点与适配器用本接口发事件。内核装配时把实现了本接口的遥测调度器交给内核与 web；
 * 没有接入遥测时用 NONE，不产生任何开销。
 *
 * 约束说明：
 * 发射必须立即返回，不得阻塞调用线程；队列满时丢弃事件并累加丢弃计数。
 *
 * @author liushuo
 * @date 2026/12/06
 */
@FunctionalInterface
public interface TelemetryEmitter {

    /** 什么也不做的发射器，用于没有接入遥测的场景。 */
    TelemetryEmitter NONE = event -> {
    };

    /**
     * 发射一个遥测事件。
     *
     * @param event 遥测事件
     */
    void emit(TelemetryEvent event);
}

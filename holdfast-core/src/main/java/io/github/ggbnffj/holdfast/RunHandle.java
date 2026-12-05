package io.github.ggbnffj.holdfast;

import io.github.ggbnffj.holdfast.port.RunId;

import java.util.concurrent.CompletionStage;
import java.util.concurrent.Flow;

/**
 * 门面：一次运行的句柄，受理之后立即拿到。
 *
 * 职责说明：
 * 调用方从这里拿运行标识、事件流与最终结果，不需要知道循环、租约、条目这些概念。
 * 事件按发生的顺序到达；晚订阅的订阅者会收到此前已经落库的全部持久事件，文本增量不补发。
 *
 * @author liushuo
 * @date 2026/12/05
 */
public interface RunHandle {

    /**
     * 运行标识。
     *
     * @return 运行标识
     */
    RunId runId();

    /**
     * 事件流。运行进入终态后流正常结束。订阅者的回调在内核的事件分发线程上执行，不在运行线程上；
     * 回调慢只会拖慢这个订阅者，不影响模型输出。
     *
     * @return 事件流
     */
    Flow.Publisher<AgentEvent> events();

    /**
     * 最终结果：运行进入终态后完成，以调用失败结束时也是正常完成，原因写在结果里。
     * 内核实例失去这个运行的执行权时，以 IllegalStateException 异常完成，运行本身停在安全点。
     *
     * @return 最终结果
     */
    CompletionStage<RunOutcome> outcome();
}

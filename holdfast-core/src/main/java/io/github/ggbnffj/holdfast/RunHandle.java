package io.github.ggbnffj.holdfast;

import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunStatus;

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
     * 受理时前面排队的运行数。运行已经开始、已经结束或不在排队中时为零。
     * 幂等键命中已有运行时，是返回那一刻它前面的排队数。
     *
     * @return 前面排队的运行数
     */
    int queuePosition();

    /**
     * 这次受理是否命中幂等键、返回了已有的运行。首次受理时为 false。
     *
     * @return 重复受理时为 true
     */
    boolean duplicate();

    /**
     * 取消这次运行：登记取消请求并立即返回当前状态。
     *
     * 取消事实按运行标识匹配，不影响同一会话里其他排队中的运行。首次登记生效，之后都是空操作；
     * 排队中的运行直接进入已取消，运行中的运行在安全点停止派发与输出，并在宽限时间内等在途工具退出。
     * 重复取消返回当前状态，不报错。
     *
     * @param reason 取消原因，供诊断与遥测使用；不能为空，没有原因时传空串
     * @return 调用返回时的运行状态
     * @throws java.util.NoSuchElementException 运行记录不存在
     */
    RunStatus cancel(String reason);

    /**
     * 事件流。运行进入终态后流正常结束。订阅者的回调在内核的事件分发线程上执行，不在运行线程上；
     * 回调慢只会拖慢这个订阅者，不影响模型输出。
     *
     * @return 事件流
     */
    Flow.Publisher<AgentEvent> events();

    /**
     * 最终结果：运行进入终态后完成，以调用失败结束时也是正常完成，原因写在结果里。
     * 内核实例失去这个运行的执行权时，以 IllegalStateException 异常完成；命中存储错误且无法写回终态时，
     * 以 StorageException 异常完成，运行停在安全点，由租约过期后的接管路径接手。
     *
     * @return 最终结果
     */
    CompletionStage<RunOutcome> outcome();
}

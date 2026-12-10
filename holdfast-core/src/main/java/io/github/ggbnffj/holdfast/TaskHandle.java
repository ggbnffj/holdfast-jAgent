package io.github.ggbnffj.holdfast;

import io.github.ggbnffj.holdfast.port.SessionId;
import io.github.ggbnffj.holdfast.replay.ReplayMode;
import io.github.ggbnffj.holdfast.replay.ReplayReport;

/**
 * 任务句柄：一个任务及其会话的能力入口。
 *
 * 职责说明：
 * 宿主从这里拿到任务标识与会话标识，向任务发消息、取消任务或读取任务视图。任务不另开执行路径，
 * 发消息与取消都复用会话与运行已有的受理与取消协议。
 *
 * @author liushuo
 * @date 2026/12/08
 */
public interface TaskHandle {

    /**
     * 任务标识。
     *
     * @return 任务标识
     */
    String taskId();

    /**
     * 任务绑定的会话标识，任务与会话一一对应。
     *
     * @return 会话标识
     */
    SessionId sessionId();

    /**
     * 向任务发一条消息，由内核受理为会话里排队中的一个运行。
     *
     * @param message 消息
     * @return 运行句柄
     * @throws IllegalArgumentException 消息不合法
     */
    RunHandle send(Message message);

    /**
     * 取消任务：登记任务关闭，并取消活动与排队中的运行。
     *
     * 已经结束的运行不改写；重复取消是幂等的。
     *
     * @param reason 取消原因，供诊断与遥测使用；不能为空，没有原因时传空串
     * @return 取消后的任务视图
     */
    TaskView cancel(String reason);

    /**
     * 读取任务视图：当前运行、排队运行、最近失败运行、回放入口、历史运行与派生状态。
     *
     * @return 任务视图
     */
    TaskView view();

    /**
     * 回放任务最近失败的运行，返回回放后的任务视图与回放报告。
     *
     * 只回放最近失败的一次运行，不做跨运行重放；回放使用隔离的临时会话，原任务与原运行只读。
     *
     * @param mode 回放模式
     * @return 任务级回放结果
     * @throws java.util.NoSuchElementException 任务不存在，或任务没有失败的运行可回放
     * @throws IllegalArgumentException 回放模式为空
     */
    TaskReplay replay(ReplayMode mode);

    /**
     * 回放任务最近失败的运行，并把回放报告原样返回。
     *
     * 这是 replay(ReplayMode) 的便捷入口，供只需要报告的调用方使用。
     *
     * @param mode 回放模式
     * @return 回放报告
     */
    default ReplayReport replayReport(ReplayMode mode) {
        return replay(mode).report();
    }
}

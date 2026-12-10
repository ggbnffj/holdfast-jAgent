package io.github.ggbnffj.holdfast.internal.state;

import io.github.ggbnffj.holdfast.port.RunStatus;

import java.util.EnumSet;
import java.util.Map;
import java.util.Set;

/**
 * 运行状态的流转规则，即设计 7.5 的状态机。
 *
 * 职责说明：
 * 表里列出了每个状态可以直接流转到哪些状态，没有列出的流转一律拒绝。正常路径是排队中、运行中、
 * 收尾中，再到终态；恢复中属于接管；挂起从运行中进入，唤醒后回到运行中或被取消、失败。终态不再流转。
 *
 * @author liushuo
 * @date 2026/12/05
 */
final class RunStatusMachine {

    /** 每个状态可以直接流转到的状态。 */
    private static final Map<RunStatus, Set<RunStatus>> SUCCESSORS = Map.of(
            RunStatus.QUEUED, EnumSet.of(RunStatus.RUNNING, RunStatus.RECOVERING, RunStatus.CANCELLED),
            RunStatus.RUNNING, EnumSet.of(RunStatus.RECOVERING, RunStatus.FINISHING, RunStatus.QUEUED,
                    RunStatus.WAITING),
            RunStatus.RECOVERING, EnumSet.of(RunStatus.RUNNING, RunStatus.FAILED),
            RunStatus.WAITING, EnumSet.of(RunStatus.RUNNING, RunStatus.CANCELLED, RunStatus.FAILED),
            RunStatus.FINISHING, EnumSet.of(RunStatus.COMPLETED, RunStatus.FAILED, RunStatus.CANCELLED),
            RunStatus.COMPLETED, EnumSet.noneOf(RunStatus.class),
            RunStatus.FAILED, EnumSet.noneOf(RunStatus.class),
            RunStatus.CANCELLED, EnumSet.noneOf(RunStatus.class));

    /**
     * 工具类，不允许实例化。
     */
    private RunStatusMachine() {
    }

    /**
     * 两个状态之间有没有直接流转。
     *
     * @param from 起点状态
     * @param to   终点状态
     * @return 有直接流转时为 true
     */
    static boolean canTransition(RunStatus from, RunStatus to) {
        return SUCCESSORS.get(from).contains(to);
    }

    /**
     * 校验流转合法，不合法时抛出异常。
     *
     * @param from 起点状态
     * @param to   终点状态
     * @throws IllegalStateException 没有这样的流转
     */
    static void requireTransition(RunStatus from, RunStatus to) {
        if (!canTransition(from, to)) {
            throw new IllegalStateException("运行不能从 " + from + " 流转到 " + to);
        }
    }
}

package io.github.ggbnffj.holdfast.replay;

import io.github.ggbnffj.holdfast.port.RunId;

import java.util.Optional;

/**
 * 回放报告存储端口：保存回放报告，并支持按回放运行标识或幂等键读取。
 *
 * 职责说明：
 * 报告只记录一次回放的事实，不改动原会话、原运行或原条目流。带幂等键保存时按键唯一：
 * 键已经存在就返回先写入的报告，后到的调用不会覆盖赢家；不带幂等键时按回放运行标识覆盖写入。
 * 预检失败没有回放运行标识，不进入存储。
 *
 * 约束说明：
 * 报告可能包含条目差异与工具调用参数，宿主应按回放材料的保留期清理，不要把这里当作长期审计。
 * 实现必须允许并发调用；适配器可以把报告编码成文本保存，只要读取时能还原同样的报告。
 *
 * @author liushuo
 * @date 2026/12/10
 */
public interface ReplayReportStore {

    /**
     * 保存一份回放报告。
     *
     * @param report         回放报告，回放运行标识不能为空
     * @param idempotencyKey 幂等键，空白或为空时按回放运行标识覆盖写入
     * @return 保存后的报告；幂等键已经存在时是先写入的那份报告
     * @throws IllegalArgumentException 回放运行标识为空
     * @throws io.github.ggbnffj.holdfast.port.StorageException 存储读写失败
     */
    ReplayReport save(ReplayReport report, String idempotencyKey);

    /**
     * 按回放运行标识读取报告。
     *
     * @param replayRunId 回放运行标识
     * @return 报告，不存在时为空
     * @throws io.github.ggbnffj.holdfast.port.StorageException 存储读写失败
     */
    Optional<ReplayReport> findByReplayRunId(RunId replayRunId);

    /**
     * 按幂等键读取报告。
     *
     * @param idempotencyKey 幂等键
     * @return 报告，不存在时为空
     * @throws io.github.ggbnffj.holdfast.port.StorageException 存储读写失败
     */
    Optional<ReplayReport> findByIdempotencyKey(String idempotencyKey);
}

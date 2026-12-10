package io.github.ggbnffj.holdfast.internal.port;

import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.replay.ReplayReport;
import io.github.ggbnffj.holdfast.replay.ReplayReportStore;

import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 回放报告存储的内存适配器，只用于测试。
 *
 * 职责说明：
 * 按回放运行标识与幂等键索引报告。带幂等键保存时按键唯一，后到的调用返回先写入的赢家；
 * 不带幂等键时按回放运行标识覆盖写入；已有的幂等键仍指向同一次回放，内容随覆盖更新。
 *
 * 约束说明：
 * 只在本实例有效，不模拟数据库的并发事务；并发保存同一个键时用 putIfAbsent 决出唯一赢家。
 *
 * @author liushuo
 * @date 2026/12/10
 */
public final class InMemoryReplayReportStore implements ReplayReportStore {

    /** 按回放运行标识索引的报告。 */
    private final Map<String, ReplayReport> byRun = new ConcurrentHashMap<>();

    /** 按幂等键索引的报告。 */
    private final Map<String, ReplayReport> byKey = new ConcurrentHashMap<>();

    /**
     * 保存一份回放报告。
     *
     * @param report         回放报告，回放运行标识不能为空
     * @param idempotencyKey 幂等键，空白或为空时按回放运行标识覆盖写入
     * @return 保存后的报告；幂等键已经存在时是先写入的那份报告
     */
    @Override
    public ReplayReport save(ReplayReport report, String idempotencyKey) {
        Objects.requireNonNull(report, "回放报告不能为空");
        Objects.requireNonNull(report.replayRunId(), "回放运行标识不能为空");
        if (idempotencyKey != null && !idempotencyKey.isBlank()) {
            ReplayReport existing = byKey.putIfAbsent(idempotencyKey, report);
            if (existing != null) {
                return existing;
            }
        }
        byRun.put(report.replayRunId().value(), report);
        byKey.replaceAll((key, existing) ->
                existing.replayRunId().equals(report.replayRunId()) ? report : existing);
        return report;
    }

    /**
     * 按回放运行标识读取报告。
     *
     * @param replayRunId 回放运行标识
     * @return 报告，不存在时为空
     */
    @Override
    public Optional<ReplayReport> findByReplayRunId(RunId replayRunId) {
        Objects.requireNonNull(replayRunId, "回放运行标识不能为空");
        return Optional.ofNullable(byRun.get(replayRunId.value()));
    }

    /**
     * 按幂等键读取报告。
     *
     * @param idempotencyKey 幂等键
     * @return 报告，不存在时为空
     */
    @Override
    public Optional<ReplayReport> findByIdempotencyKey(String idempotencyKey) {
        if (idempotencyKey == null || idempotencyKey.isBlank()) {
            return Optional.empty();
        }
        return Optional.ofNullable(byKey.get(idempotencyKey));
    }
}

package io.github.ggbnffj.holdfast.model.openai.internal;

import io.github.ggbnffj.holdfast.model.openai.OpenAiChannelPolicy;

import java.util.Objects;
import java.util.function.LongSupplier;

/**
 * 端点池与熔断：记录每个端点连续失败次数，熔断期间优先走其他端点。
 *
 * 职责说明：
 * 一条调用从当前端点之后找第一个未熔断的端点；某个端点连续失败达到阈值就打开一段时间，
 * 期间选择会跳过它。熔断到期后自动恢复为可用。所有时间来自注入的单调时钟，测试可以拨动。
 *
 * 约束说明：
 * 属于内核内部，不在公开面上。所有方法都是线程安全的。
 *
 * @author liushuo
 * @date 2026/12/06
 */
public final class EndpointPool {

    /** 端点数量。 */
    private final int size;

    /** 连续失败阈值。 */
    private final int failureThreshold;

    /** 熔断时长，纳秒。 */
    private final long openNanos;

    /** 单调时钟。 */
    private final LongSupplier nanoTime;

    /** 每个端点当前的连续失败次数。 */
    private final int[] failures;

    /** 每个端点的熔断到期读数。 */
    private final long[] openUntil;

    /**
     * 用端点数量、策略与时钟构造。
     *
     * @param size     端点数量
     * @param policy   渠道治理参数
     * @param nanoTime 单调时钟
     */
    public EndpointPool(int size, OpenAiChannelPolicy policy, LongSupplier nanoTime) {
        if (size < 1) {
            throw new IllegalArgumentException("端点数量必须为正数");
        }
        this.size = size;
        this.failureThreshold = policy.circuitFailureThreshold();
        this.openNanos = policy.circuitOpenDuration().toNanos();
        this.nanoTime = Objects.requireNonNull(nanoTime, "单调时钟不能为空");
        this.failures = new int[size];
        this.openUntil = new long[size];
    }

    /**
     * 从给定下标起找第一个未熔断的端点。
     *
     * @param fromIndex 起始下标，负数按零处理
     * @return 端点下标，全部熔断时为空
     */
    public synchronized int next(int fromIndex) {
        long now = nanoTime.getAsLong();
        int start = Math.max(0, fromIndex);
        for (int index = start; index < size; index++) {
            if (openUntil[index] <= now) {
                return index;
            }
        }
        return -1;
    }

    /**
     * 记一次端点失败；达到阈值时打开熔断并清零连续失败计数。
     *
     * @param index 端点下标
     * @return 这次失败是否打开了熔断
     */
    public synchronized boolean recordFailure(int index) {
        failures[index]++;
        if (failures[index] >= failureThreshold) {
            failures[index] = 0;
            openUntil[index] = nanoTime.getAsLong() + openNanos;
            return true;
        }
        return false;
    }

    /**
     * 记一次端点成功：清零连续失败并关闭熔断。
     *
     * @param index 端点下标
     */
    public synchronized void recordSuccess(int index) {
        failures[index] = 0;
        openUntil[index] = 0L;
    }

    /**
     * 某个端点是否处于熔断中。
     *
     * @param index 端点下标
     * @return 熔断中时为 true
     */
    public synchronized boolean open(int index) {
        return openUntil[index] > nanoTime.getAsLong();
    }
}

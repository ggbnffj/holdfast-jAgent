package io.github.ggbnffj.holdfast.model.openai;

import java.time.Duration;
import java.util.Objects;

/**
 * OpenAI 兼容渠道的治理参数：并发上限、有界等待、端点切换、熔断与限流重试。
 *
 * 职责说明：
 * 一个渠道一份，由宿主配置后交给适配器。并发上限默认不限制，等待队列默认 64 个位置，
 * 等待超时默认 10 秒；端点切换最多两次；连续失败三次熔断 30 秒；限流最多重试两次；
 * 同渠道多凭据故障切换默认关闭。这些是设计里的初始值，需要按实际压测校准。
 *
 * 约束说明：
 * 并发上限至少为一；等待队列可以为 0，表示没有位置就立即失败；等待超时、熔断时长必须是正数；
 * 端点切换次数与限流重试次数不能为负数。开启凭据故障切换后，同一逻辑调用内的端点切换、限流重试与
 * 凭据切换共享重试上限，上限为端点切换次数与限流重试次数之和。
 *
 * @param maxConcurrentCalls    每渠道并发上限，取整数上限表示不限制
 * @param maxQueuedCalls        有界等待队列的位置数
 * @param queueWaitTimeout      等待许可的最长时间
 * @param maxEndpointSwitches   一条调用最多切换几次端点
 * @param circuitFailureThreshold 端点连续失败多少次后熔断
 * @param circuitOpenDuration   熔断持续时间
 * @param maxRateLimitRetries   限流最多重试几次
 * @param credentialFailover    是否开启同渠道多凭据故障切换，默认关闭
 * @author liushuo
 * @date 2026/12/06
 */
public record OpenAiChannelPolicy(int maxConcurrentCalls, int maxQueuedCalls, Duration queueWaitTimeout,
        int maxEndpointSwitches, int circuitFailureThreshold, Duration circuitOpenDuration,
        int maxRateLimitRetries, boolean credentialFailover) {

    /** 不限制并发。 */
    public static final int UNLIMITED = Integer.MAX_VALUE;

    /** 默认等待队列位置数。 */
    private static final int DEFAULT_QUEUE_CAPACITY = 64;

    /** 默认等待许可时间。 */
    private static final Duration DEFAULT_QUEUE_WAIT = Duration.ofSeconds(10);

    /** 默认端点切换次数。 */
    private static final int DEFAULT_ENDPOINT_SWITCHES = 2;

    /** 默认熔断失败阈值。 */
    private static final int DEFAULT_CIRCUIT_THRESHOLD = 3;

    /** 默认熔断时长。 */
    private static final Duration DEFAULT_CIRCUIT_OPEN = Duration.ofSeconds(30);

    /** 默认限流重试次数。 */
    private static final int DEFAULT_RATE_LIMIT_RETRIES = 2;

    /** 参数不合法时报告的原因。 */
    private static final String INVALID = "渠道治理参数不合法";

    /**
     * 校验各参数。
     */
    public OpenAiChannelPolicy {
        Objects.requireNonNull(queueWaitTimeout, INVALID);
        Objects.requireNonNull(circuitOpenDuration, INVALID);
        if (maxConcurrentCalls < 1 || maxQueuedCalls < 0 || maxEndpointSwitches < 0
                || circuitFailureThreshold < 1 || maxRateLimitRetries < 0
                || queueWaitTimeout.isZero() || queueWaitTimeout.isNegative()
                || circuitOpenDuration.isZero() || circuitOpenDuration.isNegative()) {
            throw new IllegalArgumentException(INVALID);
        }
    }

    /**
     * 兼容旧构造：凭据故障切换默认关闭。
     *
     * @param maxConcurrentCalls      每渠道并发上限
     * @param maxQueuedCalls          有界等待队列的位置数
     * @param queueWaitTimeout        等待许可的最长时间
     * @param maxEndpointSwitches     一条调用最多切换几次端点
     * @param circuitFailureThreshold 端点连续失败多少次后熔断
     * @param circuitOpenDuration     熔断持续时间
     * @param maxRateLimitRetries     限流最多重试几次
     */
    public OpenAiChannelPolicy(int maxConcurrentCalls, int maxQueuedCalls, Duration queueWaitTimeout,
            int maxEndpointSwitches, int circuitFailureThreshold, Duration circuitOpenDuration,
            int maxRateLimitRetries) {
        this(maxConcurrentCalls, maxQueuedCalls, queueWaitTimeout, maxEndpointSwitches, circuitFailureThreshold,
                circuitOpenDuration, maxRateLimitRetries, false);
    }

    /**
     * 设计里的初始值。
     *
     * @return 默认策略
     */
    public static OpenAiChannelPolicy defaults() {
        return new OpenAiChannelPolicy(UNLIMITED, DEFAULT_QUEUE_CAPACITY, DEFAULT_QUEUE_WAIT,
                DEFAULT_ENDPOINT_SWITCHES, DEFAULT_CIRCUIT_THRESHOLD, DEFAULT_CIRCUIT_OPEN,
                DEFAULT_RATE_LIMIT_RETRIES, false);
    }

    /**
     * 不限制并发、不重试的宽松策略，供只验证协议映射的测试与简单接入使用。
     *
     * @return 宽松策略
     */
    public static OpenAiChannelPolicy permissive() {
        return new OpenAiChannelPolicy(UNLIMITED, DEFAULT_QUEUE_CAPACITY, DEFAULT_QUEUE_WAIT, 0,
                DEFAULT_CIRCUIT_THRESHOLD, DEFAULT_CIRCUIT_OPEN, 0, false);
    }
}

package io.github.ggbnffj.holdfast.port;

import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Objects;

/**
 * 配额策略：周期、限额、token 估算与故障姿态。
 *
 * 职责说明：
 * 按作用域与调用者给出一个周期的运行次数、token 与并发上限，并把当前时刻折算成周期起点。策略只描述规则，
 * 不保存状态；原子预占与结算由 QuotaStore 负责。限额为零表示这一维不限制。
 *
 * 约束说明：
 * 周期必须为正；限额不能为负数；估算 token 不能为负数。默认禁用，启用后存储故障默认拒绝。
 *
 * @author liushuo
 * @date 2026/12/09
 */
public final class QuotaPolicy {

    /** 默认周期，按天。 */
    public static final Duration DEFAULT_PERIOD = Duration.ofDays(1);

    /** 默认的估算 token 数。 */
    public static final long DEFAULT_ESTIMATE_TOKENS = 1024L;

    /** 默认的配额数据保留期。 */
    public static final Duration DEFAULT_RETENTION = Duration.ofDays(90);

    /** 默认的临时预占有效期 T，独立于历史保留期。 */
    public static final Duration DEFAULT_TEMPORARY_TTL = Duration.ofSeconds(120);

    /** 默认的过期临时预占扫描间隔 S，独立于历史保留期。 */
    public static final Duration DEFAULT_SCAN_INTERVAL = Duration.ofSeconds(30);

    /** 禁用的配额策略。 */
    private static final QuotaPolicy DISABLED = new QuotaPolicy(false, DEFAULT_PERIOD, 0, 0L, 0, 0L,
            DEFAULT_RETENTION, false, DEFAULT_TEMPORARY_TTL, DEFAULT_SCAN_INTERVAL);

    /** 是否启用配额。 */
    private final boolean enabled;

    /** 周期长度。 */
    private final Duration period;

    /** 每周期运行次数上限，零表示不限制。 */
    private final int maxRuns;

    /** 每周期 token 上限，零表示不限制。 */
    private final long maxTokens;

    /** 并发运行上限，零表示不限制。 */
    private final int maxConcurrency;

    /** 受理时预占的 token 估算。 */
    private final long estimatedTokens;

    /** 旧周期数据的保留期。 */
    private final Duration retention;

    /** 存储不可用时是否放行。 */
    private final boolean failOpen;

    /** 临时预占有效期 T，独立于历史保留期。 */
    private final Duration temporaryTtl;

    /** 过期临时预占扫描间隔 S，独立于历史保留期。 */
    private final Duration expiryScanInterval;

    /**
     * 用旧的全部参数构造，临时预占有效期与扫描间隔取默认值。
     *
     * @param enabled         是否启用
     * @param period          周期长度
     * @param maxRuns         每周期运行次数上限
     * @param maxTokens       每周期 token 上限
     * @param maxConcurrency  并发运行上限
     * @param estimatedTokens 受理时预占的 token 估算
     * @param retention       旧周期数据的保留期
     * @param failOpen        存储不可用时是否放行
     */
    public QuotaPolicy(boolean enabled, Duration period, int maxRuns, long maxTokens, int maxConcurrency,
            long estimatedTokens, Duration retention, boolean failOpen) {
        this(enabled, period, maxRuns, maxTokens, maxConcurrency, estimatedTokens, retention, failOpen,
                DEFAULT_TEMPORARY_TTL, DEFAULT_SCAN_INTERVAL);
    }

    /**
     * 用全部参数构造。
     *
     * @param enabled            是否启用
     * @param period             周期长度
     * @param maxRuns            每周期运行次数上限
     * @param maxTokens          每周期 token 上限
     * @param maxConcurrency     并发运行上限
     * @param estimatedTokens    受理时预占的 token 估算
     * @param retention          旧周期数据的保留期
     * @param failOpen           存储不可用时是否放行
     * @param temporaryTtl       临时预占有效期 T
     * @param expiryScanInterval 过期临时预占扫描间隔 S
     */
    public QuotaPolicy(boolean enabled, Duration period, int maxRuns, long maxTokens, int maxConcurrency,
            long estimatedTokens, Duration retention, boolean failOpen, Duration temporaryTtl,
            Duration expiryScanInterval) {
        this.enabled = enabled;
        this.period = Objects.requireNonNull(period, "配额周期不能为空");
        if (period.isZero() || period.isNegative()) {
            throw new IllegalArgumentException("配额周期必须为正数，实际是 " + period);
        }
        if (maxRuns < 0 || maxTokens < 0L || maxConcurrency < 0) {
            throw new IllegalArgumentException("配额限额不能为负数");
        }
        if (estimatedTokens < 0L) {
            throw new IllegalArgumentException("估算 token 数不能为负数");
        }
        this.maxRuns = maxRuns;
        this.maxTokens = maxTokens;
        this.maxConcurrency = maxConcurrency;
        this.estimatedTokens = estimatedTokens;
        this.retention = Objects.requireNonNull(retention, "配额保留期不能为空");
        this.failOpen = failOpen;
        this.temporaryTtl = Objects.requireNonNull(temporaryTtl, "临时预占有效期不能为空");
        if (temporaryTtl.isZero() || temporaryTtl.isNegative()) {
            throw new IllegalArgumentException("临时预占有效期必须为正数，实际是 " + temporaryTtl);
        }
        this.expiryScanInterval = Objects.requireNonNull(expiryScanInterval, "过期预占扫描间隔不能为空");
        if (expiryScanInterval.isZero() || expiryScanInterval.isNegative()) {
            throw new IllegalArgumentException("过期预占扫描间隔必须为正数，实际是 " + expiryScanInterval);
        }
    }

    /**
     * 禁用的配额策略。
     *
     * @return 禁用策略
     */
    public static QuotaPolicy disabled() {
        return DISABLED;
    }

    /**
     * 是否启用配额。
     *
     * @return 启用时为 true
     */
    public boolean enabled() {
        return enabled;
    }

    /**
     * 周期长度。
     *
     * @return 周期
     */
    public Duration period() {
        return period;
    }

    /**
     * 每周期运行次数上限。
     *
     * @return 上限，零表示不限制
     */
    public int maxRuns() {
        return maxRuns;
    }

    /**
     * 每周期 token 上限。
     *
     * @return 上限，零表示不限制
     */
    public long maxTokens() {
        return maxTokens;
    }

    /**
     * 并发运行上限。
     *
     * @return 上限，零表示不限制
     */
    public int maxConcurrency() {
        return maxConcurrency;
    }

    /**
     * 受理时预占的 token 估算。
     *
     * @return 估算值
     */
    public long estimatedTokens() {
        return estimatedTokens;
    }

    /**
     * 旧周期数据的保留期。
     *
     * @return 保留期
     */
    public Duration retention() {
        return retention;
    }

    /**
     * 存储不可用时是否放行。
     *
     * @return 放行时为 true
     */
    public boolean failOpen() {
        return failOpen;
    }

    /**
     * 临时预占有效期 T，独立于历史保留期。
     *
     * @return 有效期
     */
    public Duration temporaryTtl() {
        return temporaryTtl;
    }

    /**
     * 过期临时预占扫描间隔 S，独立于历史保留期。
     *
     * @return 扫描间隔
     */
    public Duration expiryScanInterval() {
        return expiryScanInterval;
    }

    /**
     * 把时刻折算成它所在周期的起点，按周期长度截断到整点。
     *
     * @param now 当前时刻
     * @return 周期起点
     */
    public Instant periodStart(Instant now) {
        Objects.requireNonNull(now, "当前时刻不能为空");
        long millis = period.toMillis();
        if (millis >= Duration.ofDays(1).toMillis()) {
            return now.truncatedTo(ChronoUnit.DAYS);
        }
        long epoch = now.toEpochMilli();
        return Instant.ofEpochMilli(epoch - Math.floorMod(epoch, millis));
    }
}

package io.github.ggbnffj.holdfast.port;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

/**
 * 同渠道多密钥的凭据提供者：健康标记与轮换。
 *
 * 职责说明：
 * 一个渠道可以配置多个密钥，解析时按轮询返回下一个健康密钥；调用失败时把密钥标记为不健康，
 * 冷却到期后自动恢复，调用成功时清除不健康标记。渠道只有一个密钥时行为与直接读配置相同，不改变既有部署。
 * 模型适配器只在宿主显式开启凭据故障切换且这里声明渠道有多个密钥时，才在首个增量之前按错误类别切换。
 *
 * 约束说明：
 * 默认不由 starter 装配；宿主显式打开渠道配置 credential-failover 时，starter 用主密钥与备用密钥装配它，
 * 宿主也可以显式构造后交给模型适配器。冷却时长与时钟在构造时固定；不写日志、不缓存解析结果；
 * 密钥本身不得出现在日志、遥测或条目里。
 *
 * @author liushuo
 * @date 2026/12/09
 */
public final class KeyPoolCredentialProvider implements CredentialProvider {

    /** 默认冷却时长。 */
    public static final Duration DEFAULT_COOLDOWN = Duration.ofMinutes(1);

    /** 渠道到密钥池的映射。 */
    private final Map<String, Pool> pools = new ConcurrentHashMap<>();

    /** 冷却时长。 */
    private final Duration cooldown;

    /** 当前时刻来源。 */
    private final Supplier<Instant> clock;

    /**
     * 用渠道到密钥列表的映射构造，冷却取默认的一分钟。
     *
     * @param keys 渠道名到密钥列表的映射
     */
    public KeyPoolCredentialProvider(Map<String, List<String>> keys) {
        this(keys, DEFAULT_COOLDOWN, Instant::now);
    }

    /**
     * 用映射、冷却与时钟构造，便于测试。
     *
     * @param keys     渠道名到密钥列表的映射
     * @param cooldown 不健康密钥的冷却时长
     * @param clock    当前时刻来源
     */
    public KeyPoolCredentialProvider(Map<String, List<String>> keys, Duration cooldown, Supplier<Instant> clock) {
        Objects.requireNonNull(keys, "密钥映射不能为空");
        this.cooldown = cooldown == null || cooldown.isNegative() || cooldown.isZero()
                ? DEFAULT_COOLDOWN : cooldown;
        this.clock = Objects.requireNonNull(clock, "时钟不能为空");
        for (Map.Entry<String, List<String>> entry : keys.entrySet()) {
            List<String> values = entry.getValue() == null ? List.of() : entry.getValue().stream()
                    .filter(value -> value != null && !value.isBlank())
                    .map(String::strip)
                    .toList();
            if (!values.isEmpty()) {
                pools.put(entry.getKey(), new Pool(values));
            }
        }
    }

    /**
     * 解析一个渠道的下一个健康密钥。
     *
     * @param channel 渠道名
     * @return 密钥；没有配置时为空
     */
    @Override
    public Optional<String> resolve(String channel) {
        Pool pool = pools.get(channel);
        return pool == null ? Optional.empty() : pool.next(clock.get(), cooldown);
    }

    /**
     * 报告一个密钥调用成功：清除它的不健康标记。
     *
     * @param channel 渠道名
     * @param key     密钥
     */
    @Override
    public void reportSuccess(String channel, String key) {
        Pool pool = pools.get(channel);
        if (pool != null) {
            pool.healthy(key);
        }
    }

    /**
     * 报告一个密钥调用失败：把它标记为不健康，冷却到期后恢复。
     *
     * @param channel 渠道名
     * @param key     密钥
     */
    @Override
    public void reportFailure(String channel, String key) {
        Pool pool = pools.get(channel);
        if (pool != null) {
            pool.unhealthy(key, clock.get());
        }
    }

    /**
     * 这个渠道是否配置了多个密钥。
     *
     * @param channel 渠道名
     * @return 多于一个密钥时为 true
     */
    @Override
    public boolean multiple(String channel) {
        Pool pool = pools.get(channel);
        return pool != null && pool.keys.size() > 1;
    }

    /**
     * 一个渠道的密钥池。
     */
    private static final class Pool {

        /** 全部密钥。 */
        private final List<String> keys;

        /** 不健康密钥到冷却开始时刻的映射。 */
        private final Map<String, Instant> unhealthy = new ConcurrentHashMap<>();

        /** 轮换下标。 */
        private final AtomicInteger cursor = new AtomicInteger();

        /**
         * 用密钥列表构造。
         *
         * @param keys 密钥列表
         */
        private Pool(List<String> keys) {
            this.keys = List.copyOf(keys);
        }

        /**
         * 取下一个健康密钥；全部不健康时仍按轮询返回一个，避免完全不可用。
         *
         * @param now      当前时刻
         * @param cooldown 冷却时长
         * @return 密钥
         */
        private Optional<String> next(Instant now, Duration cooldown) {
            recover(now, cooldown);
            int start = Math.floorMod(cursor.getAndIncrement(), keys.size());
            for (int offset = 0; offset < keys.size(); offset++) {
                String key = keys.get((start + offset) % keys.size());
                if (!unhealthy.containsKey(key)) {
                    return Optional.of(key);
                }
            }
            return Optional.of(keys.get(start));
        }

        /**
         * 标记一个密钥不健康。
         *
         * @param key 密钥
         * @param now 当前时刻
         */
        private void unhealthy(String key, Instant now) {
            if (key != null) {
                unhealthy.put(key, now);
            }
        }

        /**
         * 清除一个密钥的不健康标记。
         *
         * @param key 密钥
         */
        private void healthy(String key) {
            if (key != null) {
                unhealthy.remove(key);
            }
        }

        /**
         * 把冷却到期的密钥恢复为健康。
         *
         * @param now      当前时刻
         * @param cooldown 冷却时长
         */
        private void recover(Instant now, Duration cooldown) {
            List<String> recovered = new ArrayList<>();
            for (Map.Entry<String, Instant> entry : unhealthy.entrySet()) {
                if (!entry.getValue().plus(cooldown).isAfter(now)) {
                    recovered.add(entry.getKey());
                }
            }
            for (String key : recovered) {
                unhealthy.remove(key);
            }
        }
    }
}

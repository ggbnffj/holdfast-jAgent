package io.github.ggbnffj.holdfast.port;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 多密钥凭据池的骨架测试：轮换、健康标记与冷却恢复。
 *
 * 测试接缝说明：
 * 用可变时钟与内存映射构造密钥池，不连任何外部系统。
 *
 * @author liushuo
 * @date 2026/12/09
 */
class KeyPoolCredentialProviderTest {

    /** 当前时刻。 */
    private final AtomicReference<Instant> now = new AtomicReference<>(Instant.parse("2026-12-09T00:00:00Z"));

    /** 密钥池。 */
    private final KeyPoolCredentialProvider pool = new KeyPoolCredentialProvider(
            Map.of("default", List.of("k1", "k2")), Duration.ofMinutes(1), now::get);

    @Test
    void shouldRotateBetweenHealthyKeys() {
        assertThat(pool.resolve("default")).contains("k1");
        assertThat(pool.resolve("default")).contains("k2");
        assertThat(pool.resolve("default")).contains("k1");
        assertThat(pool.multiple("default")).isTrue();
    }

    @Test
    void shouldSkipUnhealthyKeysUntilTheyRecover() {
        pool.reportFailure("default", "k1");

        assertThat(pool.resolve("default")).contains("k2");

        now.set(now.get().plus(Duration.ofMinutes(2)));

        assertThat(List.of(pool.resolve("default").orElse(""), pool.resolve("default").orElse("")))
                .contains("k1");
    }

    @Test
    void shouldKeepSingleKeyBehaviorUnchanged() {
        KeyPoolCredentialProvider single = new KeyPoolCredentialProvider(Map.of("default", List.of("only")));

        assertThat(single.resolve("default")).contains("only");
        assertThat(single.multiple("default")).isFalse();
    }

    @Test
    void shouldReturnEmptyWhenChannelIsNotConfigured() {
        assertThat(pool.resolve("unknown")).isEmpty();
    }
}

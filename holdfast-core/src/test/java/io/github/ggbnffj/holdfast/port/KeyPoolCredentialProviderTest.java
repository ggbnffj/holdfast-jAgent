package io.github.ggbnffj.holdfast.port;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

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

    @Test
    void shouldExposeMultiplicityAndHealthThroughThePort() {
        CredentialProvider port = pool;
        assertThat(port.multiple("default")).isTrue();
        port.reportFailure("default", "k1");
        assertThat(port.resolve("default")).contains("k2");
        assertThat(port.multiple("unknown")).isFalse();
    }

    @Test
    void shouldTreatConfigCredentialsAsSingleCredential() {
        CredentialProvider port = new ConfigCredentials(Map.of("default", "only"));

        assertThat(port.multiple("default")).isFalse();
    }

    @Test
    void shouldLeaveLegacyCredentialProvidersOutOfFailover() {
        CredentialProvider legacy = channel -> Optional.of("only");

        assertThat(legacy.resolve("default")).contains("only");
        assertThat(legacy.multiple("default")).as("旧实现默认不参与故障切换").isFalse();
        assertThatCode(() -> legacy.reportFailure("default", "only")).doesNotThrowAnyException();
        assertThatCode(() -> legacy.reportSuccess("default", "only")).doesNotThrowAnyException();
    }

    @Test
    void shouldKeepTheKeyUnhealthyUntilTheCooldownHasElapsed() {
        pool.reportFailure("default", "k1");
        now.set(now.get().plus(Duration.ofSeconds(59)));

        assertThat(resolveTimes(3)).as("冷却到期前一秒，轮询到失败密钥时跳过它")
                .containsExactly("k2", "k2", "k2");

        now.set(now.get().plusSeconds(1));

        assertThat(resolveTimes(2)).as("冷却恰好到期即恢复可选").containsExactly("k2", "k1");
    }

    @Test
    void shouldClearTheUnhealthyMarkOnSuccessWithoutWaitingForTheCooldown() {
        pool.reportFailure("default", "k1");
        assertThat(resolveTimes(2)).containsExactly("k2", "k2");

        pool.reportSuccess("default", "k1");

        assertThat(resolveTimes(2)).as("成功报告立即清除不健康标记，不必等冷却到期")
                .containsExactly("k1", "k2");
    }

    @Test
    void shouldStillAnswerWhenEveryKeyIsUnhealthy() {
        pool.reportFailure("default", "k1");
        pool.reportFailure("default", "k2");

        assertThat(pool.resolve("default")).as("全部不健康时仍返回一个密钥，不报空").isPresent();
    }

    /**
     * 连续解析若干次并返回密钥，按轮询顺序。
     *
     * @param count 次数
     * @return 密钥列表
     */
    private List<String> resolveTimes(int count) {
        List<String> keys = new ArrayList<>(count);
        for (int index = 0; index < count; index++) {
            keys.add(pool.resolve("default").orElseThrow());
        }
        return keys;
    }
}

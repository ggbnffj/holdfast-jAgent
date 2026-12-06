package io.github.ggbnffj.holdfast.port;

import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 默认凭据提供者的规则测试：配置优先、环境变量兜底、占位展开与运行时轮换。
 *
 * 测试接缝说明：
 * 环境变量查询函数由测试注入，不依赖运行测试的机器上真的存在某个变量。
 *
 * @author liushuo
 * @date 2026/12/06
 */
class ConfigCredentialsTest {

    private static final String CHANNEL = "default";
    private static final String ENV_NAME = "HOLDFAST_MODEL_DEFAULT_API_KEY";
    private static final String SECRET = "secret-one";
    private static final String ROTATED = "secret-two";

    @Test
    void configuredValueShouldWin() {
        ConfigCredentials credentials = new ConfigCredentials(Map.of(CHANNEL, SECRET), name -> "from-env");

        assertThat(credentials.resolve(CHANNEL)).contains(SECRET);
    }

    @Test
    void placeholderShouldResolveFromEnvironment() {
        ConfigCredentials credentials = new ConfigCredentials(Map.of(CHANNEL, "${MODEL_KEY}"),
                name -> "MODEL_KEY".equals(name) ? SECRET : null);

        assertThat(credentials.resolve(CHANNEL)).contains(SECRET);
    }

    @Test
    void environmentVariableShouldBeUsedAsFallback() {
        ConfigCredentials credentials = new ConfigCredentials(Map.of(),
                name -> ENV_NAME.equals(name) ? SECRET : null);

        assertThat(credentials.resolve(CHANNEL)).contains(SECRET);
    }

    @Test
    void blankConfiguredValueShouldFallBackToEnvironment() {
        ConfigCredentials credentials = new ConfigCredentials(Map.of(CHANNEL, "  "),
                name -> ENV_NAME.equals(name) ? SECRET : null);

        assertThat(credentials.resolve(CHANNEL)).contains(SECRET);
    }

    @Test
    void channelNameShouldBeNormalizedInEnvironmentVariable() {
        ConfigCredentials credentials = new ConfigCredentials(Map.of(),
                name -> "HOLDFAST_MODEL_TEAM_A_API_KEY".equals(name) ? SECRET : null);

        assertThat(credentials.resolve("team-a")).contains(SECRET);
    }

    @Test
    void rotationShouldTakeEffectOnNextResolve() {
        Map<String, String> configured = new HashMap<>();
        configured.put(CHANNEL, SECRET);
        ConfigCredentials credentials = new ConfigCredentials(configured, name -> null);
        assertThat(credentials.resolve(CHANNEL)).contains(SECRET);

        configured.put(CHANNEL, ROTATED);

        assertThat(credentials.resolve(CHANNEL)).contains(ROTATED);
    }

    @Test
    void missingShouldBeEmpty() {
        ConfigCredentials credentials = new ConfigCredentials(Map.of(), name -> null);

        assertThat(credentials.resolve(CHANNEL)).isEmpty();
    }

    @Test
    void unresolvedPlaceholderShouldBeEmpty() {
        ConfigCredentials credentials = new ConfigCredentials(Map.of(CHANNEL, "${MISSING}"), name -> null);

        assertThat(credentials.resolve(CHANNEL)).isEmpty();
    }
}

package io.github.ggbnffj.holdfast.port;

import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Function;
import java.util.regex.Pattern;

/**
 * 凭据提供者的默认实现：先读配置，再读环境变量，支持运行时轮换。
 *
 * 职责说明：
 * 配置是一个渠道名到密钥的映射。值可以写成 ${环境变量名} 的占位形式，每次解析时展开；
 * 配置里没有或为空时，按 HOLDFAST_MODEL_渠道名_API_KEY 的约定读环境变量，渠道名里的大写与
 * 非字母数字字符换成下划线。映射在每次解析时重新读取，宿主替换其中的值就完成了运行时轮换。
 *
 * 约束说明：
 * 映射本身不由本类复制或加锁，宿主应在多线程环境下使用并发映射。解析结果只用于发起请求，
 * 本类不写日志、不缓存。
 *
 * @author liushuo
 * @date 2026/12/06
 */
public final class ConfigCredentials implements CredentialProvider {

    /** 环境变量名的前缀。 */
    private static final String ENV_PREFIX = "HOLDFAST_MODEL_";

    /** 环境变量名的后缀。 */
    private static final String ENV_SUFFIX = "_API_KEY";

    /** 占位表达式的开头。 */
    private static final String PLACEHOLDER_PREFIX = "${";

    /** 占位表达式的结尾。 */
    private static final String PLACEHOLDER_SUFFIX = "}";

    /** 渠道名转环境变量名时替换掉的字符。 */
    private static final Pattern NON_ALPHANUMERIC = Pattern.compile("[^A-Z0-9]");

    /** 替换字符。 */
    private static final String UNDERSCORE = "_";

    /** 配置映射。 */
    private final Map<String, String> configured;

    /** 环境变量查询函数。 */
    private final Function<String, String> environment;

    /**
     * 用配置映射与系统环境变量构造。
     *
     * @param configured 渠道名到密钥的映射，可以为空
     */
    public ConfigCredentials(Map<String, String> configured) {
        this(configured, System::getenv);
    }

    /**
     * 用配置映射与指定的环境变量查询函数构造，便于测试与宿主替换环境来源。
     *
     * @param configured  渠道名到密钥的映射，可以为空
     * @param environment 环境变量查询函数
     */
    ConfigCredentials(Map<String, String> configured, Function<String, String> environment) {
        this.configured = configured == null ? Map.of() : configured;
        this.environment = Objects.requireNonNull(environment, "环境变量查询函数不能为空");
    }

    /**
     * 解析一个渠道的密钥。接口说明见凭据提供者。
     *
     * @param channel 渠道名
     * @return 密钥；没有配置时为空
     */
    @Override
    public Optional<String> resolve(String channel) {
        Objects.requireNonNull(channel, "渠道名不能为空");
        String configuredValue = configured.get(channel);
        if (configuredValue != null && !configuredValue.isBlank()) {
            return resolvePlaceholder(configuredValue.strip());
        }
        String environmentName = ENV_PREFIX
                + NON_ALPHANUMERIC.matcher(channel.toUpperCase(Locale.ROOT)).replaceAll(UNDERSCORE) + ENV_SUFFIX;
        String environmentValue = environment.apply(environmentName);
        if (environmentValue == null || environmentValue.isBlank()) {
            return Optional.empty();
        }
        return Optional.of(environmentValue.strip());
    }

    /**
     * 展开占位表达式；不是占位时原样返回。
     *
     * @param value 配置值
     * @return 展开后的值，环境变量不存在时为空
     */
    private Optional<String> resolvePlaceholder(String value) {
        if (!value.startsWith(PLACEHOLDER_PREFIX) || !value.endsWith(PLACEHOLDER_SUFFIX)) {
            return Optional.of(value);
        }
        String name = value.substring(PLACEHOLDER_PREFIX.length(),
                value.length() - PLACEHOLDER_SUFFIX.length());
        String resolved = environment.apply(name);
        if (resolved == null || resolved.isBlank()) {
            return Optional.empty();
        }
        return Optional.of(resolved.strip());
    }
}

package io.github.ggbnffj.holdfast.port;

import java.util.Optional;

/**
 * 凭据提供者：按模型渠道解析密钥的扩展点。
 *
 * 职责说明：
 * 适配器在每次发起模型请求之前调用一次，因此宿主可以在运行时轮换密钥；内核不缓存解析结果。
 * 默认实现读配置与环境变量，宿主可以替换成密钥管理服务的客户端。日志与遥测只允许出现密钥指纹，
 * 密钥本身不进条目、不进日志。
 * 同渠道多凭据故障切换复用这个扩展点：实现用 multiple 声明渠道有多个可切换的凭据，并在一次尝试结束后
 * 经 reportSuccess 或 reportFailure 报告结果，供实现做健康标记与冷却。这三个都是默认方法，
 * 旧实现不覆盖就不参与切换，无需为新能力修改。
 *
 * 约束说明：
 * 实现必须快速返回，不得阻塞运行线程。解析不到密钥时返回空，适配器按不带鉴权头处理。
 *
 * @author liushuo
 * @date 2026/12/06
 */
@FunctionalInterface
public interface CredentialProvider {

    /**
     * 解析一个模型渠道的密钥。
     *
     * @param channel 渠道名
     * @return 密钥；没有配置时为空
     */
    Optional<String> resolve(String channel);

    /**
     * 这个渠道是否配置了多个可切换的密钥。默认只有一个，不参与故障切换。
     *
     * @param channel 渠道名
     * @return 多于一个密钥时为 true
     */
    default boolean multiple(String channel) {
        return false;
    }

    /**
     * 报告一个密钥调用成功：供支持健康标记的提供者清除不健康状态。默认什么也不做。
     *
     * @param channel 渠道名
     * @param key     密钥
     */
    default void reportSuccess(String channel, String key) {
    }

    /**
     * 报告一个密钥调用失败：供支持健康标记的提供者进入冷却。默认什么也不做。
     *
     * @param channel 渠道名
     * @param key     密钥
     */
    default void reportFailure(String channel, String key) {
    }
}

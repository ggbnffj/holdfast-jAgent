package io.github.ggbnffj.holdfast.port;

import java.util.Optional;

/**
 * 凭据提供者：按模型渠道解析密钥的扩展点。
 *
 * 职责说明：
 * 适配器在每次发起模型请求之前调用一次，因此宿主可以在运行时轮换密钥；内核不缓存解析结果。
 * 默认实现读配置与环境变量，宿主可以替换成密钥管理服务的客户端。日志与遥测只允许出现密钥指纹，
 * 密钥本身不进条目、不进日志。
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
}

package io.github.ggbnffj.holdfast.model.openai.internal;

import io.github.ggbnffj.holdfast.model.openai.ModelDiagnostics;
import io.github.ggbnffj.holdfast.port.CredentialProvider;
import io.github.ggbnffj.holdfast.port.ModelErrorCategory;
import io.github.ggbnffj.holdfast.port.ModelException;

import java.net.URI;
import java.net.http.HttpRequest;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * 同渠道多凭据故障切换的凭据选择与请求构造：一次逻辑调用内只尝试每个密钥一次。
 *
 * 职责说明：
 * 复用凭据提供者解析下一个密钥，通过它报告失败与成功，并把密钥指纹报给诊断。已经尝试过的密钥不再尝试，
 * 所以全部凭据失败或提供者反复返回同一个密钥时会停下，不会额外派发。请求正文与端点无关，换密钥时只重建
 * 鉴权头。密钥只保存在内存里，不写日志、遥测或异常说明。
 *
 * 约束说明：
 * 属于内核内部，不在公开面上。只在宿主显式开启故障切换且渠道有多个凭据时创建。
 *
 * @author liushuo
 * @date 2026/12/26
 */
public final class OpenAiCredentialFailover {

    /** 渠道名。 */
    private final String channel;

    /** 凭据提供者。 */
    private final CredentialProvider credentials;

    /** 端点列表。 */
    private final List<URI> endpoints;

    /** 请求正文。 */
    private final String body;

    /** 诊断事件接收方。 */
    private final ModelDiagnostics diagnostics;

    /** 本次逻辑调用已经尝试过的密钥。 */
    private final Set<String> tried = new HashSet<>();

    /**
     * 用渠道、凭据提供者、端点、请求正文、诊断与初始密钥构造。
     *
     * @param channel     渠道名
     * @param credentials 凭据提供者
     * @param endpoints   端点列表
     * @param body        请求正文
     * @param diagnostics 诊断事件接收方
     * @param initialKey  初始密钥，可以为空
     */
    public OpenAiCredentialFailover(String channel, CredentialProvider credentials, List<URI> endpoints,
            String body, ModelDiagnostics diagnostics, String initialKey) {
        this.channel = Objects.requireNonNull(channel, "渠道名不能为空");
        this.credentials = Objects.requireNonNull(credentials, "凭据提供者不能为空");
        this.endpoints = List.copyOf(Objects.requireNonNull(endpoints, "端点列表不能为空"));
        this.body = Objects.requireNonNull(body, "请求正文不能为空");
        this.diagnostics = Objects.requireNonNull(diagnostics, "诊断事件接收方不能为空");
        if (initialKey != null) {
            tried.add(initialKey);
        }
    }

    /**
     * 为给定端点与密钥构造请求。
     *
     * @param endpointIndex 端点下标
     * @param key           密钥，可以为空
     * @return HTTP 请求
     */
    public HttpRequest request(int endpointIndex, String key) {
        return OpenAiChatRequestFactory.build(endpoints.get(endpointIndex), body, key);
    }

    /**
     * 解析下一个尚未尝试过的密钥，并把指纹报给诊断。
     *
     * @return 新密钥；没有更多可用密钥时为空
     */
    public synchronized Optional<String> nextCredential() {
        Optional<String> resolved;
        try {
            resolved = credentials.resolve(channel);
        } catch (RuntimeException exception) {
            throw new ModelException(ModelErrorCategory.AUTHENTICATION_FAILED, "凭据提供者解析失败", exception);
        }
        if (resolved == null || resolved.isEmpty()) {
            return Optional.empty();
        }
        String key = resolved.get();
        if (key == null || key.isBlank() || !tried.add(key)) {
            return Optional.empty();
        }
        diagnostics.credentialResolved(channel, KeyFingerprint.of(key));
        return Optional.of(key);
    }

    /**
     * 报告一个密钥调用成功。
     *
     * @param key 密钥，可以为空
     */
    public void reportSuccess(String key) {
        if (key != null) {
            credentials.reportSuccess(channel, key);
        }
    }

    /**
     * 报告一个密钥调用失败。
     *
     * @param key 密钥，可以为空
     */
    public void reportFailure(String key) {
        if (key != null) {
            credentials.reportFailure(channel, key);
        }
    }
}

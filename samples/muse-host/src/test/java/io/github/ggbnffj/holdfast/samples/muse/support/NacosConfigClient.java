package io.github.ggbnffj.holdfast.samples.muse.support;

import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * 测试用的极简 Nacos 配置客户端：等就绪、发布、读取、删除。
 *
 * 测试接缝说明：只调用 Nacos 的 HTTP 配置接口，不引额外客户端；发布用表单编码，内容按 YAML 存。
 *
 * @author liushuo
 * @date 2026/12/07
 */
public final class NacosConfigClient {

    /** 就绪探针。 */
    private static final String READINESS = "/v1/console/health/readiness";

    /** 配置接口。 */
    private static final String CONFIGS = "/v1/cs/configs";

    /** HTTP 客户端。 */
    private final HttpClient http = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(3L))
            .build();

    /** Nacos 根地址，以 /nacos 结尾。 */
    private final String baseUrl;

    /**
     * 用服务器地址构造。
     *
     * @param serverAddr 形如 127.0.0.1:8848 的地址
     */
    public NacosConfigClient(String serverAddr) {
        String address = serverAddr.startsWith("http://") || serverAddr.startsWith("https://")
                ? serverAddr : "http://" + serverAddr;
        this.baseUrl = address.endsWith("/nacos") ? address : address + "/nacos";
    }

    /**
     * 等 Nacos 就绪。
     *
     * @param timeout 最长等待时间
     * @throws IOException          网络失败
     * @throws InterruptedException 等待被中断
     */
    public void awaitReady(Duration timeout) throws IOException, InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            try {
                HttpResponse<String> response = http.send(
                        HttpRequest.newBuilder(URI.create(baseUrl + READINESS))
                                .timeout(Duration.ofSeconds(2L)).GET().build(),
                        HttpResponse.BodyHandlers.ofString());
                if (response.statusCode() == 200) {
                    return;
                }
            } catch (IOException ignored) {
                // 还没起来，继续等。
            }
            Thread.sleep(500L);
        }
        throw new IOException("Nacos 未在时限内就绪：" + baseUrl);
    }

    /**
     * 发布一份 YAML 配置，已存在时覆盖。
     *
     * @param dataId  配置标识
     * @param group   分组
     * @param content 配置正文
     * @throws IOException          网络失败
     * @throws InterruptedException 等待被中断
     */
    public void publish(String dataId, String group, String content) throws IOException, InterruptedException {
        Map<String, String> form = new LinkedHashMap<>();
        form.put("dataId", dataId);
        form.put("group", group);
        form.put("content", content);
        form.put("type", "yaml");
        HttpResponse<String> response = http.send(
                HttpRequest.newBuilder(URI.create(baseUrl + CONFIGS))
                        .header("Content-Type", "application/x-www-form-urlencoded; charset=UTF-8")
                        .timeout(Duration.ofSeconds(10L))
                        .POST(HttpRequest.BodyPublishers.ofString(encode(form)))
                        .build(),
                HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() != 200 || !response.body().contains("true")) {
            throw new IOException("Nacos 配置发布失败：" + response.statusCode() + " " + response.body());
        }
    }

    /**
     * 读取一份配置。
     *
     * @param dataId 配置标识
     * @param group  分组
     * @return 配置正文
     * @throws IOException          网络失败
     * @throws InterruptedException 等待被中断
     */
    public String fetch(String dataId, String group) throws IOException, InterruptedException {
        String query = "?dataId=" + encode(dataId) + "&group=" + encode(group);
        HttpResponse<String> response = http.send(
                HttpRequest.newBuilder(URI.create(baseUrl + CONFIGS + query))
                        .timeout(Duration.ofSeconds(10L)).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() != 200) {
            throw new IOException("Nacos 配置读取失败：" + response.statusCode());
        }
        return response.body();
    }

    /**
     * 删除一份配置，忽略删除失败。
     *
     * @param dataId 配置标识
     * @param group  分组
     */
    public void deleteQuietly(String dataId, String group) {
        String query = "?dataId=" + encode(dataId) + "&group=" + encode(group);
        try {
            http.send(HttpRequest.newBuilder(URI.create(baseUrl + CONFIGS + query))
                    .timeout(Duration.ofSeconds(3L)).DELETE().build(),
                    HttpResponse.BodyHandlers.discarding());
        } catch (IOException | InterruptedException ignored) {
            // 测试清理失败不影响结论。
        }
    }

    /**
     * 表单编码。
     *
     * @param form 表单
     * @return 编码后的正文
     */
    private static String encode(Map<String, String> form) {
        return form.entrySet().stream()
                .map(entry -> encode(entry.getKey()) + "=" + encode(entry.getValue()))
                .collect(Collectors.joining("&"));
    }

    /**
     * 编码单个表单值。
     *
     * @param value 值
     * @return 编码结果
     */
    private static String encode(String value) {
        return URLEncoder.encode(value, StandardCharsets.UTF_8);
    }
}

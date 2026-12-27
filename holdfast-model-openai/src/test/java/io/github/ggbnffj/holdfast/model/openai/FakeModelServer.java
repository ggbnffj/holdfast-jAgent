package io.github.ggbnffj.holdfast.model.openai;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.LinkedBlockingQueue;

/**
 * 假模型服务：按排好的脚本回应聊天补全请求，并记录收到的请求。
 *
 * 职责说明：
 * 契约测试的对手方。每个脚本决定一次响应是事件流、错误状态还是中途断流，并能把同一段响应拆成任意大小的字节片写出，
 * 用来模拟切帧与半包。收到的请求连同请求头与正文一起留下，测试据此断言会话标识、消息、工具描述与鉴权头。
 *
 * 约束说明：
 * 只用于测试，响应都是预先排好的，不解析请求语义。脚本按入队顺序一次取一个，取完之后的请求得到 500。
 *
 * @author liushuo
 * @date 2026/12/06
 */
final class FakeModelServer implements AutoCloseable {

    /** 聊天补全的请求路径。 */
    private static final String PATH = "/v1/chat/completions";

    /** 没有排好的脚本时返回的状态。 */
    private static final int NO_REPLY_STATUS = 500;

    /** 没有排好的脚本时返回的正文。 */
    private static final String NO_REPLY_BODY =
            "{\"error\":{\"type\":\"server_error\",\"message\":\"没有排好的回复\"}}";

    /** 内容类型请求头。 */
    private static final String CONTENT_TYPE = "Content-Type";

    /** JSON 的内容类型。 */
    private static final String JSON_TYPE = "application/json";

    /** 事件流的内容类型。 */
    private static final String EVENT_STREAM_TYPE = "text/event-stream";

    /** 真实服务端。 */
    private final HttpServer server;

    /** 排好的回应脚本。 */
    private final BlockingQueue<Reply> replies = new LinkedBlockingQueue<>();

    /** 收到的请求。 */
    private final List<RecordedRequest> requests = new CopyOnWriteArrayList<>();

    /**
     * 用已经建好的服务端构造。
     *
     * @param server 服务端
     */
    private FakeModelServer(HttpServer server) {
        this.server = server;
    }

    /**
     * 在回环地址的随机端口上启动一个假模型服务。
     *
     * @return 假模型服务
     * @throws IOException 端口绑定失败
     */
    static FakeModelServer start() throws IOException {
        HttpServer server = HttpServer.create(new InetSocketAddress(InetAddress.getByName("127.0.0.1"), 0), 0);
        FakeModelServer fake = new FakeModelServer(server);
        server.createContext(PATH, fake::handle);
        server.start();
        return fake;
    }

    /**
     * 渠道根地址，指向本服务的 v1 前缀。
     *
     * @return 渠道根地址
     */
    URI baseUri() {
        return URI.create("http://127.0.0.1:" + server.getAddress().getPort() + "/v1");
    }

    /**
     * 排一个回应脚本。
     *
     * @param reply 回应脚本
     */
    void enqueue(Reply reply) {
        replies.add(reply);
    }

    /**
     * 丢掉还没用到的脚本，让同一个服务端可以按新脚本再跑一遍。
     */
    void clearReplies() {
        replies.clear();
    }

    /**
     * 收到的全部请求，按到达顺序。
     *
     * @return 请求列表
     */
    List<RecordedRequest> requests() {
        return List.copyOf(requests);
    }

    /**
     * 停止服务。
     */
    @Override
    public void close() {
        server.stop(0);
    }

    /**
     * 处理一次请求：记录请求，取一个脚本回应。
     *
     * @param exchange 这一次交换
     * @throws IOException 读写失败
     */
    private void handle(HttpExchange exchange) throws IOException {
        byte[] body = readAll(exchange.getRequestBody());
        Map<String, String> headers = new HashMap<>();
        exchange.getRequestHeaders().forEach((name, values) ->
                headers.put(name.toLowerCase(Locale.ROOT), String.join(",", values)));
        requests.add(new RecordedRequest(exchange.getRequestMethod(), exchange.getRequestURI().getPath(),
                Map.copyOf(headers), new String(body, StandardCharsets.UTF_8)));
        Reply reply = replies.poll();
        if (reply == null) {
            writeJson(exchange, NO_REPLY_STATUS, NO_REPLY_BODY);
            return;
        }
        reply.write(exchange);
    }

    /**
     * 读完一个输入流。
     *
     * @param input 输入流
     * @return 全部字节
     * @throws IOException 读取失败
     */
    private static byte[] readAll(InputStream input) throws IOException {
        try (InputStream stream = input) {
            return stream.readAllBytes();
        }
    }

    /**
     * 回一个 JSON 响应。
     *
     * @param exchange 这一次交换
     * @param status   HTTP 状态
     * @param body     响应正文
     * @throws IOException 写出失败
     */
    private static void writeJson(HttpExchange exchange, int status, String body) throws IOException {
        writeJson(exchange, status, Map.of(), body);
    }

    /**
     * 回一个 JSON 响应，并附加给定的响应头。
     *
     * @param exchange 这一次交换
     * @param status   HTTP 状态
     * @param headers  额外响应头
     * @param body     响应正文
     * @throws IOException 写出失败
     */
    private static void writeJson(HttpExchange exchange, int status, Map<String, String> headers, String body)
            throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().add(CONTENT_TYPE, JSON_TYPE);
        headers.forEach((name, value) -> exchange.getResponseHeaders().add(name, value));
        exchange.sendResponseHeaders(status, bytes.length);
        try (OutputStream output = exchange.getResponseBody()) {
            output.write(bytes);
            output.flush();
        }
    }

    /**
     * 回一个指定状态的 JSON 响应。
     *
     * @param status HTTP 状态
     * @param body   响应正文
     * @return 回应脚本
     */
    static Reply json(int status, String body) {
        return json(status, Map.of(), body);
    }

    /**
     * 回一个带额外响应头的 JSON 响应。
     *
     * @param status  HTTP 状态
     * @param headers 额外响应头
     * @param body    响应正文
     * @return 回应脚本
     */
    static Reply json(int status, Map<String, String> headers, String body) {
        return exchange -> writeJson(exchange, status, headers, body);
    }

    /**
     * 回一段事件流，片段按给定的字符串顺序拼接后一次写出。
     *
     * @param frames 事件流片段
     * @return 回应脚本
     */
    static Reply sse(String... frames) {
        return sseBody(String.join("", frames));
    }

    /**
     * 回一段事件流，正文一次写出。
     *
     * @param body 事件流正文
     * @return 回应脚本
     */
    static Reply sseBody(String body) {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        return exchange -> writeSse(exchange, bytes, bytes.length);
    }

    /**
     * 回一段事件流，正文按固定字节数切片写出，用来模拟切帧与半包。
     *
     * @param body      事件流正文
     * @param chunkSize 每片的最大字节数
     * @return 回应脚本
     */
    static Reply sseSplit(byte[] body, int chunkSize) {
        return exchange -> {
            exchange.getResponseHeaders().add(CONTENT_TYPE, EVENT_STREAM_TYPE);
            exchange.sendResponseHeaders(200, 0);
            try (OutputStream output = exchange.getResponseBody()) {
                int offset = 0;
                while (offset < body.length) {
                    int length = Math.min(chunkSize, body.length - offset);
                    output.write(body, offset, length);
                    output.flush();
                    offset += length;
                }
            }
        };
    }

    /**
     * 回一段只写出前缀就结束的事件流，用来模拟中途断流。
     *
     * @param body   完整的事件流正文
     * @param length 实际写出的字节数
     * @return 回应脚本
     */
    static Reply ssePrefix(byte[] body, int length) {
        return exchange -> writeSse(exchange, body, length);
    }

    /**
     * 写出事件流的字节范围。
     *
     * @param exchange 这一次交换
     * @param body     事件流正文
     * @param length   写出的字节数
     * @throws IOException 写出失败
     */
    private static void writeSse(HttpExchange exchange, byte[] body, int length) throws IOException {
        exchange.getResponseHeaders().add(CONTENT_TYPE, EVENT_STREAM_TYPE);
        exchange.sendResponseHeaders(200, 0);
        try (OutputStream output = exchange.getResponseBody()) {
            output.write(body, 0, length);
            output.flush();
        }
    }

    /**
     * 一次回应脚本。
     */
    @FunctionalInterface
    interface Reply {

        /**
         * 写出这一次回应。
         *
         * @param exchange 这一次交换
         * @throws IOException 写出失败
         */
        void write(HttpExchange exchange) throws IOException;
    }

    /**
     * 收到的一次请求。
     *
     * @param method  请求方法
     * @param path    请求路径
     * @param headers 请求头，键为小写
     * @param body    请求正文
     */
    record RecordedRequest(String method, String path, Map<String, String> headers, String body) {
    }
}

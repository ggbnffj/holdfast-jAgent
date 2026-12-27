package io.github.ggbnffj.holdfast.springboot;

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
 * 端到端测试用的假模型服务：按顺序回放预先排好的事件流，并记录请求。
 *
 * @author liushuo
 * @date 2026/12/06
 */
final class StarterFakeModelServer implements AutoCloseable {

    private static final String PATH = "/v1/chat/completions";
    private static final String CONTENT_TYPE = "Content-Type";
    private static final String EVENT_STREAM = "text/event-stream";
    private static final String JSON_TYPE = "application/json";
    private static final int NO_REPLY = 500;

    private final HttpServer server;
    private final BlockingQueue<Reply> replies = new LinkedBlockingQueue<>();
    private final List<RecordedRequest> requests = new CopyOnWriteArrayList<>();

    private StarterFakeModelServer(HttpServer server) {
        this.server = server;
    }

    static StarterFakeModelServer start() throws IOException {
        HttpServer server = HttpServer.create(new InetSocketAddress(InetAddress.getByName("127.0.0.1"), 0), 0);
        StarterFakeModelServer fake = new StarterFakeModelServer(server);
        server.createContext(PATH, fake::handle);
        server.start();
        return fake;
    }

    URI baseUri() {
        return URI.create("http://127.0.0.1:" + server.getAddress().getPort() + "/v1");
    }

    void enqueue(String reply) {
        byte[] bytes = reply.getBytes(StandardCharsets.UTF_8);
        replies.add(exchange -> {
            exchange.getResponseHeaders().add(CONTENT_TYPE, EVENT_STREAM);
            exchange.sendResponseHeaders(200, bytes.length);
            try (OutputStream output = exchange.getResponseBody()) {
                output.write(bytes);
                output.flush();
            }
        });
    }

    /**
     * 排一个错误 JSON 回应，用来模拟鉴权失败等非流式错误。
     *
     * @param status HTTP 状态
     * @param body   JSON 正文
     */
    void enqueueJson(int status, String body) {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        replies.add(exchange -> {
            exchange.getResponseHeaders().add(CONTENT_TYPE, JSON_TYPE);
            exchange.sendResponseHeaders(status, bytes.length);
            try (OutputStream output = exchange.getResponseBody()) {
                output.write(bytes);
                output.flush();
            }
        });
    }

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

    private void handle(HttpExchange exchange) throws IOException {
        String body = readAll(exchange.getRequestBody());
        Map<String, String> headers = new HashMap<>();
        exchange.getRequestHeaders().forEach((name, values) ->
                headers.put(name.toLowerCase(Locale.ROOT), String.join(",", values)));
        requests.add(new RecordedRequest(body, Map.copyOf(headers)));
        Reply reply = replies.poll();
        if (reply == null) {
            exchange.sendResponseHeaders(NO_REPLY, -1);
            exchange.close();
            return;
        }
        reply.write(exchange);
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

    private static String readAll(InputStream input) throws IOException {
        try (InputStream stream = input) {
            return new String(stream.readAllBytes(), StandardCharsets.UTF_8);
        }
    }

    /**
     * 收到的一次请求。
     *
     * @param body    请求正文
     * @param headers 请求头，键为小写
     */
    record RecordedRequest(String body, Map<String, String> headers) {
    }
}

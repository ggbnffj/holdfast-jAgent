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
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 端到端测试用的假模型服务：按顺序回放预先排好的事件流，并记录请求。
 *
 * 测试接缝说明：
 * 默认每收一个请求就从队列取一份事件流回包。holdRequest 让指定序号的请求挂起不回包，用来把一次运行停在
 * 模型调用途中（模拟发版或实例退出）；awaitRequests 等请求到达，release 放行挂起的请求。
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
    private static final int NEVER = -1;
    private static final long HOLD_LIMIT_SECONDS = 60L;
    private static final long POLL_MILLIS = 5L;

    private final HttpServer server;
    private final BlockingQueue<Reply> replies = new LinkedBlockingQueue<>();
    private final List<RecordedRequest> requests = new CopyOnWriteArrayList<>();
    private final AtomicInteger holdAt = new AtomicInteger(NEVER);
    private final BlockingQueue<Boolean> releases = new LinkedBlockingQueue<>();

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
     * 让第 ordinal 个请求（从一开始数）挂起不回包：请求照常记录，但连接保持到 release 或服务关闭；
     * 它之前的请求照常从队列取事件流回包。
     *
     * @param ordinal 要挂起的请求序号
     */
    void holdRequest(int ordinal) {
        holdAt.set(ordinal);
    }

    /**
     * 等到服务端至少收到指定数量的请求。
     *
     * @param count   期望的最少请求数
     * @param timeout 最长等待时间
     * @return 在时限内收到时为 true
     * @throws InterruptedException 等待被中断
     */
    boolean awaitRequests(int count, Duration timeout) throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (requests.size() < count && System.nanoTime() < deadline) {
            Thread.sleep(POLL_MILLIS);
        }
        return requests.size() >= count;
    }

    /**
     * 放行全部挂起的请求。
     */
    void release() {
        releases.add(Boolean.TRUE);
    }

    /**
     * 停止服务，先放行挂起的请求。
     */
    @Override
    public void close() {
        release();
        server.stop(0);
    }

    private void handle(HttpExchange exchange) throws IOException {
        String body = readAll(exchange.getRequestBody());
        Map<String, String> headers = new HashMap<>();
        exchange.getRequestHeaders().forEach((name, values) ->
                headers.put(name.toLowerCase(Locale.ROOT), String.join(",", values)));
        RecordedRequest request = new RecordedRequest(body, Map.copyOf(headers));
        requests.add(request);
        if (requests.size() == holdAt.get()) {
            try {
                releases.poll(HOLD_LIMIT_SECONDS, TimeUnit.SECONDS);
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
            }
            exchange.close();
            return;
        }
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

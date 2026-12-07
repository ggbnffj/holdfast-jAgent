package io.github.ggbnffj.holdfast.samples.muse.support;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * 测试用的 OpenAI 兼容假模型：支持把一次回复分成两段，由测试分别放行。
 *
 * 测试接缝说明：打开闸门后，第一次调用在发出第一段后停住，等测试放行第二段；未打开闸门时立即回完。
 * 这样经网关读取时，第一段是否在收尾之前到达就能区分代理有没有缓冲整段响应。
 *
 * @author liushuo
 * @date 2026/12/07
 */
public final class FakeModelServer implements AutoCloseable {

    /** 等待测试放行的上限。 */
    private static final long WAIT_SECONDS = 30L;

    /** SSE 片段前缀。 */
    private static final String DATA = "data: ";

    /** 第一段文本。 */
    public static final String FIRST_SEGMENT = "第一段";

    /** 第二段文本。 */
    public static final String SECOND_SEGMENT = "第二段";

    /** HTTP 服务。 */
    private final HttpServer server;

    /** 处理请求的线程池。 */
    private final ExecutorService executor = Executors.newCachedThreadPool();

    /** 保护闸门的锁。 */
    private final Object lock = new Object();

    /** 当前闸门，为空时立即回完。 */
    private Gate gate;

    /**
     * 一扇闸门：第一段与第二段各一个闩。
     */
    private static final class Gate {

        /** 第一段的闩。 */
        private final CountDownLatch first = new CountDownLatch(1);

        /** 第二段的闩。 */
        private final CountDownLatch second = new CountDownLatch(1);
    }

    /**
     * 用已启动的服务与线程池构造。
     *
     * @param server HTTP 服务
     */
    private FakeModelServer(HttpServer server) {
        this.server = server;
    }

    /**
     * 启动假模型。
     *
     * @return 假模型
     * @throws IOException 端口绑定失败
     */
    public static FakeModelServer start() throws IOException {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        FakeModelServer model = new FakeModelServer(server);
        server.createContext("/v1/chat/completions", model::handle);
        server.setExecutor(model.executor);
        server.start();
        return model;
    }

    /**
     * 模型基础地址，含 /v1。
     *
     * @return 基础地址
     */
    public String baseUrl() {
        return "http://127.0.0.1:" + server.getAddress().getPort() + "/v1";
    }

    /**
     * 打开闸门，下一次调用会等测试分两段放行。
     */
    public void armGate() {
        synchronized (lock) {
            gate = new Gate();
        }
    }

    /**
     * 放行第一段。
     */
    public void releaseFirst() {
        synchronized (lock) {
            if (gate != null) {
                gate.first.countDown();
            }
        }
    }

    /**
     * 放行第二段与结束片段。
     */
    public void releaseSecond() {
        synchronized (lock) {
            if (gate != null) {
                gate.second.countDown();
            }
        }
    }

    /**
     * 处理一次模型请求。
     *
     * @param exchange 请求与响应
     * @throws IOException 写出失败
     */
    private void handle(HttpExchange exchange) throws IOException {
        exchange.getRequestBody().readAllBytes();
        Gate current;
        synchronized (lock) {
            current = gate;
        }
        exchange.getResponseHeaders().set("Content-Type", "text/event-stream; charset=utf-8");
        exchange.sendResponseHeaders(200, 0);
        try (OutputStream output = exchange.getResponseBody()) {
            if (current != null && !await(current.first)) {
                return;
            }
            write(output, frame("{\"choices\":[{\"index\":0,\"delta\":{\"content\":\"" + FIRST_SEGMENT
                    + "\"},\"finish_reason\":null}]}"));
            if (current != null && !await(current.second)) {
                return;
            }
            write(output, frame("{\"choices\":[{\"index\":0,\"delta\":{\"content\":\"" + SECOND_SEGMENT
                    + "\"},\"finish_reason\":\"stop\"}]}"));
            write(output, frame("{\"choices\":[],\"usage\":{\"prompt_tokens\":5,\"completion_tokens\":2}}"));
            write(output, DATA + "[DONE]\n\n");
        } finally {
            exchange.close();
        }
    }

    /**
     * 等一个闩。
     *
     * @param latch 闩
     * @return 放行时为 true
     */
    private static boolean await(CountDownLatch latch) {
        try {
            return latch.await(WAIT_SECONDS, TimeUnit.SECONDS);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    /**
     * 编码一条 SSE 帧。
     *
     * @param json 载荷
     * @return 帧文本
     */
    private static String frame(String json) {
        return DATA + json + "\n\n";
    }

    /**
     * 写出一段并立即刷新。
     *
     * @param output 输出
     * @param text   文本
     * @throws IOException 写出失败
     */
    private static void write(OutputStream output, String text) throws IOException {
        output.write(text.getBytes(StandardCharsets.UTF_8));
        output.flush();
    }

    /**
     * 关闭服务与线程池。
     */
    @Override
    public void close() {
        server.stop(0);
        executor.shutdownNow();
    }
}

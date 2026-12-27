package io.github.ggbnffj.holdfast.samples.muse.support;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;

/**
 * 后台逐行读取 SSE 响应，测试可以带超时等待某一行出现。
 *
 * @author liushuo
 * @date 2026/12/07
 */
public final class SseReader implements AutoCloseable {

    /** 流结束的记号。 */
    private static final String END = new String("sse-end");

    /** 读到的行。 */
    private final BlockingQueue<String> lines = new LinkedBlockingQueue<>();

    /** 响应体。 */
    private final InputStream input;

    /** 读取线程。 */
    private final Thread thread;

    /**
     * 开始后台读取。
     *
     * @param input 响应体
     */
    public SseReader(InputStream input) {
        this.input = input;
        this.thread = new Thread(this::read, "muse-sse-reader");
        this.thread.setDaemon(true);
        this.thread.start();
    }

    /**
     * 逐行读取直到流结束。
     */
    private void read() {
        try (BufferedReader reader = new BufferedReader(new InputStreamReader(input, StandardCharsets.UTF_8))) {
            String line;
            while ((line = reader.readLine()) != null) {
                lines.offer(line);
            }
        } catch (IOException ignored) {
            // 客户端主动断开时读线程以异常结束。
        } finally {
            lines.offer(END);
        }
    }

    /**
     * 等一行满足条件。
     *
     * @param predicate 条件
     * @param timeout   最长等待时间
     * @return 在时限内等到时为 true
     * @throws InterruptedException 等待被中断
     */
    public boolean await(Predicate<String> predicate, Duration timeout) throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (true) {
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0L) {
                return false;
            }
            String line = lines.poll(remaining, TimeUnit.NANOSECONDS);
            if (line == null || line == END) {
                return false;
            }
            if (predicate.test(line)) {
                return true;
            }
        }
    }

    /**
     * 逐行收集直到满足结束条件、流结束或超时。
     *
     * @param stop    结束条件，匹配到的那一行也会被收集
     * @param timeout 最长等待时间
     * @return 收集到的行，按到达顺序
     * @throws InterruptedException 等待被中断
     */
    public List<String> collectUntil(Predicate<String> stop, Duration timeout) throws InterruptedException {
        List<String> collected = new ArrayList<>();
        long deadline = System.nanoTime() + timeout.toNanos();
        while (true) {
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0L) {
                return collected;
            }
            String line = lines.poll(remaining, TimeUnit.NANOSECONDS);
            if (line == null || line == END) {
                return collected;
            }
            collected.add(line);
            if (stop.test(line)) {
                return collected;
            }
        }
    }

    /**
     * 逐行收集直到流结束或超时。
     *
     * @param timeout 最长等待时间
     * @return 收集到的行，按到达顺序
     * @throws InterruptedException 等待被中断
     */
    public List<String> collectAll(Duration timeout) throws InterruptedException {
        return collectUntil(line -> false, timeout);
    }

    /**
     * 断开连接。
     */
    @Override
    public void close() {
        try {
            input.close();
        } catch (IOException ignored) {
            // 断开时的异常不影响测试结论。
        }
        thread.interrupt();
    }
}

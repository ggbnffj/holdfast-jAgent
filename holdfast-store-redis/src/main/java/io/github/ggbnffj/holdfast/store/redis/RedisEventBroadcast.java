package io.github.ggbnffj.holdfast.store.redis;

import io.github.ggbnffj.holdfast.port.EventBroadcast;
import io.github.ggbnffj.holdfast.store.redis.internal.JedisCommands;
import io.github.ggbnffj.holdfast.store.redis.internal.RedisCommands;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;

/**
 * Redis 事件广播：只广播会话标识与顺序号，订阅方唤醒本实例的 SSE 连接。
 *
 * 职责说明：
 * 发布与订阅都在独立线程上完成，不阻塞运行线程。载荷是冒号分隔的会话标识与顺序号，不含条目正文。
 * 订阅连接断开时按配置周期重连，期间只影响实时性，轮询兜底仍然有效。发布失败、消息格式错误与重连都累加计数。
 *
 * 约束说明：
 * 默认关闭，由 starter 在 holdfast.redis.enabled 打开时装配。数据库是唯一事实源，本适配器不保存任何消息。
 * 关闭后停止接收、断开连接并结束后台线程，重复调用无副作用。
 *
 * @author liushuo
 * @date 2026/12/09
 */
public final class RedisEventBroadcast implements EventBroadcast {

    /** 适配器日志。 */
    private static final Logger LOGGER = LoggerFactory.getLogger(RedisEventBroadcast.class);

    /** 默认频道。 */
    public static final String DEFAULT_CHANNEL = "holdfast:entries";

    /** 发布队列容量。 */
    private static final int PUBLISH_CAPACITY = 4096;

    /** 发布线程名。 */
    private static final String PUBLISH_THREAD = "holdfast-redis-publish";

    /** 订阅线程名。 */
    private static final String SUBSCRIBE_THREAD = "holdfast-redis-subscribe";

    /** 默认连接与读写超时。 */
    private static final Duration DEFAULT_TIMEOUT = Duration.ofSeconds(2);

    /** 默认重连周期。 */
    private static final Duration DEFAULT_RECONNECT = Duration.ofSeconds(5);

    /** 构造线程的方法引用，统一交给下面的工厂命名，不在别处自行创建线程。 */
    private static final java.util.function.Function<Runnable, Thread> THREAD_CREATOR = Thread::new;

    /** 订阅监听器。 */
    private final List<Consumer<Signal>> listeners = new CopyOnWriteArrayList<>();

    /** Redis 命令接缝。 */
    private final RedisCommands commands;

    /** 频道。 */
    private final String channel;

    /** 重连周期。 */
    private final Duration reconnectInterval;

    /** 是否仍在运行。 */
    private final AtomicBoolean running = new AtomicBoolean(true);

    /** 发布执行器。 */
    private final ExecutorService publisher;

    /** 已经入队的发布数。 */
    private final AtomicLong sent = new AtomicLong();

    /** 已经收到的消息数。 */
    private final AtomicLong received = new AtomicLong();

    /** 降级次数：发布失败、格式错误或订阅中断。 */
    private final AtomicLong degraded = new AtomicLong();

    /** 订阅重连次数。 */
    private final AtomicLong reconnects = new AtomicLong();

    /** 发布队列满时丢弃的信号数。 */
    private final AtomicLong dropped = new AtomicLong();

    /** 订阅线程，第一次订阅时启动。 */
    private Thread subscriber;

    /**
     * 用地址、认证、TLS、超时、重连周期与频道构造。
     *
     * @param address          连接地址，形式为 host:port
     * @param password         密码，可空
     * @param ssl              是否启用 TLS
     * @param timeout          连接与读写超时，空或非正数时取默认两秒
     * @param reconnectInterval 重连周期，空或非正数时取默认五秒
     * @param channel          频道，空白时取默认频道
     */
    public RedisEventBroadcast(String address, String password, boolean ssl, Duration timeout,
            Duration reconnectInterval, String channel) {
        this(commands(address, password, ssl, timeout), reconnectInterval, channel);
    }

    /**
     * 用命令接缝、重连周期与频道构造，供测试注入替身。
     *
     * @param commands          Redis 命令接缝
     * @param reconnectInterval 重连周期
     * @param channel           频道
     */
    RedisEventBroadcast(RedisCommands commands, Duration reconnectInterval, String channel) {
        this.commands = Objects.requireNonNull(commands, "Redis 命令接缝不能为空");
        this.channel = channel == null || channel.isBlank() ? DEFAULT_CHANNEL : channel.strip();
        this.reconnectInterval = reconnectInterval == null || reconnectInterval.isZero()
                || reconnectInterval.isNegative() ? DEFAULT_RECONNECT : reconnectInterval;
        this.publisher = new ThreadPoolExecutor(1, 1, 0L, TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(PUBLISH_CAPACITY), runnable -> daemon(runnable, PUBLISH_THREAD),
                (runnable, executor) -> dropped.incrementAndGet());
    }

    /**
     * 发布一个唤醒信号。队列满时丢弃并计数，不阻塞调用线程。
     *
     * @param sessionId 会话标识
     * @param seq       条目顺序号
     */
    @Override
    public void publish(String sessionId, long seq) {
        if (sessionId == null || sessionId.isBlank() || seq < 1L || !running.get()) {
            return;
        }
        String payload = sessionId + ":" + seq;
        try {
            publisher.execute(() -> send(payload));
        } catch (RejectedExecutionException exception) {
            dropped.incrementAndGet();
        }
    }

    /**
     * 订阅唤醒信号。
     *
     * @param listener 信号监听器
     * @return 取消订阅的凭据
     */
    @Override
    public AutoCloseable subscribe(Consumer<Signal> listener) {
        Objects.requireNonNull(listener, "信号监听器不能为空");
        listeners.add(listener);
        startSubscriber();
        return () -> listeners.remove(listener);
    }

    /**
     * 关闭广播：停止接收、断开订阅连接并结束后台线程。重复调用无副作用。
     */
    @Override
    public void close() {
        if (!running.compareAndSet(true, false)) {
            return;
        }
        publisher.shutdownNow();
        try {
            commands.close();
        } catch (RuntimeException exception) {
            LOGGER.warn("关闭 Redis 事件广播时出错：{}", exception.getMessage());
        }
        Thread thread;
        synchronized (this) {
            thread = subscriber;
            subscriber = null;
        }
        if (thread != null) {
            thread.interrupt();
        }
    }

    /**
     * 已经成功入队的发布数。
     *
     * @return 发布数
     */
    public long sentCount() {
        return sent.get();
    }

    /**
     * 已经收到的消息数。
     *
     * @return 收到数
     */
    public long receivedCount() {
        return received.get();
    }

    /**
     * 降级次数。
     *
     * @return 降级次数
     */
    public long degradedCount() {
        return degraded.get();
    }

    /**
     * 订阅重连次数。
     *
     * @return 重连次数
     */
    public long reconnectCount() {
        return reconnects.get();
    }

    /**
     * 发布队列满时丢弃的信号数。
     *
     * @return 丢弃数
     */
    public long droppedCount() {
        return dropped.get();
    }

    /**
     * 真实发送一条消息，失败时降级计数。
     *
     * @param payload 载荷
     */
    private void send(String payload) {
        try {
            commands.publish(channel, payload);
            sent.incrementAndGet();
        } catch (RuntimeException exception) {
            degraded.incrementAndGet();
            LOGGER.warn("Redis 广播发送失败，改由轮询兜底：{}", exception.getMessage());
        }
    }

    /**
     * 第一次订阅时启动后台订阅线程。
     */
    private synchronized void startSubscriber() {
        if (subscriber != null || !running.get()) {
            return;
        }
        subscriber = daemon(this::subscribeLoop, SUBSCRIBE_THREAD);
        subscriber.start();
    }

    /**
     * 订阅循环：连接断开时重连并计数，关闭后退出。
     */
    private void subscribeLoop() {
        while (running.get()) {
            try {
                commands.subscribe(channel, this::receive, () -> {
                });
            } catch (RuntimeException exception) {
                if (running.get()) {
                    degraded.incrementAndGet();
                    LOGGER.warn("Redis 订阅中断，稍后重连：{}", exception.getMessage());
                }
            }
            if (!running.get()) {
                return;
            }
            reconnects.incrementAndGet();
            try {
                Thread.sleep(reconnectInterval.toMillis());
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    /**
     * 收到一条消息：解析会话标识与顺序号后交给全部监听器。
     *
     * @param payload 载荷
     */
    private void receive(String payload) {
        int separator = payload == null ? -1 : payload.lastIndexOf(':');
        if (separator <= 0 || separator == payload.length() - 1) {
            degraded.incrementAndGet();
            return;
        }
        String sessionId = payload.substring(0, separator);
        long seq;
        try {
            seq = Long.parseLong(payload.substring(separator + 1));
        } catch (NumberFormatException exception) {
            degraded.incrementAndGet();
            return;
        }
        if (seq < 1L) {
            degraded.incrementAndGet();
            return;
        }
        received.incrementAndGet();
        Signal signal = new Signal(sessionId, seq);
        for (Consumer<Signal> listener : listeners) {
            try {
                listener.accept(signal);
            } catch (RuntimeException exception) {
                degraded.incrementAndGet();
            }
        }
    }

    /**
     * 创建真实 Redis 命令接缝。
     *
     * @param address  地址
     * @param password 密码
     * @param ssl      是否启用 TLS
     * @param timeout  超时
     * @return 命令接缝
     */
    private static RedisCommands commands(String address, String password, boolean ssl, Duration timeout) {
        Objects.requireNonNull(address, "Redis 地址不能为空");
        int separator = address.lastIndexOf(':');
        if (separator <= 0 || separator == address.length() - 1) {
            throw new IllegalArgumentException("Redis 地址必须是 host:port 形式，实际是 " + address);
        }
        String host = address.substring(0, separator);
        int port;
        try {
            port = Integer.parseInt(address.substring(separator + 1));
        } catch (NumberFormatException exception) {
            throw new IllegalArgumentException("Redis 端口不是数字：" + address, exception);
        }
        Duration effective = timeout == null || timeout.isZero() || timeout.isNegative()
                ? DEFAULT_TIMEOUT : timeout;
        return new JedisCommands(host, port, password, ssl, effective);
    }

    /**
     * 创建一个守护线程。
     *
     * @param runnable 任务
     * @param name     线程名
     * @return 线程
     */
    private static Thread daemon(Runnable runnable, String name) {
        Thread thread = THREAD_CREATOR.apply(runnable);
        thread.setName(name);
        thread.setDaemon(true);
        return thread;
    }
}

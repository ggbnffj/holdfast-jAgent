package io.github.ggbnffj.holdfast.store.redis.internal;

import redis.clients.jedis.DefaultJedisClientConfig;
import redis.clients.jedis.HostAndPort;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPooled;
import redis.clients.jedis.JedisPubSub;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

/**
 * Jedis 实现：发布走连接池，订阅独占一条连接。
 *
 * 职责说明：
 * 读取地址、认证、TLS 与超时配置，创建发布连接池与订阅连接。关闭时断开订阅连接，让阻塞调用尽快退出。
 *
 * 约束说明：
 * 属于适配器内部，不在公开面上。地址必须是 host:port 形式；超时与认证可以为空。
 *
 * @author liushuo
 * @date 2026/12/09
 */
public final class JedisCommands implements RedisCommands {

    /** 订阅连接，关闭时用来打断阻塞。 */
    private final AtomicReference<Jedis> subscriber = new AtomicReference<>();

    /** 发布连接池。 */
    private final JedisPooled pool;

    /** 服务地址。 */
    private final HostAndPort address;

    /** 客户端配置。 */
    private final DefaultJedisClientConfig config;

    /**
     * 用地址、密码、TLS、超时与重连间隔构造。
     *
     * @param host            主机
     * @param port            端口
     * @param password        密码，可空
     * @param ssl             是否启用 TLS
     * @param timeout         连接与读写超时
     */
    public JedisCommands(String host, int port, String password, boolean ssl, Duration timeout) {
        this.address = new HostAndPort(Objects.requireNonNull(host, "Redis 主机不能为空"), port);
        DefaultJedisClientConfig.Builder builder = DefaultJedisClientConfig.builder()
                .connectionTimeoutMillis((int) timeout.toMillis())
                .socketTimeoutMillis((int) timeout.toMillis())
                .ssl(ssl);
        if (password != null && !password.isBlank()) {
            builder.password(password);
        }
        this.config = builder.build();
        this.pool = new JedisPooled(address, config);
    }

    /**
     * 发布一条消息。
     *
     * @param channel 频道
     * @param payload 载荷
     */
    @Override
    public void publish(String channel, String payload) {
        pool.publish(channel, payload);
    }

    /**
     * 阻塞订阅一个频道。
     *
     * @param channel   频道
     * @param listener  消息监听器
     * @param connected 连接建立时回调
     */
    @Override
    public void subscribe(String channel, Consumer<String> listener, Runnable connected) {
        Jedis connection = new Jedis(address, config);
        subscriber.set(connection);
        try {
            connection.subscribe(new JedisPubSub() {

                /**
                 * 订阅建立后回调。
                 *
                 * @param subscribedChannel 频道
                 * @param count             订阅数
                 */
                @Override
                public void onSubscribe(String subscribedChannel, int count) {
                    connected.run();
                }

                /**
                 * 收到消息时交给监听器。
                 *
                 * @param subscribedChannel 频道
                 * @param message           消息
                 */
                @Override
                public void onMessage(String subscribedChannel, String message) {
                    listener.accept(message);
                }
            }, channel);
        } finally {
            subscriber.compareAndSet(connection, null);
            connection.close();
        }
    }

    /**
     * 关闭发布连接池与订阅连接。
     */
    @Override
    public void close() {
        Jedis connection = subscriber.getAndSet(null);
        if (connection != null) {
            connection.close();
        }
        pool.close();
    }
}

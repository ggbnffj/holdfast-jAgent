package io.github.ggbnffj.holdfast.store.redis.internal;

import java.util.function.Consumer;

/**
 * Redis 的底层命令接缝：发布、阻塞订阅与关闭，便于用测试替身替换真实连接。
 *
 * 职责说明：
 * 适配器只依赖这三个动作。真实实现使用 Jedis；测试实现可以立即返回、抛错或阻塞，从而覆盖降级与重连。
 *
 * 约束说明：
 * 属于适配器内部，不在公开面上。订阅在独立线程上执行并阻塞到关闭；发布不得抛异常由适配器捕获。
 *
 * @author liushuo
 * @date 2026/12/09
 */
public interface RedisCommands extends AutoCloseable {

    /**
     * 发布一条消息。
     *
     * @param channel 频道
     * @param payload 载荷
     */
    void publish(String channel, String payload);

    /**
     * 阻塞订阅一个频道，直到连接关闭或出错。
     *
     * @param channel   频道
     * @param listener  消息监听器
     * @param connected 连接建立时回调
     */
    void subscribe(String channel, Consumer<String> listener, Runnable connected);

    /**
     * 关闭连接，打断阻塞中的订阅。
     */
    @Override
    void close();
}

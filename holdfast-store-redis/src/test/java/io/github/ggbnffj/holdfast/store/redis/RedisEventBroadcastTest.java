package io.github.ggbnffj.holdfast.store.redis;

import io.github.ggbnffj.holdfast.port.EventBroadcast;
import io.github.ggbnffj.holdfast.store.redis.internal.RedisCommands;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Redis 广播适配器的验收测试：最小载荷、跨实例唤醒、重复与乱序、发布失败降级、订阅重连恢复与非阻塞。
 *
 * 测试接缝说明：
 * 用一个共享的假 Redis 中枢连接两个命令替身，模拟两个实例连同一个 Redis；订阅用阻塞队列投递消息，
 * 后台线程的观察点用闩与短超时，不依赖真实时延。中枢记录原始载荷，用来断言广播不含条目正文。
 *
 * @author liushuo
 * @date 2026/12/09
 */
class RedisEventBroadcastTest {

    /** 等待后台线程的时间上限。 */
    private static final Duration WAIT = Duration.ofSeconds(2);

    /** 频道名。 */
    private static final String CHANNEL = "entries";

    @Test
    void shouldPublishOnlyTheSessionIdAndSequence() throws Exception {
        Hub hub = new Hub();
        Commands commands = new Commands(hub);
        RedisEventBroadcast broadcast = new RedisEventBroadcast(commands, Duration.ofMillis(5), CHANNEL);
        try {
            broadcast.publish("s1", 7L);

            await(() -> broadcast.sentCount() == 1L);
            assertThat(hub.messages).containsExactly("s1:7");
            assertThat(hub.messages.get(0)).doesNotContain("答", "参数", "sk-");
        } finally {
            broadcast.close();
        }
    }

    @Test
    void shouldDeliverASignalToSubscribers() throws Exception {
        Hub hub = new Hub();
        Commands commands = new Commands(hub);
        RedisEventBroadcast broadcast = new RedisEventBroadcast(commands, Duration.ofMillis(5), CHANNEL);
        List<EventBroadcast.Signal> received = new CopyOnWriteArrayList<>();
        try {
            broadcast.subscribe(received::add);
            commands.awaitSubscribed();

            broadcast.publish("s1", 9L);

            await(() -> received.size() == 1);
            assertThat(received).containsExactly(new EventBroadcast.Signal("s1", 9L));
            assertThat(broadcast.receivedCount()).isEqualTo(1L);
            assertThat(broadcast.sentCount()).isEqualTo(1L);
        } finally {
            broadcast.close();
        }
    }

    /**
     * 两个实例共享同一个假 Redis：一个发布、另一个订阅，收到的仍是只含会话标识与顺序号的信号。
     *
     * @throws Exception 等待订阅与投递时出错
     */
    @Test
    void shouldWakeAnotherInstanceAcrossTheSharedHub() throws Exception {
        Hub hub = new Hub();
        Commands publisherCommands = new Commands(hub);
        Commands subscriberCommands = new Commands(hub);
        RedisEventBroadcast publisher = new RedisEventBroadcast(publisherCommands, Duration.ofMillis(5), CHANNEL);
        RedisEventBroadcast subscriber = new RedisEventBroadcast(subscriberCommands, Duration.ofMillis(5), CHANNEL);
        List<EventBroadcast.Signal> received = new CopyOnWriteArrayList<>();
        try {
            subscriber.subscribe(received::add);
            subscriberCommands.awaitSubscribed();

            publisher.publish("s2", 11L);

            await(() -> received.size() == 1);
            assertThat(received).containsExactly(new EventBroadcast.Signal("s2", 11L));
            assertThat(hub.messages).containsExactly("s2:11");
            assertThat(publisher.sentCount()).isEqualTo(1L);
            assertThat(subscriber.receivedCount()).isEqualTo(1L);
            assertThat(subscriber.sentCount()).isZero();
        } finally {
            subscriber.close();
            publisher.close();
        }
    }

    /**
     * 同一顺序号重复两次、顺序号回退（先 9 后 7）：适配器不抛异常、不丢失信号，正确性由订阅方按存储补读保证。
     *
     * @throws Exception 等待投递时出错
     */
    @Test
    void shouldTolerateDuplicateAndOutOfOrderSignals() throws Exception {
        Hub hub = new Hub();
        Commands commands = new Commands(hub);
        RedisEventBroadcast broadcast = new RedisEventBroadcast(commands, Duration.ofMillis(5), CHANNEL);
        List<EventBroadcast.Signal> received = new CopyOnWriteArrayList<>();
        try {
            broadcast.subscribe(received::add);
            commands.awaitSubscribed();

            broadcast.publish("s1", 9L);
            broadcast.publish("s1", 9L);
            broadcast.publish("s1", 7L);

            await(() -> received.size() == 3);
            assertThat(received).containsExactly(
                    new EventBroadcast.Signal("s1", 9L),
                    new EventBroadcast.Signal("s1", 9L),
                    new EventBroadcast.Signal("s1", 7L));
            assertThat(broadcast.sentCount()).isEqualTo(3L);
            assertThat(broadcast.receivedCount()).isEqualTo(3L);
            assertThat(broadcast.degradedCount()).isZero();
        } finally {
            broadcast.close();
        }
    }

    @Test
    void shouldCountDegradationWhenPublishingFails() throws Exception {
        Hub hub = new Hub();
        Commands commands = new Commands(hub);
        commands.publishFailure = true;
        RedisEventBroadcast broadcast = new RedisEventBroadcast(commands, Duration.ofMillis(5), CHANNEL);
        try {
            broadcast.publish("s1", 1L);

            await(() -> broadcast.degradedCount() == 1L);
            assertThat(broadcast.sentCount()).isZero();
        } finally {
            broadcast.close();
        }
    }

    /**
     * 发布动作即使底层阻塞，也必须立即返回：调用方是运行线程，不能被 Redis 拖住。
     *
     * @throws Exception 等待发送完成时出错
     */
    @Test
    void shouldNotBlockTheCallerWhenPublishingIsSlow() throws Exception {
        Hub hub = new Hub();
        Commands commands = new Commands(hub);
        commands.publishDelayMillis = 500L;
        RedisEventBroadcast broadcast = new RedisEventBroadcast(commands, Duration.ofMillis(5), CHANNEL);
        try {
            long start = System.nanoTime();
            broadcast.publish("s1", 3L);
            long elapsedMillis = Duration.ofNanos(System.nanoTime() - start).toMillis();

            assertThat(elapsedMillis).as("发布不得阻塞调用线程").isLessThan(250L);
            await(() -> broadcast.sentCount() == 1L);
        } finally {
            broadcast.close();
        }
    }

    /**
     * 订阅连续失败时降级计数增长；Redis 恢复后重新订阅并继续投递。
     *
     * @throws Exception 等待重连与投递时出错
     */
    @Test
    void shouldRecoverAfterTheSubscriptionKeepsFailing() throws Exception {
        Hub hub = new Hub();
        Commands commands = new Commands(hub);
        commands.remainingSubscribeFailures.set(3);
        RedisEventBroadcast broadcast = new RedisEventBroadcast(commands, Duration.ofMillis(5), CHANNEL);
        List<EventBroadcast.Signal> received = new CopyOnWriteArrayList<>();
        try {
            broadcast.subscribe(received::add);

            commands.awaitSubscribed();
            assertThat(broadcast.reconnectCount()).isGreaterThanOrEqualTo(3L);
            assertThat(broadcast.degradedCount()).isGreaterThanOrEqualTo(3L);

            broadcast.publish("s1", 5L);

            await(() -> received.size() == 1);
            assertThat(received).containsExactly(new EventBroadcast.Signal("s1", 5L));
        } finally {
            broadcast.close();
        }
    }

    @Test
    void shouldReconnectAfterTheSubscriptionBreaks() throws Exception {
        Hub hub = new Hub();
        Commands commands = new Commands(hub);
        commands.remainingSubscribeFailures.set(1);
        RedisEventBroadcast broadcast = new RedisEventBroadcast(commands, Duration.ofMillis(5), CHANNEL);
        try {
            broadcast.subscribe(signal -> {
            });
            commands.awaitSubscribed();

            assertThat(broadcast.reconnectCount()).isGreaterThanOrEqualTo(1L);
            assertThat(broadcast.degradedCount()).isGreaterThanOrEqualTo(1L);
        } finally {
            broadcast.close();
        }
    }

    /**
     * 等待条件成立，超过时限则失败。
     *
     * @param condition 条件
     * @throws InterruptedException 等待被中断
     */
    private static void await(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + WAIT.toNanos();
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.onSpinWait();
        }
        assertThat(condition.getAsBoolean()).isTrue();
    }

    /**
     * 共享的假 Redis 中枢：记录原始载荷，并按频道把消息投给已订阅的命令替身。
     */
    private static final class Hub {

        /** 发布过的原始载荷。 */
        private final List<String> messages = new CopyOnWriteArrayList<>();

        /** 频道到订阅者的映射。 */
        private final Map<String, List<Commands>> subscribers = new ConcurrentHashMap<>();

        /**
         * 记录并投递一条消息。
         *
         * @param channel 频道
         * @param payload 载荷
         */
        void publish(String channel, String payload) {
            messages.add(payload);
            for (Commands subscriber : subscribers.getOrDefault(channel, List.of())) {
                subscriber.offer(payload);
            }
        }

        /**
         * 登记一个订阅者。
         *
         * @param channel    频道
         * @param subscriber 订阅者
         */
        void subscribe(String channel, Commands subscriber) {
            subscribers.computeIfAbsent(channel, ignored -> new CopyOnWriteArrayList<>()).add(subscriber);
        }

        /**
         * 移除一个订阅者。
         *
         * @param channel    频道
         * @param subscriber 订阅者
         */
        void unsubscribe(String channel, Commands subscriber) {
            List<Commands> channelSubscribers = subscribers.get(channel);
            if (channelSubscribers == null) {
                return;
            }
            channelSubscribers.remove(subscriber);
            if (channelSubscribers.isEmpty()) {
                subscribers.remove(channel, channelSubscribers);
            }
        }
    }

    /**
     * 假的 Redis 命令接缝：发布转发给中枢，订阅用阻塞队列接收消息并阻塞到关闭。
     */
    private static final class Commands implements RedisCommands {

        /** 所属中枢。 */
        private final Hub hub;

        /** 订阅消息队列。 */
        private final BlockingQueue<String> inbox = new LinkedBlockingQueue<>();

        /** 关闭闩，用来放开阻塞中的订阅。 */
        private final CountDownLatch closed = new CountDownLatch(1);

        /** 订阅建立闩。 */
        private final CountDownLatch subscribed = new CountDownLatch(1);

        /** 发布是否失败。 */
        private volatile boolean publishFailure;

        /** 发布前的人为延迟毫秒数，用来验证调用方不被阻塞。 */
        private volatile long publishDelayMillis;

        /** 订阅前还要失败几次。 */
        private final AtomicInteger remainingSubscribeFailures = new AtomicInteger();

        /**
         * 用所属中枢构造。
         *
         * @param hub 中枢
         */
        private Commands(Hub hub) {
            this.hub = hub;
        }

        /**
         * 发布一条消息，必要时先延迟或抛错。
         *
         * @param channel 频道
         * @param payload 载荷
         */
        @Override
        public void publish(String channel, String payload) {
            if (publishDelayMillis > 0L) {
                try {
                    Thread.sleep(publishDelayMillis);
                } catch (InterruptedException exception) {
                    Thread.currentThread().interrupt();
                }
            }
            if (publishFailure) {
                throw new IllegalStateException("发布失败");
            }
            hub.publish(channel, payload);
        }

        /**
         * 订阅：按剩余次数先失败，之后登记到中枢并阻塞消费消息，直到关闭。
         *
         * @param channel   频道
         * @param listener  消息监听器
         * @param connected 连接建立回调
         */
        @Override
        public void subscribe(String channel, Consumer<String> listener, Runnable connected) {
            if (remainingSubscribeFailures.getAndUpdate(current -> current > 0 ? current - 1 : 0) > 0) {
                throw new IllegalStateException("订阅失败");
            }
            hub.subscribe(channel, this);
            connected.run();
            subscribed.countDown();
            try {
                while (closed.getCount() > 0) {
                    String payload = inbox.poll(5L, TimeUnit.MILLISECONDS);
                    if (payload != null) {
                        listener.accept(payload);
                    }
                }
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
            } finally {
                hub.unsubscribe(channel, this);
            }
        }

        /**
         * 把消息放进订阅队列。
         *
         * @param payload 载荷
         */
        void offer(String payload) {
            inbox.offer(payload);
        }

        /**
         * 等待订阅建立。
         *
         * @throws InterruptedException 等待被中断
         */
        void awaitSubscribed() throws InterruptedException {
            assertThat(subscribed.await(WAIT.toMillis(), TimeUnit.MILLISECONDS)).isTrue();
        }

        /**
         * 关闭订阅。
         */
        @Override
        public void close() {
            closed.countDown();
        }
    }
}

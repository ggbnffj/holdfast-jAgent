package io.github.ggbnffj.holdfast.port;

import java.util.Objects;
import java.util.function.Consumer;

/**
 * 事件广播端口：跨实例的「会话标识加顺序号」唤醒信号。
 *
 * 职责说明：
 * 条目落库之后广播一个最小载荷，订阅方据此唤醒本实例的 SSE 连接去条目存储补读。数据库仍是唯一事实源，
 * 广播丢失、重复或乱序只影响实时性，不影响正确性。
 *
 * 约束说明：
 * 载荷只含会话标识与顺序号，不含条目正文。发布与订阅都必须立即返回，不得阻塞运行线程；
 * 无法发布时由实现自行降级，轮询兜底仍然有效。
 *
 * @author liushuo
 * @date 2026/12/09
 */
public interface EventBroadcast extends AutoCloseable {

    /**
     * 发布一个唤醒信号。实现不得阻塞调用线程，也不得抛异常。
     *
     * @param sessionId 会话标识
     * @param seq       条目顺序号
     */
    void publish(String sessionId, long seq);

    /**
     * 订阅唤醒信号。
     *
     * @param listener 信号监听器
     * @return 取消订阅的凭据
     */
    AutoCloseable subscribe(Consumer<Signal> listener);

    /**
     * 关闭广播与全部订阅。重复调用无副作用。
     */
    @Override
    void close();

    /**
     * 一个唤醒信号：只含会话标识与顺序号。
     *
     * @param sessionId 会话标识
     * @param seq       条目顺序号
     */
    record Signal(String sessionId, long seq) {

        /**
         * 校验会话标识存在，顺序号为正数。
         */
        public Signal {
            Objects.requireNonNull(sessionId, "会话标识不能为空");
            if (seq < 1L) {
                throw new IllegalArgumentException("顺序号必须是正数，实际是 " + seq);
            }
        }
    }
}

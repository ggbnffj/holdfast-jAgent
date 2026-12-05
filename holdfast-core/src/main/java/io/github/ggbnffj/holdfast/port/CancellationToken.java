package io.github.ggbnffj.holdfast.port;

import java.util.Optional;

/**
 * 取消令牌：工具与内核共享的只读取消信号。
 *
 * 职责说明：
 * 运行被取消后，令牌变为已取消，并带上调用方给出的原因。工具通过调用上下文拿到它，在长循环里主动轮询；
 * 线程中断是另一路信号，两者都要检查，才能既响应取消又不丢中断。
 *
 * 约束说明：
 * 令牌只读，取消由内核登记。没有取消时用 none()，它永远返回未取消。
 *
 * @author liushuo
 * @date 2026/12/06
 */
public interface CancellationToken {

    /** 永远不会取消的令牌。 */
    CancellationToken NONE = new CancellationToken() {

        /**
         * 永远未取消。
         *
         * @return false
         */
        @Override
        public boolean isCancelled() {
            return false;
        }

        /**
         * 永远没有原因。
         *
         * @return 空
         */
        @Override
        public Optional<String> reason() {
            return Optional.empty();
        }
    };

    /**
     * 是否已经请求取消。
     *
     * @return 已请求取消时为 true
     */
    boolean isCancelled();

    /**
     * 调用方给出的取消原因。
     *
     * @return 原因，没有时为空
     */
    Optional<String> reason();

    /**
     * 永远不会取消的令牌。
     *
     * @return 未取消令牌
     */
    static CancellationToken none() {
        return NONE;
    }
}

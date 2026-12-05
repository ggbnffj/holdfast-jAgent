package io.github.ggbnffj.holdfast.internal.port;

import java.time.Instant;

/**
 * 系统时钟：时钟端口在生产环境的适配器。
 *
 * 职责说明：
 * 直接读取操作系统的当前时间，用来给受理时间、结束时间这类记录打点。
 *
 * @author liushuo
 * @date 2026/12/05
 */
public final class SystemClock implements Clock {

    /**
     * 创建一个系统时钟。
     */
    public SystemClock() {
    }

    /**
     * 操作系统的当前时间。
     *
     * @return 当前时间
     */
    @Override
    public Instant now() {
        return Instant.now();
    }

    /**
     * 操作系统的单调时钟。接口说明见时钟端口。
     *
     * @return 单调递增的纳秒数
     */
    @Override
    public long nanoTime() {
        return System.nanoTime();
    }
}

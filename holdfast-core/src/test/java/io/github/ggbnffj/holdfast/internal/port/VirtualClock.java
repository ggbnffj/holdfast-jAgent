package io.github.ggbnffj.holdfast.internal.port;

import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * 虚拟时钟：时间只在测试拨动时才前进，用来验证租约过期与各类超时，不用 sleep。
 *
 * 职责说明：
 * 实现内核内部的时钟端口。起点固定，测试调用 advance 让时间走过指定的长度。
 *
 * @author liushuo
 * @date 2026/12/05
 */
public final class VirtualClock implements Clock {

    private static final String START = "2026-01-01T00:00:00Z";

    private final AtomicReference<Instant> now = new AtomicReference<>(Instant.parse(START));
    private final AtomicLong nanoTime = new AtomicLong();

    /**
     * 取当前时间。
     *
     * @return 当前时间
     */
    @Override
    public Instant now() {
        return now.get();
    }

    /**
     * 单调时钟的纳秒读数。接口说明见时钟端口。
     *
     * @return 单调递增的纳秒数
     */
    @Override
    public long nanoTime() {
        return nanoTime.get();
    }

    /**
     * 让时间走过指定的长度，墙钟与单调时钟一起前进。
     *
     * @param duration 要走过的长度
     */
    public void advance(Duration duration) {
        now.updateAndGet(current -> current.plus(duration));
        nanoTime.addAndGet(duration.toNanos());
    }
}

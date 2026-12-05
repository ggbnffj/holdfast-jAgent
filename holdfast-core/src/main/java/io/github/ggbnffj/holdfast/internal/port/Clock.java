package io.github.ggbnffj.holdfast.internal.port;

import java.time.Instant;

/**
 * 时钟端口：内核取当前时间的唯一来源。
 *
 * 职责说明：
 * 时钟是内核内部的接缝，仅供内核自己的测试替换。生产环境用系统时钟，测试用虚拟时钟拨快时间，
 * 所以租约过期与各类超时的测试不依赖真实时延。
 *
 * 约束说明：
 * 执行存储判断租约是否过期用的是存储自己的时钟，不经过这里。
 *
 * @author liushuo
 * @date 2026/12/05
 */
public interface Clock {

    /**
     * 当前时间。
     *
     * @return 当前时间
     */
    Instant now();

    /**
     * 单调时钟的纳秒读数，只用于测量间隔，不表示时刻。
     *
     * @return 单调递增的纳秒数
     */
    long nanoTime();
}

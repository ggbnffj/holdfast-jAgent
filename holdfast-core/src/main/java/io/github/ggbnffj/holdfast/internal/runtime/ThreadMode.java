package io.github.ggbnffj.holdfast.internal.runtime;

/**
 * 线程模式：一次运行尝试在平台线程还是虚拟线程上执行。
 *
 * 职责说明：
 * 平台线程是默认模式，任何 JDK 都可用；虚拟线程必须由宿主显式开启，并且需要 JDK 21 及以上。
 * 内核不跟随 JVM 版本自动切换，避免在宿主不知情时改变线程模型。
 *
 * @author liushuo
 * @date 2026/12/05
 */
public enum ThreadMode {

    /** 平台线程模式，默认值。 */
    PLATFORM,

    /** 虚拟线程模式，只在 JDK 21 及以上可用。 */
    VIRTUAL
}

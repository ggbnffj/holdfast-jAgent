package io.github.ggbnffj.holdfast.store.jdbc.soak;

import com.sun.management.OperatingSystemMXBean;

import java.lang.management.ManagementFactory;
import java.lang.management.MemoryUsage;
import java.lang.management.ThreadMXBean;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 单个实例进程内的运行计数与资源快照，供控制端口按需读取。
 *
 * 职责说明：
 * 只累计模型、工具、错误类别与当前进程的 CPU、堆与线程数，不记录输入正文、模型输出、工具参数或凭据。
 * 驱动按周期拉取快照计算峰值与增量，实例本身不保存历史。
 *
 * 约束说明：
 * 所有计数线程安全，读取快照不加锁。
 *
 * @author liushuo
 * @date 2026/12/27
 */
final class SoakMetrics {

    /** 实例标识。 */
    private final String instance;

    /** 进程启动时刻的纳秒读数。 */
    private final long startedNanos = System.nanoTime();

    /** 模型调用次数。 */
    private final AtomicLong modelCalls = new AtomicLong();

    /** 模型注入失败次数。 */
    private final AtomicLong modelFailures = new AtomicLong();

    /** 只读工具调用次数。 */
    private final AtomicLong lookupCalls = new AtomicLong();

    /** 写工具进入次数。 */
    private final AtomicLong writeAttempts = new AtomicLong();

    /** 写工具成功落库次数。 */
    private final AtomicLong writeSuccesses = new AtomicLong();

    /** 写工具重复落库次数。 */
    private final AtomicLong writeDuplicates = new AtomicLong();

    /** 控制请求次数。 */
    private final AtomicLong controlRequests = new AtomicLong();

    /** 按类别统计的存储或请求错误次数。 */
    private final ConcurrentMap<String, AtomicLong> errors = new ConcurrentHashMap<>();

    /**
     * 用实例标识构造。
     *
     * @param instance 实例标识
     */
    SoakMetrics(String instance) {
        this.instance = instance;
    }

    /**
     * 记录一次模型调用。
     */
    void modelCalled() {
        modelCalls.incrementAndGet();
    }

    /**
     * 记录一次模型注入失败。
     */
    void modelFailed() {
        modelFailures.incrementAndGet();
    }

    /**
     * 记录一次只读工具调用。
     */
    void lookupCalled() {
        lookupCalls.incrementAndGet();
    }

    /**
     * 记录一次写工具进入。
     */
    void writeAttempted() {
        writeAttempts.incrementAndGet();
    }

    /**
     * 记录一次写工具成功。
     */
    void writeSucceeded() {
        writeSuccesses.incrementAndGet();
    }

    /**
     * 记录一次写工具重复落库。
     */
    void writeDuplicated() {
        writeDuplicates.incrementAndGet();
    }

    /**
     * 记录一次控制请求。
     */
    void controlRequested() {
        controlRequests.incrementAndGet();
    }

    /**
     * 记录一个错误类别。
     *
     * @param category 脱敏类别
     */
    void error(String category) {
        errors.computeIfAbsent(category, ignored -> new AtomicLong()).incrementAndGet();
    }

    /**
     * 当前进程的资源与计数快照。
     *
     * @return 快照
     */
    Map<String, Object> snapshot() {
        Map<String, Object> map = new LinkedHashMap<>();
        map.put("instance", instance);
        map.put("pid", ProcessHandle.current().pid());
        map.put("uptimeMillis", (System.nanoTime() - startedNanos) / 1_000_000L);
        map.put("cpuTimeNanos", processCpuNanos());
        map.put("heapUsed", heap().getUsed());
        map.put("heapCommitted", heap().getCommitted());
        map.put("heapMax", heap().getMax());
        map.put("nonHeapUsed", ManagementFactory.getMemoryMXBean().getNonHeapMemoryUsage().getUsed());
        ThreadMXBean threads = ManagementFactory.getThreadMXBean();
        map.put("threadCount", threads.getThreadCount());
        map.put("peakThreadCount", threads.getPeakThreadCount());
        map.put("modelCalls", modelCalls.get());
        map.put("modelFailures", modelFailures.get());
        map.put("lookupCalls", lookupCalls.get());
        map.put("writeAttempts", writeAttempts.get());
        map.put("writeSuccesses", writeSuccesses.get());
        map.put("writeDuplicates", writeDuplicates.get());
        map.put("controlRequests", controlRequests.get());
        Map<String, Object> errorMap = new LinkedHashMap<>();
        errors.forEach((key, value) -> errorMap.put(key, value.get()));
        map.put("errors", errorMap);
        return map;
    }

    /**
     * 当前进程累计 CPU 纳秒数，无法读取时为零。
     *
     * @return 纳秒数
     */
    private static long processCpuNanos() {
        java.lang.management.OperatingSystemMXBean bean = ManagementFactory.getOperatingSystemMXBean();
        if (bean instanceof OperatingSystemMXBean sun) {
            long value = sun.getProcessCpuTime();
            return Math.max(0L, value);
        }
        return 0L;
    }

    /**
     * 当前堆内存用量。
     *
     * @return 堆用量
     */
    private static MemoryUsage heap() {
        return ManagementFactory.getMemoryMXBean().getHeapMemoryUsage();
    }
}

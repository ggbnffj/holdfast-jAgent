package io.github.ggbnffj.holdfast.testing;

import io.github.ggbnffj.holdfast.AgentTool;
import io.github.ggbnffj.holdfast.ToolParam;
import io.github.ggbnffj.holdfast.port.RiskLevel;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 可编排的假工具：回显、失败、阻塞、长结果与写工具各一个。
 *
 * 职责说明：
 * 用来验证工具注解扫描、参数绑定、超时、异常、结果截断与写工具默认拒绝。每次调用都计数，
 * 测试据此确认该执行的执行了、不该执行的没有执行。阻塞工具由测试放开，不依赖真实时延。
 *
 * 约束说明：
 * 只用于测试。每个用例用新实例，避免计数与闩在用例之间串。
 *
 * @author liushuo
 * @date 2026/12/06
 */
public final class FakeTools {

    private final AtomicInteger calls = new AtomicInteger();
    private final CountDownLatch slowEntered = new CountDownLatch(1);
    private final CountDownLatch slowRelease = new CountDownLatch(1);

    /** 慢工具的可配置延迟，毫秒；大于零时不再等测试放开。 */
    private volatile long delayMillis;

    /** 失败工具的可配置说明。 */
    private volatile String failureMessage = "工具坏了";

    /**
     * 回显输入文本。
     *
     * @param text 文本
     * @return 带前缀的回显
     */
    @AgentTool(name = "echo", description = "回显输入文本")
    public String echo(@ToolParam(value = "文本", name = "text") String text) {
        calls.incrementAndGet();
        return "echo:" + text;
    }

    /**
     * 总是抛出异常。
     *
     * @param text 文本
     * @return 不会返回
     */
    @AgentTool(name = "fail", description = "总是失败")
    public String fail(@ToolParam(value = "文本", name = "text") String text) {
        calls.incrementAndGet();
        throw new IllegalStateException(failureMessage + "：" + text);
    }

    /**
     * 阻塞到测试放开或五秒超时。
     *
     * @param text 文本
     * @return 带前缀的文本
     * @throws InterruptedException 等待被中断
     */
    @AgentTool(name = "slow", description = "阻塞到测试放开")
    public String slow(@ToolParam(value = "文本", name = "text") String text) throws InterruptedException {
        calls.incrementAndGet();
        if (delayMillis > 0L) {
            Thread.sleep(delayMillis);
            return "slow:" + text;
        }
        slowEntered.countDown();
        slowRelease.await(5L, TimeUnit.SECONDS);
        return "slow:" + text;
    }

    /**
     * 返回指定长度的文本。
     *
     * @param length 长度
     * @return 重复的文本
     */
    @AgentTool(name = "longResult", description = "返回指定长度的文本")
    public String longResult(@ToolParam(value = "长度", name = "length") int length) {
        calls.incrementAndGet();
        return "x".repeat(length);
    }

    /**
     * 一个写工具，用来验证一期默认拒绝。
     *
     * @param text 文本
     * @return 不会执行
     */
    @AgentTool(name = "write", description = "写工具", riskLevel = RiskLevel.WRITE)
    public String write(@ToolParam(value = "文本", name = "text") String text) {
        calls.incrementAndGet();
        return "written:" + text;
    }

    /**
     * 工具被调用的次数。
     *
     * @return 次数
     */
    public int calls() {
        return calls.get();
    }

    /**
     * 等慢工具进入阻塞。
     *
     * @param timeout 最长等待时间
     * @return 在时限内进入时为 true
     */
    public boolean awaitSlow(Duration timeout) {
        try {
            return slowEntered.await(timeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    /**
     * 放开慢工具。
     */
    public void releaseSlow() {
        slowRelease.countDown();
    }

    /**
     * 设置慢工具的延迟，毫秒。设置之后慢工具不再等放开。
     *
     * @param millis 延迟毫秒数
     */
    public void delay(long millis) {
        if (millis < 0L) {
            throw new IllegalArgumentException("延迟不能为负数");
        }
        this.delayMillis = millis;
    }

    /**
     * 设置失败工具的说明。
     *
     * @param message 说明
     */
    public void failWith(String message) {
        this.failureMessage = Objects.requireNonNull(message, "失败说明不能为空");
    }
}

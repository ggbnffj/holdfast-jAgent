package io.github.ggbnffj.holdfast.testing;

import io.github.ggbnffj.holdfast.AgentTool;
import io.github.ggbnffj.holdfast.ToolContext;
import io.github.ggbnffj.holdfast.ToolOption;
import io.github.ggbnffj.holdfast.ToolParam;
import io.github.ggbnffj.holdfast.port.RiskLevel;

import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 可编排的假工具：回显、失败、阻塞、长结果与写工具各一个。
 *
 * 职责说明：
 * 用来验证工具注解扫描、参数绑定、调用者身份、幂等键、超时、异常、结果截断与拒绝行为。每次调用都计数，
 * 测试据此确认该执行的执行了、不该执行的没有执行。上下文工具记下内核给的调用上下文，供测试核对；
 * 阻塞工具由测试放开，不依赖真实时延。
 *
 * 约束说明：
 * 只用于测试。每个用例用新实例，避免计数与闩在用例之间串。
 *
 * @author liushuo
 * @date 2026/12/06
 */
public final class FakeTools {

    private final AtomicInteger calls = new AtomicInteger();
    private final List<ToolContext> contexts = new CopyOnWriteArrayList<>();
    private final CountDownLatch slowEntered = new CountDownLatch(1);
    private final CountDownLatch slowRelease = new CountDownLatch(1);
    private final CountDownLatch stubbornEntered = new CountDownLatch(1);
    private final CountDownLatch stubbornRelease = new CountDownLatch(1);
    private final CountDownLatch stubbornExited = new CountDownLatch(1);

    /** 慢工具的可配置延迟，毫秒；大于零时不再等测试放开。 */
    private volatile long delayMillis;

    /** 失败工具的可配置说明。 */
    private volatile String failureMessage = "工具坏了";

    /** 钩子工具进入时执行的测试动作。 */
    private volatile Runnable hookAction;

    /** 迟到工具进入时执行的测试动作。 */
    private volatile Runnable gracefulAction;

    /** 顽固工具进入时执行的测试动作。 */
    private volatile Runnable stubbornAction;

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
     * 一个显式声明免确认的写工具，用来验证放行提交。
     *
     * @param text 文本
     * @return 带前缀的文本
     */
    @AgentTool(name = "writeFree", description = "免确认写工具", riskLevel = RiskLevel.WRITE,
            requiresApproval = ToolOption.DISABLED)
    public String writeFree(@ToolParam(value = "文本", name = "text") String text) {
        calls.incrementAndGet();
        return "written:" + text;
    }

    /**
     * 记下内核给的调用上下文，用来验证调用者身份与幂等键。
     *
     * @param text    文本
     * @param context 内核注入的调用上下文
     * @return 带前缀的文本
     */
    @AgentTool(name = "context", description = "记录调用者与幂等键")
    public String context(@ToolParam(value = "文本", name = "text") String text, ToolContext context) {
        calls.incrementAndGet();
        contexts.add(context);
        return "context:" + text;
    }

    /**
     * 一个不在智能体白名单里的工具，用来验证白名单拒绝。
     *
     * @param text 文本
     * @return 不会执行
     */
    @AgentTool(name = "hidden", description = "不在白名单里的工具")
    public String hidden(@ToolParam(value = "文本", name = "text") String text) {
        calls.incrementAndGet();
        return "hidden:" + text;
    }

    /**
     * 执行测试钩子的工具，用来在工具线程上触发取消等动作。
     *
     * @param text 文本
     * @return 带前缀的文本
     */
    @AgentTool(name = "hook", description = "执行测试钩子")
    public String hook(@ToolParam(value = "文本", name = "text") String text) {
        calls.incrementAndGet();
        run(hookAction);
        return "hook:" + text;
    }

    /**
     * 收到中断后返回一个迟到结果，用来验证取消后的结果被丢弃。
     *
     * @param text 文本
     * @return 迟到结果
     * @throws InterruptedException 等待被中断
     */
    @AgentTool(name = "graceful", description = "中断后返回迟到结果")
    public String graceful(@ToolParam(value = "文本", name = "text") String text) throws InterruptedException {
        calls.incrementAndGet();
        run(gracefulAction);
        try {
            Thread.sleep(TimeUnit.SECONDS.toMillis(5L));
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            return "late:" + text;
        }
        return "late:" + text;
    }

    /**
     * 不响应中断的写工具，用来验证宽限后记为遗留并继续占用并发许可。
     *
     * @param text 文本
     * @return 带前缀的文本
     */
    @AgentTool(name = "stubborn", description = "不响应中断的慢工具", riskLevel = RiskLevel.WRITE,
            requiresApproval = ToolOption.DISABLED)
    public String stubborn(@ToolParam(value = "文本", name = "text") String text) {
        calls.incrementAndGet();
        run(stubbornAction);
        stubbornEntered.countDown();
        boolean released = false;
        while (!released) {
            try {
                released = stubbornRelease.await(5L, TimeUnit.SECONDS);
            } catch (InterruptedException exception) {
                // 故意忽略中断，模拟不响应取消的工具。
            }
        }
        stubbornExited.countDown();
        return "stubborn:" + text;
    }

    /**
     * 执行测试动作，没有设置时什么也不做。
     *
     * @param action 测试动作
     */
    private static void run(Runnable action) {
        if (action != null) {
            action.run();
        }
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
     * 上下文工具收到的调用上下文，按调用顺序。
     *
     * @return 调用上下文列表
     */
    public List<ToolContext> contexts() {
        return List.copyOf(contexts);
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

    /**
     * 设置钩子工具进入时执行的动作。
     *
     * @param action 测试动作
     */
    public void onHook(Runnable action) {
        this.hookAction = action;
    }

    /**
     * 设置迟到工具进入时执行的动作。
     *
     * @param action 测试动作
     */
    public void onGraceful(Runnable action) {
        this.gracefulAction = action;
    }

    /**
     * 设置顽固工具进入时执行的动作。
     *
     * @param action 测试动作
     */
    public void onStubborn(Runnable action) {
        this.stubbornAction = action;
    }

    /**
     * 等顽固工具进入阻塞。
     *
     * @param timeout 最长等待时间
     * @return 在时限内进入时为 true
     */
    public boolean awaitStubborn(Duration timeout) {
        try {
            return stubbornEntered.await(timeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    /**
     * 放开顽固工具。
     */
    public void releaseStubborn() {
        stubbornRelease.countDown();
    }

    /**
     * 等顽固工具真正退出。
     *
     * @param timeout 最长等待时间
     * @return 在时限内退出时为 true
     */
    public boolean awaitStubbornExited(Duration timeout) {
        try {
            return stubbornExited.await(timeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            return false;
        }
    }
}

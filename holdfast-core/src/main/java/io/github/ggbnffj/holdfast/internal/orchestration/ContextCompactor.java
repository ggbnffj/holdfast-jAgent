package io.github.ggbnffj.holdfast.internal.orchestration;

import io.github.ggbnffj.holdfast.AgentDefinition;
import io.github.ggbnffj.holdfast.internal.context.CompactionPlan;
import io.github.ggbnffj.holdfast.internal.context.ModelInputAssembler;
import io.github.ggbnffj.holdfast.port.Entry;
import io.github.ggbnffj.holdfast.port.EntryPayload;
import io.github.ggbnffj.holdfast.port.ModelErrorCategory;
import io.github.ggbnffj.holdfast.port.ModelMessage;
import io.github.ggbnffj.holdfast.port.ModelPort;
import io.github.ggbnffj.holdfast.port.ModelRequest;
import io.github.ggbnffj.holdfast.port.SessionId;
import io.github.ggbnffj.holdfast.port.ToolSpec;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.function.Supplier;

/**
 * 上下文压缩：按规划出的摘要段依次调用模型，产出可以落库的摘要条目内容。
 *
 * 职责说明：
 * 规划由装配器完成，这里只负责把每个摘要段变成一次模型调用。摘要段按顺序生成，后一段的请求带上
 * 前一段的结果，所以最后一条摘要覆盖全部被压缩的历史。摘要请求不带工具，会话标识保持不变，
 * 以便模型侧的前缀缓存。摘要调用与正常回合共用模型端口，用量由运行层累计。
 *
 * 约束说明：
 * 属于内核内部，不在公开面上，供运行层在回合末与上下文超长时使用。取消检查交给观察者；
 * 任何一段失败都停止后续段，已经生成的摘要仍然可以落库。
 *
 * @author liushuo
 * @date 2026/12/06
 */
public final class ContextCompactor {

    /** 摘要请求的系统指令：只做压缩，不改变事实。 */
    private static final String SUMMARY_INSTRUCTIONS =
            "你是上下文压缩器。把下面的对话压缩成一段简短的事实性摘要，保留已经确认的事实、决定、"
                    + "未完成的事项与关键的工具结果，不要编造原文没有的信息。";

    /** 已有摘要放进下一段请求时的标记。 */
    private static final String PREVIOUS_SUMMARY_MARKER = "【此前摘要】\n";

    /**
     * 工具类，不允许实例化。
     */
    private ContextCompactor() {
    }

    /**
     * 规划并生成摘要。没有可压缩的内容时返回空结果，不调用模型。
     *
     * @param model       定义所指渠道的模型端口
     * @param assembler   这次运行的装配器
     * @param definition  运行钉住的智能体定义
     * @param sessionId   稳定的会话标识
     * @param entries     已落库的条目，按顺序号升序
     * @param tools       模型可见的工具描述
     * @param retentionTokens 压缩后近期条目允许占用的 token 预算
     * @param observers   每段摘要调用各自的取消检查与空闲时刻观察者
     * @return 压缩结果，含已经生成的摘要与失败或取消的原因
     */
    public static Outcome compact(ModelPort model, ModelInputAssembler assembler, AgentDefinition definition,
            SessionId sessionId, List<Entry> entries, List<ToolSpec> tools, int retentionTokens,
            Supplier<ModelStreamObserver> observers) {
        Objects.requireNonNull(model, "模型端口不能为空");
        Objects.requireNonNull(assembler, "装配器不能为空");
        Objects.requireNonNull(observers, "观察者不能为空");
        CompactionPlan plan = assembler.planCompaction(definition, sessionId, entries, tools, retentionTokens);
        if (plan.segments().isEmpty()) {
            return Outcome.nothing();
        }
        List<EntryPayload.SummaryCompaction> summaries = new ArrayList<>(plan.segments().size());
        String previous = plan.previousSummary();
        for (CompactionPlan.Segment segment : plan.segments()) {
            List<ModelMessage> messages = new ArrayList<>(segment.messages().size() + 1);
            if (!previous.isBlank()) {
                messages.add(ModelMessage.user(PREVIOUS_SUMMARY_MARKER + previous));
            }
            messages.addAll(segment.messages());
            ModelRequest request = new ModelRequest(SUMMARY_INSTRUCTIONS, messages, List.of(), sessionId,
                    List.of());
            TurnResult result = BlockingModelCall.call(model, request, observers.get());
            if (result instanceof TurnResult.Cancelled) {
                return Outcome.cancelled(summaries);
            }
            if (result instanceof TurnResult.Failed failed) {
                return Outcome.failed(summaries, failed.category());
            }
            TurnResult.Replied replied = (TurnResult.Replied) result;
            if (replied.text().isBlank()) {
                return Outcome.failed(summaries, ModelErrorCategory.UNPARSEABLE_RESPONSE);
            }
            assembler.anchor(assembler.estimateChars(request), replied.usage());
            previous = replied.text();
            summaries.add(new EntryPayload.SummaryCompaction(previous, segment.firstRetainedSeq(),
                    plan.sizeBefore(), replied.usage()));
        }
        return Outcome.compacted(summaries);
    }

    /**
     * 一次压缩的结果：已经生成的摘要，以及失败类别或取消标记。
     *
     * 职责说明：
     * 即使失败，之前已经生成的摘要也有用量与事实价值，运行层先把它们落库，再按失败或取消收尾。
     *
     * @param summaries 已经生成的摘要内容，按生成顺序
     * @param failure   失败类别，没有失败时为空
     * @param cancelled 是否因取消而停下
     */
    public record Outcome(List<EntryPayload.SummaryCompaction> summaries, ModelErrorCategory failure,
            boolean cancelled) {

        /**
         * 冻结摘要列表。
         */
        public Outcome {
            summaries = List.copyOf(summaries);
        }

        /**
         * 没有可压缩内容。
         *
         * @return 空结果
         */
        public static Outcome nothing() {
            return new Outcome(List.of(), null, false);
        }

        /**
         * 全部摘要段都生成成功。
         *
         * @param summaries 摘要内容
         * @return 成功结果
         */
        public static Outcome compacted(List<EntryPayload.SummaryCompaction> summaries) {
            return new Outcome(summaries, null, false);
        }

        /**
         * 摘要调用失败。
         *
         * @param summaries 失败之前已经生成的摘要
         * @param failure   错误类别
         * @return 失败结果
         */
        public static Outcome failed(List<EntryPayload.SummaryCompaction> summaries, ModelErrorCategory failure) {
            return new Outcome(summaries, Objects.requireNonNull(failure, "失败类别不能为空"), false);
        }

        /**
         * 摘要调用被取消。
         *
         * @param summaries 取消之前已经生成的摘要
         * @return 取消结果
         */
        public static Outcome cancelled(List<EntryPayload.SummaryCompaction> summaries) {
            return new Outcome(summaries, null, true);
        }

        /**
         * 是否至少生成了一条摘要。
         *
         * @return 生成了摘要时为 true
         */
        public boolean produced() {
            return !summaries.isEmpty();
        }
    }
}

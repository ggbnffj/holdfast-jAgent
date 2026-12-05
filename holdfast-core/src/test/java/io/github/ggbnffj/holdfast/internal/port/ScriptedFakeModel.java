package io.github.ggbnffj.holdfast.internal.port;

import io.github.ggbnffj.holdfast.port.FinishReason;
import io.github.ggbnffj.holdfast.port.ModelChunk;
import io.github.ggbnffj.holdfast.port.ModelErrorCategory;
import io.github.ggbnffj.holdfast.port.ModelException;
import io.github.ggbnffj.holdfast.port.ModelPort;
import io.github.ggbnffj.holdfast.port.ModelRequest;
import io.github.ggbnffj.holdfast.port.ToolCall;
import io.github.ggbnffj.holdfast.port.Usage;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.Flow;

/**
 * 脚本化假模型：按脚本依次吐出文本增量、用量或某一类错误，并记下每次收到的请求。
 *
 * 职责说明：
 * 实现模型端口，是内核测试里模型的替身。测试先用 willReply 或 willFail 排好脚本，内核每调用一次
 * 就消耗一步。请求原样记录，测试可以断言内核装配出的模型输入是什么。
 *
 * 约束说明：
 * 不建线程：订阅者一申请，脚本里的片段就在申请方的线程上同步吐出。只用于单线程的确定性测试。
 *
 * @author liushuo
 * @date 2026/12/05
 */
public final class ScriptedFakeModel implements ModelPort {

    private static final int LIST_CAPACITY = 16;
    private static final String SCRIPT_EXHAUSTED = "脚本已用完，内核调用模型的次数超过了脚本步数";
    private static final String SCRIPTED_FAILURE = "脚本约定的失败";

    private final Deque<Step> steps = new ArrayDeque<>();
    private final List<ModelRequest> requests = new ArrayList<>(LIST_CAPACITY);

    /**
     * 一步脚本：要么是一串片段，要么是一个错误。
     *
     * @param chunks 片段，出错时为空
     * @param failure 错误，正常回复时为 null
     */
    private record Step(List<ModelChunk> chunks, ModelException failure) {
    }

    /**
     * 排一步回复：先吐出整段文本，再以给定的用量结束。
     *
     * @param text  回复文本
     * @param usage 这次回复的用量
     * @return 自身，便于链式排脚本
     */
    public ScriptedFakeModel willReply(String text, Usage usage) {
        return respond(text, List.of(), usage, FinishReason.STOP);
    }

    /**
     * 排一步回复，并指定结束原因。
     *
     * @param text   回复文本
     * @param usage  用量
     * @param reason 结束原因
     * @return 自身，便于链式排脚本
     */
    public ScriptedFakeModel willReply(String text, Usage usage, FinishReason reason) {
        return respond(text, List.of(), usage, reason);
    }

    /**
     * 排一步工具调用：没有文本，结束原因为工具调用。
     *
     * @param calls 工具调用
     * @param usage 用量
     * @return 自身，便于链式排脚本
     */
    public ScriptedFakeModel willCallTools(List<ToolCall> calls, Usage usage) {
        return respond("", calls, usage, FinishReason.TOOL_CALLS);
    }

    /**
     * 排一步被长度截断的工具调用：内核不得执行整批调用。
     *
     * @param calls 工具调用
     * @param usage 用量
     * @return 自身，便于链式排脚本
     */
    public ScriptedFakeModel willCallToolsAndTruncate(List<ToolCall> calls, Usage usage) {
        return respond("", calls, usage, FinishReason.LENGTH);
    }

    /**
     * 排一步响应：可选的文本、若干工具调用与一个带结束原因的完成片段。
     *
     * @param text   文本，空串表示没有文本
     * @param calls  工具调用
     * @param usage  用量
     * @param reason 结束原因
     * @return 自身，便于链式排脚本
     */
    public ScriptedFakeModel respond(String text, List<ToolCall> calls, Usage usage, FinishReason reason) {
        List<ModelChunk> chunks = new ArrayList<>(calls.size() + 2);
        if (!text.isEmpty()) {
            chunks.add(new ModelChunk.TextDelta(text));
        }
        for (ToolCall call : calls) {
            chunks.add(new ModelChunk.ToolCallRequest(call));
        }
        chunks.add(new ModelChunk.Completed(usage, reason));
        steps.addLast(new Step(chunks, null));
        return this;
    }

    /**
     * 排一步回复，用量固定为一进一出。
     *
     * @param text 回复文本
     * @return 自身，便于链式排脚本
     */
    public ScriptedFakeModel willReply(String text) {
        return willReply(text, new Usage(1, 1));
    }

    /**
     * 排一步失败：以给定类别的错误终止这一次流。
     *
     * @param category 错误类别
     * @return 自身，便于链式排脚本
     */
    public ScriptedFakeModel willFail(ModelErrorCategory category) {
        steps.addLast(new Step(List.of(), new ModelException(category, SCRIPTED_FAILURE)));
        return this;
    }

    /**
     * 内核到目前为止发起的全部请求，按顺序。
     *
     * @return 请求列表
     */
    public List<ModelRequest> requests() {
        return List.copyOf(requests);
    }

    /**
     * 取一步脚本并记下请求。脚本用完时抛出异常，说明内核调用模型的次数超过了脚本步数。接口说明见模型端口。
     */
    @Override
    public Flow.Publisher<ModelChunk> stream(ModelRequest request) {
        if (steps.isEmpty()) {
            throw new IllegalStateException(SCRIPT_EXHAUSTED);
        }
        Step step = steps.removeFirst();
        requests.add(request);
        return subscriber -> subscriber.onSubscribe(new ScriptedSubscription(subscriber, step));
    }

    /**
     * 按申请数吐出脚本片段的订阅凭证，吐完以完成或错误收尾。
     */
    private static final class ScriptedSubscription implements Flow.Subscription {

        private final Flow.Subscriber<? super ModelChunk> subscriber;
        private final Step step;
        private int cursor;
        private boolean finished;

        ScriptedSubscription(Flow.Subscriber<? super ModelChunk> subscriber, Step step) {
            this.subscriber = subscriber;
            this.step = step;
        }

        /**
         * 按申请数吐出脚本片段，吐完以完成或错误收尾。
         */
        @Override
        public void request(long count) {
            if (finished) {
                return;
            }
            long remaining = count;
            while (remaining > 0 && cursor < step.chunks().size()) {
                subscriber.onNext(step.chunks().get(cursor));
                cursor++;
                remaining--;
            }
            if (cursor >= step.chunks().size()) {
                finished = true;
                if (step.failure() == null) {
                    subscriber.onComplete();
                } else {
                    subscriber.onError(step.failure());
                }
            }
        }

        /**
         * 取消之后不再吐出片段。
         */
        @Override
        public void cancel() {
            finished = true;
        }
    }
}

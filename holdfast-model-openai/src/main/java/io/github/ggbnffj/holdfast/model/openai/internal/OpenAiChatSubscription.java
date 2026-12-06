package io.github.ggbnffj.holdfast.model.openai.internal;

import io.github.ggbnffj.holdfast.model.openai.ModelDiagnostics;
import io.github.ggbnffj.holdfast.model.openai.ModelLeniency;
import io.github.ggbnffj.holdfast.port.JsonCodec;
import io.github.ggbnffj.holdfast.port.ModelChunk;
import io.github.ggbnffj.holdfast.port.ModelErrorCategory;
import io.github.ggbnffj.holdfast.port.ModelException;

import java.io.ByteArrayOutputStream;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Flow;

/**
 * 一次流式对话的订阅：把下游的申请量转成对 HTTP 响应体的申请量。
 *
 * 职责说明：
 * 下游申请多少片段，才向响应体申请一个字节片；一个字节片可能解析出多个片段，多出来的留在本地，
 * 等下游继续申请。因此内核暂时处理不过来时，HTTP 连接上的数据不会继续被读走，服务端也不会无界堆积。
 * 响应头一到就按状态分流：非成功状态读取错误正文并映射类别，成功状态按事件流解析。
 *
 * 约束说明：
 * 属于内核内部，不在公开面上。终端信号只发一次；取消之后不再推送任何片段。
 * 取消时按是否已经收到响应头决定遗留判定：响应头之前取消的，若底层在时限内没有完成就记一条遗留；
 * 响应头之后取消的，取消响应体并立即视为这次调用已经退出。
 *
 * @author liushuo
 * @date 2026/12/06
 */
public final class OpenAiChatSubscription implements Flow.Subscription {

    /** 错误正文的读取上限，字节。 */
    private static final int MAX_ERROR_BODY_BYTES = 64 * 1024;

    /** 事件流的内容类型。 */
    private static final String EVENT_STREAM = "text/event-stream";

    /** 内容类型请求头。 */
    private static final String CONTENT_TYPE = "Content-Type";

    /** 申请数为非正数时的说明。 */
    private static final String INVALID_DEMAND = "片段申请数必须大于零";

    /** 解析失败时的说明。 */
    private static final String PARSE_FAILED = "解析模型流失败";

    /** HTTP 客户端。 */
    private final HttpClient client;

    /** 聊天补全请求。 */
    private final HttpRequest request;

    /** JSON 编解码端口。 */
    private final JsonCodec codec;

    /** 宽容事件接收方。 */
    private final ModelDiagnostics diagnostics;

    /** 下游订阅者。 */
    private final Flow.Subscriber<? super ModelChunk> subscriber;

    /** 在途调用与遗留判定。 */
    private final ModelCallTracker calls;

    /** 这次调用的句柄，第一次发起 HTTP 时创建。 */
    private volatile ModelCallTracker.Call call;

    /** 是否已经收到响应头。 */
    private boolean responseObserved;

    /** 事件流解析器。 */
    private final SseEventParser parser = new SseEventParser();

    /** 事件内容归一器。 */
    private final OpenAiChunkNormalizer normalizer;

    /** 保护全部可变状态。 */
    private final Object lock = new Object();

    /** 已经解析出来、等待下游申请的片段。 */
    private final Deque<ModelChunk> pending = new ArrayDeque<>(8);

    /** 记录并发出错误正文的订阅凭证，也用作取消时的句柄。 */
    private Flow.Subscription bodySubscription;

    /** 下游累计申请量。 */
    private long demand;

    /** 是否已经因为第一次申请而发起 HTTP 调用。 */
    private boolean started;

    /** 下游是否已经取消。 */
    private boolean cancelled;

    /** 是否已经发出终端信号。 */
    private boolean terminal;

    /** 是否正在排空片段队列。 */
    private boolean draining;

    /** 是否有一个响应对字节片的申请在途。 */
    private boolean bodyRequestPending;

    /** 响应体是否已经结束。 */
    private boolean bodyCompleted;

    /**
     * 创建一次订阅。
     *
     * @param client       HTTP 客户端
     * @param request      聊天补全请求
     * @param codec        JSON 编解码端口
     * @param diagnostics  诊断与调用事件接收方
     * @param subscriber   下游订阅者
     * @param calls        在途调用与遗留判定
     */
    public OpenAiChatSubscription(HttpClient client, HttpRequest request, JsonCodec codec,
            ModelDiagnostics diagnostics, Flow.Subscriber<? super ModelChunk> subscriber,
            ModelCallTracker calls) {
        this.client = Objects.requireNonNull(client, "HTTP 客户端不能为空");
        this.request = Objects.requireNonNull(request, "聊天补全请求不能为空");
        this.codec = Objects.requireNonNull(codec, "JSON 编解码端口不能为空");
        this.diagnostics = Objects.requireNonNull(diagnostics, "诊断事件接收方不能为空");
        this.subscriber = Objects.requireNonNull(subscriber, "下游订阅者不能为空");
        this.calls = Objects.requireNonNull(calls, "在途调用计数不能为空");
        this.normalizer = new OpenAiChunkNormalizer(codec, diagnostics);
    }

    /**
     * 下游申请片段。第一次申请时发起 HTTP 调用。接口说明见响应式流规范。
     *
     * @param count 申请数
     */
    @Override
    public void request(long count) {
        if (count <= 0) {
            rejectDemand();
            return;
        }
        boolean start = false;
        synchronized (lock) {
            if (cancelled || terminal) {
                return;
            }
            long updated = demand + count;
            demand = updated < 0 ? Long.MAX_VALUE : updated;
            if (!started) {
                started = true;
                start = true;
            }
        }
        if (start) {
            startHttp();
        }
        drain();
    }

    /**
     * 下游取消：不再推送片段，并取消响应体。接口说明见响应式流规范。
     */
    @Override
    public void cancel() {
        Flow.Subscription body;
        boolean headersArrived;
        ModelCallTracker.Call current;
        synchronized (lock) {
            if (cancelled) {
                return;
            }
            cancelled = true;
            pending.clear();
            body = bodySubscription;
            headersArrived = responseObserved;
            current = call;
        }
        if (body != null) {
            body.cancel();
        }
        if (current != null) {
            current.cancelled();
            if (headersArrived) {
                current.finished();
            }
        }
    }

    /**
     * 发起异步 HTTP 调用，并记一次调用开始。
     */
    private void startHttp() {
        synchronized (lock) {
            if (cancelled) {
                return;
            }
            call = calls.start();
        }
        try {
            CompletableFuture<HttpResponse<Flow.Publisher<List<ByteBuffer>>>> response =
                    client.sendAsync(request, HttpResponse.BodyHandlers.ofPublisher());
            response.whenComplete(this::responseArrived);
        } catch (RuntimeException exception) {
            finishCall();
            fail(OpenAiErrors.transport(exception));
        }
    }

    /**
     * 响应头到达：错误状态读取错误正文，成功状态订阅事件流。
     *
     * @param response 响应
     * @param failure  传输异常
     */
    private void responseArrived(HttpResponse<Flow.Publisher<List<ByteBuffer>>> response, Throwable failure) {
        if (failure != null) {
            finishCall();
            fail(OpenAiErrors.transport(failure));
            return;
        }
        synchronized (lock) {
            responseObserved = true;
        }
        if (isStopped()) {
            cancelPublisher(response.body());
            finishCall();
            return;
        }
        int status = response.statusCode();
        if (status < 200 || status >= 300) {
            readErrorBody(status, response.body());
            return;
        }
        String contentType = response.headers().firstValue(CONTENT_TYPE).orElse("");
        if (!contentType.toLowerCase(Locale.ROOT).contains(EVENT_STREAM)) {
            diagnostics.lenient(ModelLeniency.UNEXPECTED_CONTENT_TYPE);
        }
        response.body().subscribe(new BodySubscriber());
    }

    /**
     * 读取错误正文并映射错误类别。
     *
     * @param status 状态
     * @param body   响应体
     */
    private void readErrorBody(int status, Flow.Publisher<List<ByteBuffer>> body) {
        body.subscribe(new ErrorBodySubscriber(status));
    }

    /**
     * 是否已经取消或发出终端信号。
     *
     * @return 已经停止时为 true
     */
    private boolean isStopped() {
        synchronized (lock) {
            return cancelled || terminal;
        }
    }

    /**
     * 订阅一个不再需要的响应体并立即取消，释放连接。
     *
     * @param body 响应体
     */
    private static void cancelPublisher(Flow.Publisher<List<ByteBuffer>> body) {
        body.subscribe(new CancellingSubscriber());
    }

    /**
     * 把解析出的片段放进待发队列。
     *
     * @param chunks 片段
     */
    private void queue(List<ModelChunk> chunks) {
        if (chunks.isEmpty()) {
            return;
        }
        synchronized (lock) {
            if (cancelled || terminal) {
                return;
            }
            pending.addAll(chunks);
        }
    }

    /**
     * 按下游申请量排空片段队列；队列为空时向响应体申请一个字节片。
     */
    private void drain() {
        synchronized (lock) {
            if (draining) {
                return;
            }
            draining = true;
        }
        try {
            while (true) {
                ModelChunk chunk = null;
                Flow.Subscription requestMore = null;
                synchronized (lock) {
                    if (cancelled || terminal) {
                        return;
                    }
                    if (!pending.isEmpty() && demand > 0) {
                        chunk = pending.poll();
                        demand--;
                    } else if (pending.isEmpty() && demand > 0 && !bodyCompleted && !bodyRequestPending
                            && bodySubscription != null) {
                        bodyRequestPending = true;
                        requestMore = bodySubscription;
                    }
                }
                if (chunk != null) {
                    deliver(chunk);
                    if (chunk instanceof ModelChunk.Completed) {
                        complete();
                        return;
                    }
                    continue;
                }
                if (requestMore != null) {
                    requestMore.request(1);
                    continue;
                }
                return;
            }
        } finally {
            synchronized (lock) {
                draining = false;
            }
        }
    }

    /**
     * 交付一个片段；下游抛出异常时按取消处理。
     *
     * @param chunk 片段
     */
    private void deliver(ModelChunk chunk) {
        try {
            subscriber.onNext(chunk);
        } catch (RuntimeException exception) {
            cancel();
        }
    }

    /**
     * 交付完成片段之后发出正常结束。
     */
    private void complete() {
        Flow.Subscription body;
        synchronized (lock) {
            if (terminal || cancelled) {
                return;
            }
            terminal = true;
            body = bodySubscription;
        }
        if (body != null) {
            body.cancel();
        }
        finishCall();
        subscriber.onComplete();
    }

    /**
     * 以错误终止，只发一次。
     *
     * @param failure 模型异常
     */
    private void fail(ModelException failure) {
        Flow.Subscription body;
        synchronized (lock) {
            if (terminal || cancelled) {
                return;
            }
            terminal = true;
            pending.clear();
            body = bodySubscription;
        }
        if (body != null) {
            body.cancel();
        }
        finishCall();
        subscriber.onError(failure);
    }

    /**
     * 申请数不合法：以编程错误终止。
     */
    private void rejectDemand() {
        synchronized (lock) {
            if (terminal || cancelled) {
                return;
            }
            terminal = true;
            pending.clear();
        }
        finishCall();
        subscriber.onError(new IllegalArgumentException(INVALID_DEMAND));
    }

    /**
     * 记一次底层调用已经退出；没有发起过调用时什么也不做。
     */
    private void finishCall() {
        ModelCallTracker.Call current = call;
        if (current != null) {
            current.finished();
        }
    }

    /**
     * 取消响应体。
     */
    private void cancelBody() {
        Flow.Subscription body;
        synchronized (lock) {
            body = bodySubscription;
        }
        if (body != null) {
            body.cancel();
        }
    }

    /**
     * 把运行时异常映射成响应无法解析。
     *
     * @param exception 异常
     * @return 模型异常
     */
    private static ModelException unparseable(RuntimeException exception) {
        return new ModelException(ModelErrorCategory.UNPARSEABLE_RESPONSE, PARSE_FAILED, exception);
    }

    /**
     * 成功响应的字节片订阅者。
     */
    private final class BodySubscriber implements Flow.Subscriber<List<ByteBuffer>> {

        /**
         * 记下响应体的订阅凭证，有下游申请时开始读取。
         *
         * @param subscription 响应体的订阅凭证
         */
        @Override
        public void onSubscribe(Flow.Subscription subscription) {
            boolean stop;
            synchronized (lock) {
                stop = cancelled || terminal;
                if (!stop) {
                    bodySubscription = subscription;
                }
            }
            if (stop) {
                subscription.cancel();
                return;
            }
            drain();
        }

        /**
         * 解析一批字节片，把片段放进待发队列。
         *
         * @param buffers 字节片
         */
        @Override
        public void onNext(List<ByteBuffer> buffers) {
            synchronized (lock) {
                if (cancelled || terminal) {
                    return;
                }
                bodyRequestPending = false;
            }
            List<ModelChunk> chunks = new ArrayList<>(1);
            boolean done = false;
            try {
                for (String payload : parser.accept(buffers)) {
                    OpenAiChunkNormalizer.Result result = normalizer.accept(payload);
                    chunks.addAll(result.chunks());
                    done = done || result.done();
                }
            } catch (ModelException exception) {
                fail(exception);
                return;
            } catch (RuntimeException exception) {
                fail(unparseable(exception));
                return;
            }
            if (done) {
                synchronized (lock) {
                    bodyCompleted = true;
                }
                cancelBody();
                finishCall();
            }
            queue(chunks);
            drain();
        }

        /**
         * 响应体读取失败：结束原因已经出现时按完整响应收尾，否则以连接失败终止。
         *
         * @param throwable 读取异常
         */
        @Override
        public void onError(Throwable throwable) {
            synchronized (lock) {
                bodyRequestPending = false;
                bodyCompleted = true;
                if (cancelled || terminal) {
                    return;
                }
            }
            finishCall();
            if (normalizer.canCompleteAfterBreak()) {
                queue(normalizer.finishAfterBreak());
                drain();
                return;
            }
            fail(OpenAiErrors.transport(throwable));
        }

        /**
         * 响应体结束：补齐残行与收尾片段。
         */
        @Override
        public void onComplete() {
            synchronized (lock) {
                bodyRequestPending = false;
                bodyCompleted = true;
                if (cancelled || terminal) {
                    return;
                }
            }
            finishCall();
            List<ModelChunk> chunks = new ArrayList<>(1);
            try {
                for (String payload : parser.finish()) {
                    chunks.addAll(normalizer.accept(payload).chunks());
                }
                if (!normalizer.isFinished()) {
                    chunks.addAll(normalizer.finishAtEndOfStream());
                }
            } catch (ModelException exception) {
                fail(exception);
                return;
            } catch (RuntimeException exception) {
                fail(unparseable(exception));
                return;
            }
            queue(chunks);
            drain();
        }
    }

    /**
     * 错误响应的字节片订阅者：读有限的正文供错误类别细化。
     */
    private final class ErrorBodySubscriber implements Flow.Subscriber<List<ByteBuffer>> {

        /** 响应的状态。 */
        private final int status;

        /** 已经读到的正文。 */
        private final ByteArrayOutputStream body = new ByteArrayOutputStream(256);

        /**
         * 用状态构造。
         *
         * @param status 响应状态
         */
        ErrorBodySubscriber(int status) {
            this.status = status;
        }

        /**
         * 记下订阅凭证并一次申请全部正文。
         *
         * @param subscription 订阅凭证
         */
        @Override
        public void onSubscribe(Flow.Subscription subscription) {
            boolean stop;
            synchronized (lock) {
                stop = cancelled || terminal;
                if (!stop) {
                    bodySubscription = subscription;
                }
            }
            if (stop) {
                subscription.cancel();
                return;
            }
            subscription.request(Long.MAX_VALUE);
        }

        /**
         * 追加正文，最多保留上限以内的字节。
         *
         * @param buffers 字节片
         */
        @Override
        public void onNext(List<ByteBuffer> buffers) {
            if (isStopped()) {
                return;
            }
            for (ByteBuffer buffer : buffers) {
                ByteBuffer current = buffer;
                while (current.hasRemaining() && body.size() < MAX_ERROR_BODY_BYTES) {
                    body.write(current.get());
                }
            }
        }

        /**
         * 读取错误正文失败时按状态归类。
         *
         * @param throwable 读取异常
         */
        @Override
        public void onError(Throwable throwable) {
            fail(OpenAiErrors.fromStatus(status));
        }

        /**
         * 正文读完，按状态与错误对象归类。
         */
        @Override
        public void onComplete() {
            if (isStopped()) {
                return;
            }
            fail(OpenAiErrors.fromErrorBody(status, new String(body.toByteArray(), StandardCharsets.UTF_8),
                    codec));
        }
    }

    /**
     * 不再需要的响应体的订阅者：一订阅就取消。
     */
    private static final class CancellingSubscriber implements Flow.Subscriber<List<ByteBuffer>> {

        /**
         * 立即取消。
         *
         * @param subscription 订阅凭证
         */
        @Override
        public void onSubscribe(Flow.Subscription subscription) {
            subscription.cancel();
        }

        /**
         * 什么也不做。
         *
         * @param buffers 字节片
         */
        @Override
        public void onNext(List<ByteBuffer> buffers) {
        }

        /**
         * 什么也不做。
         *
         * @param throwable 错误
         */
        @Override
        public void onError(Throwable throwable) {
        }

        /**
         * 什么也不做。
         */
        @Override
        public void onComplete() {
        }
    }

}

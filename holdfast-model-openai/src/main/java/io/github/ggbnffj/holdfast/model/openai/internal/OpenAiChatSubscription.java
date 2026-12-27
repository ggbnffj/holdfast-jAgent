package io.github.ggbnffj.holdfast.model.openai.internal;

import io.github.ggbnffj.holdfast.model.openai.ModelLeniency;
import io.github.ggbnffj.holdfast.port.ModelChunk;
import io.github.ggbnffj.holdfast.port.ModelErrorCategory;
import io.github.ggbnffj.holdfast.port.ModelException;

import java.io.ByteArrayOutputStream;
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
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Flow;
import java.util.concurrent.ThreadLocalRandom;

/**
 * 一次流式对话的订阅：把下游的申请量转成对 HTTP 响应体的申请量，并在首个增量之前按错误类别重试。
 *
 * 职责说明：
 * 下游申请多少片段，才向响应体申请一个字节片；一个字节片可能解析出多个片段，多出来的留在本地，
 * 等下游继续申请。首次申请先过渠道并发闸门，取不到许可就排队，等待超时按渠道限流失败。
 * 限流按供应商给的等待时间或指数退避加抖动重试；服务不可用、连接失败与超时换下一个健康端点，
 * 端点连续失败达到阈值后熔断。宿主开启凭据故障切换且渠道有多个凭据时，鉴权失败与限流改为切换到
 * 下一个未尝试的凭据，端点、限流与凭据三类重试共享重试上限；每次尝试只重建鉴权头，正文不变。
 * 一旦已经解析出片段，任何失败都不再重试，因为用户已经看到了输出。
 *
 * 约束说明：
 * 属于内核内部，不在公开面上。终端信号只发一次；取消之后不再推送任何片段，也不再开始新的尝试。
 * 取消发生在响应头之前时，遗留判定由在途计数负责，渠道许可留到响应真正退出；响应头之后取消的，
 * 取消响应体并立即归还许可。一次逻辑调用只取一次渠道许可，跨凭据尝试不重复取。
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

    /** 供应商等待时间的上限，毫秒。 */
    private static final long MAX_RETRY_AFTER_MILLIS = 10_000L;

    /** 指数退避的起始值，毫秒。 */
    private static final long BASE_BACKOFF_MILLIS = 200L;

    /** 指数退避的上限，毫秒。 */
    private static final long MAX_BACKOFF_MILLIS = 30_000L;

    /** 渠道运行时。 */
    private final OpenAiChannelRuntime runtime;

    /** 按端点顺序排列的请求。 */
    private final List<HttpRequest> requests;

    /** 凭据故障切换上下文；未开启时为空。 */
    private final OpenAiCredentialFailover failover;

    /** 下游订阅者。 */
    private final Flow.Subscriber<? super ModelChunk> subscriber;

    /** 保护全部可变状态。 */
    private final Object lock = new Object();

    /** 已经解析出来、等待下游申请的片段。 */
    private final Deque<ModelChunk> pending = new ArrayDeque<>(8);

    /** 事件流解析器。 */
    private SseEventParser parser = new SseEventParser();

    /** 事件内容归一器。 */
    private OpenAiChunkNormalizer normalizer;

    /** 当前尝试的响应体订阅凭证。 */
    private Flow.Subscription bodySubscription;

    /** 这次调用当前尝试的句柄。 */
    private ModelCallTracker.Call call;

    /** 渠道许可申请句柄。 */
    private ChannelGate.Request permitRequest;

    /** 下游累计申请量。 */
    private long demand;

    /** 是否已经因为第一次申请而开始取许可。 */
    private boolean started;

    /** 下游是否已经取消。 */
    private boolean cancelled;

    /** 是否已经发出终端信号。 */
    private boolean terminal;

    /** 是否正在排空片段队列。 */
    private boolean draining;

    /** 是否有一个响应对字节片的申请在途。 */
    private boolean bodyRequestPending;

    /** 当前尝试的响应体是否已经结束。 */
    private boolean bodyCompleted;

    /** 当前尝试是否已经收到响应头。 */
    private boolean responseObserved;

    /** 当前尝试是否还在进行。 */
    private boolean attemptActive;

    /** 这次逻辑调用是否已经定局。 */
    private boolean logicalFinished;

    /** 是否已经取到渠道许可。 */
    private boolean permitAcquired;

    /** 渠道许可是否已经归还。 */
    private boolean permitReleased;

    /** 是否已经解析出过片段。 */
    private volatile boolean contentSeen;

    /** 当前端点下标。 */
    private int endpointIndex;

    /** 已经切换过几次端点。 */
    private int endpointSwitches;

    /** 已经因为限流重试过几次。 */
    private int rateLimitRetries;

    /** 已经切换过几次凭据。 */
    private int credentialSwitches;

    /** 本次逻辑调用累计的重试次数，开启凭据故障切换时与共享预算比较。 */
    private int totalRetries;

    /** 当前尝试使用的密钥；未开启故障切换时为空。 */
    private String currentKey;

    /**
     * 用渠道运行时、按端点排列的请求与下游订阅者构造，不开启凭据故障切换。
     *
     * @param runtime    渠道运行时
     * @param requests   按端点顺序排列的请求，至少一个
     * @param subscriber 下游订阅者
     */
    public OpenAiChatSubscription(OpenAiChannelRuntime runtime, List<HttpRequest> requests,
            Flow.Subscriber<? super ModelChunk> subscriber) {
        this(runtime, requests, null, null, subscriber);
    }

    /**
     * 用渠道运行时、凭据故障切换上下文、初始密钥与下游订阅者构造。
     *
     * @param runtime    渠道运行时
     * @param failover   凭据故障切换上下文
     * @param initialKey 初始密钥，可以为空
     * @param subscriber 下游订阅者
     */
    public OpenAiChatSubscription(OpenAiChannelRuntime runtime, OpenAiCredentialFailover failover,
            String initialKey, Flow.Subscriber<? super ModelChunk> subscriber) {
        this(runtime, List.of(), Objects.requireNonNull(failover, "凭据故障切换上下文不能为空"), initialKey,
                subscriber);
    }

    /**
     * 完整构造：未开启故障切换时校验请求列表，开启时按端点与当前密钥现建请求。
     *
     * @param runtime    渠道运行时
     * @param requests   按端点顺序排列的请求
     * @param failover   凭据故障切换上下文，可以为空
     * @param initialKey 初始密钥，可以为空
     * @param subscriber 下游订阅者
     */
    private OpenAiChatSubscription(OpenAiChannelRuntime runtime, List<HttpRequest> requests,
            OpenAiCredentialFailover failover, String initialKey, Flow.Subscriber<? super ModelChunk> subscriber) {
        this.runtime = Objects.requireNonNull(runtime, "渠道运行时不能为空");
        this.failover = failover;
        this.currentKey = initialKey;
        this.requests = List.copyOf(Objects.requireNonNull(requests, "请求列表不能为空"));
        if (failover == null && this.requests.isEmpty()) {
            throw new IllegalArgumentException("至少需要一个端点请求");
        }
        this.subscriber = Objects.requireNonNull(subscriber, "下游订阅者不能为空");
        this.normalizer = new OpenAiChunkNormalizer(runtime.codec, runtime.diagnostics);
    }

    /**
     * 下游申请片段。第一次申请时开始取渠道许可。接口说明见响应式流规范。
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
            acquirePermit();
        }
        drain();
    }

    /**
     * 下游取消：不再推送片段，取消还在排队的许可申请与响应体。接口说明见响应式流规范。
     */
    @Override
    public void cancel() {
        ChannelGate.Request request;
        Flow.Subscription body;
        ModelCallTracker.Call current;
        boolean headersArrived;
        boolean hasPermit;
        synchronized (lock) {
            if (cancelled) {
                return;
            }
            cancelled = true;
            logicalFinished = true;
            pending.clear();
            request = permitRequest;
            body = bodySubscription;
            current = call;
            headersArrived = responseObserved;
            hasPermit = permitAcquired;
        }
        if (request != null && !hasPermit) {
            request.cancel();
        }
        if (current != null) {
            current.cancelled();
            if (headersArrived) {
                if (body != null) {
                    body.cancel();
                }
                finishAttempt();
            }
        }
        releasePermitIfDone();
    }

    /**
     * 取一个渠道许可；取到后开始第一次尝试，排队超时按渠道限流失败。
     */
    private void acquirePermit() {
        ChannelGate.Request request = runtime.gate.acquire(this::permitAcquired, this::permitTimedOut);
        boolean cancel;
        synchronized (lock) {
            permitRequest = request;
            cancel = cancelled || terminal;
        }
        if (cancel) {
            request.cancel();
        }
    }

    /**
     * 渠道许可取到：记下许可并开始第一次尝试；如果已经取消就直接归还。
     */
    private void permitAcquired() {
        boolean release = false;
        synchronized (lock) {
            if (cancelled || terminal || logicalFinished) {
                release = true;
            } else {
                permitAcquired = true;
            }
        }
        if (release) {
            runtime.gate.release();
            return;
        }
        int first = runtime.endpoints.next(0);
        if (first < 0) {
            failWithoutAttempt(new ModelException(ModelErrorCategory.SERVICE_UNAVAILABLE,
                    "所有模型端点都在熔断中"));
            return;
        }
        startAttempt(first);
    }

    /**
     * 等待许可超时：这次调用以渠道限流失败。
     *
     * @param waitedMillis 已经等待的毫秒数
     */
    private void permitTimedOut(long waitedMillis) {
        if (isStopped()) {
            return;
        }
        failWithoutAttempt(new ModelException(ModelErrorCategory.RATE_LIMITED,
                "渠道并发等待超时，已等待 " + waitedMillis + " 毫秒"));
    }

    /**
     * 开始一次 HTTP 尝试。
     *
     * @param endpoint 端点下标
     */
    private void startAttempt(int endpoint) {
        HttpRequest request;
        synchronized (lock) {
            if (cancelled || terminal || logicalFinished) {
                return;
            }
            endpointIndex = endpoint;
            parser = new SseEventParser();
            normalizer = new OpenAiChunkNormalizer(runtime.codec, runtime.diagnostics);
            bodySubscription = null;
            bodyRequestPending = false;
            bodyCompleted = false;
            responseObserved = false;
            attemptActive = true;
            pending.clear();
            request = requestFor(endpoint);
            call = runtime.calls.start();
        }
        try {
            CompletableFuture<HttpResponse<Flow.Publisher<List<ByteBuffer>>>> response =
                    runtime.client.sendAsync(request, HttpResponse.BodyHandlers.ofPublisher());
            response.whenComplete(this::responseArrived);
        } catch (RuntimeException exception) {
            finishAttempt();
            handleFailure(OpenAiErrors.transport(exception), 0L);
        }
    }

    /**
     * 响应头到达：按状态分流，失败时决定重试还是终止。
     *
     * @param response 响应
     * @param failure  传输异常
     */
    private void responseArrived(HttpResponse<Flow.Publisher<List<ByteBuffer>>> response, Throwable failure) {
        if (failure != null) {
            finishAttempt();
            handleFailure(OpenAiErrors.transport(failure), 0L);
            return;
        }
        synchronized (lock) {
            responseObserved = true;
        }
        if (isStopped()) {
            cancelPublisher(response.body());
            finishAttempt();
            finishLogical();
            return;
        }
        int status = response.statusCode();
        if (status < 200 || status >= 300) {
            long retryAfter = OpenAiErrors.retryAfterMillis(response, System.currentTimeMillis(),
                    MAX_RETRY_AFTER_MILLIS);
            readErrorBody(status, response.body(), retryAfter);
            return;
        }
        String contentType = response.headers().firstValue(CONTENT_TYPE).orElse("");
        if (!contentType.toLowerCase(Locale.ROOT).contains(EVENT_STREAM)) {
            runtime.diagnostics.lenient(ModelLeniency.UNEXPECTED_CONTENT_TYPE);
        }
        response.body().subscribe(new BodySubscriber());
    }

    /**
     * 读取错误正文，读完之后按错误类别决定重试还是终止。
     *
     * @param status            状态
     * @param body              响应体
     * @param retryAfterMillis  供应商要求的等待毫秒数，没有时为零
     */
    private void readErrorBody(int status, Flow.Publisher<List<ByteBuffer>> body, long retryAfterMillis) {
        body.subscribe(new ErrorBodySubscriber(status, retryAfterMillis));
    }

    /**
     * 按端点与当前密钥构造请求；未开启故障切换时直接取预建的请求。
     *
     * @param endpoint 端点下标
     * @return HTTP 请求
     */
    private HttpRequest requestFor(int endpoint) {
        if (failover == null) {
            return requests.get(endpoint);
        }
        return failover.request(endpoint, currentKey);
    }

    /**
     * 处理一次在首个增量之前的失败：更新端点健康、按错误类别决定切换凭据、限流重试或换端点，或者终止。
     *
     * 开启凭据故障切换时，鉴权失败与限流属于凭据类故障：鉴权失败立即切换下一个未尝试凭据；
     * 限流按供应商等待时间或指数退避后切换。服务不可用、连接失败与超时仍换端点，不切换凭据。
     * 所有重试共享重试上限，上限为端点切换次数与限流重试次数之和。
     *
     * @param failure          失败
     * @param retryAfterMillis 供应商要求的等待毫秒数，没有时为零
     */
    private void handleFailure(ModelException failure, long retryAfterMillis) {
        if (isStopped()) {
            return;
        }
        ModelErrorCategory category = failure.category();
        boolean endpointFailure = category == ModelErrorCategory.SERVICE_UNAVAILABLE
                || category == ModelErrorCategory.CONNECTION_FAILED
                || category == ModelErrorCategory.TIMEOUT;
        if (endpointFailure) {
            if (runtime.endpoints.recordFailure(endpointIndex)) {
                runtime.diagnostics.circuitOpened(runtime.channel, endpointIndex,
                        runtime.policy.circuitOpenDuration().toMillis());
            }
        } else {
            runtime.endpoints.recordSuccess(endpointIndex);
        }
        if (contentSeen) {
            fail(failure);
            return;
        }
        if (failover != null && category == ModelErrorCategory.AUTHENTICATION_FAILED) {
            failover.reportFailure(currentKey());
            if (!switchCredentialImmediately(category)) {
                fail(failure);
            }
            return;
        }
        if (failover != null && category == ModelErrorCategory.RATE_LIMITED) {
            failover.reportFailure(currentKey());
            if (rateLimitRetries < runtime.policy.maxRateLimitRetries() && sharedBudgetAllowsRetry()) {
                rateLimitRetries++;
                totalRetries++;
                long delay = retryAfterMillis > 0L
                        ? Math.min(retryAfterMillis, MAX_RETRY_AFTER_MILLIS)
                        : backoffMillis();
                runtime.diagnostics.retryScheduled(runtime.channel, rateLimitRetries, delay, category);
                runtime.delays.schedule(delay, () -> switchCredentialAndStart(failure));
                return;
            }
            fail(failure);
            return;
        }
        if (category == ModelErrorCategory.RATE_LIMITED
                && rateLimitRetries < runtime.policy.maxRateLimitRetries()
                && sharedBudgetAllowsRetry()) {
            rateLimitRetries++;
            totalRetries++;
            long delay = retryAfterMillis > 0L
                    ? Math.min(retryAfterMillis, MAX_RETRY_AFTER_MILLIS)
                    : backoffMillis();
            runtime.diagnostics.retryScheduled(runtime.channel, rateLimitRetries, delay, category);
            runtime.delays.schedule(delay, () -> startAttempt(endpointIndex));
            return;
        }
        if (endpointFailure && endpointSwitches < runtime.policy.maxEndpointSwitches()
                && sharedBudgetAllowsRetry()) {
            int next = runtime.endpoints.next(endpointIndex + 1);
            if (next >= 0) {
                endpointSwitches++;
                totalRetries++;
                runtime.diagnostics.retryScheduled(runtime.channel, endpointSwitches, 0L, category);
                startAttempt(next);
                return;
            }
        }
        fail(failure);
    }

    /**
     * 鉴权失败后立即切换下一个未尝试凭据并重试当前端点。
     *
     * @param category 错误类别
     * @return 已经切换或已经以新错误终止时为 true；没有可用凭据或预算时为 false
     */
    private boolean switchCredentialImmediately(ModelErrorCategory category) {
        if (!sharedBudgetAllowsRetry()) {
            return false;
        }
        Optional<String> next;
        try {
            next = failover.nextCredential();
        } catch (ModelException exception) {
            fail(exception);
            return true;
        }
        if (next.isEmpty()) {
            return false;
        }
        int endpoint;
        int attempt;
        synchronized (lock) {
            if (cancelled || terminal || logicalFinished) {
                return true;
            }
            credentialSwitches++;
            totalRetries++;
            currentKey = next.get();
            endpoint = endpointIndex;
            attempt = credentialSwitches;
        }
        runtime.diagnostics.retryScheduled(runtime.channel, attempt, 0L, category);
        startAttempt(endpoint);
        return true;
    }

    /**
     * 限流退避到期后切换下一个未尝试凭据并重试当前端点；取消或已经停止时不再解析或派发。
     *
     * @param failure 原始失败
     */
    private void switchCredentialAndStart(ModelException failure) {
        if (isStopped()) {
            return;
        }
        Optional<String> next;
        try {
            next = failover.nextCredential();
        } catch (ModelException exception) {
            fail(exception);
            return;
        }
        if (next.isEmpty()) {
            fail(failure);
            return;
        }
        int endpoint;
        synchronized (lock) {
            if (cancelled || terminal || logicalFinished) {
                return;
            }
            credentialSwitches++;
            currentKey = next.get();
            endpoint = endpointIndex;
        }
        startAttempt(endpoint);
    }

    /**
     * 开启凭据故障切换时，检查共享重试预算是否还有剩余；未开启时不受此上限约束。
     *
     * @return 还能重试时为 true
     */
    private boolean sharedBudgetAllowsRetry() {
        if (failover == null) {
            return true;
        }
        return totalRetries < runtime.policy.maxEndpointSwitches() + runtime.policy.maxRateLimitRetries();
    }

    /**
     * 当前尝试使用的密钥。
     *
     * @return 密钥；未开启故障切换时为空
     */
    private String currentKey() {
        synchronized (lock) {
            return currentKey;
        }
    }

    /**
     * 当前尝试正常完成时报告凭据成功。
     */
    private void reportCredentialSuccess() {
        if (failover == null) {
            return;
        }
        failover.reportSuccess(currentKey());
    }

    /**
     * 指数退避加抖动：起始两百毫秒，逐次翻倍，上限三十秒，抖动不超过基数的二分之一。
     *
     * @return 毫秒数
     */
    private long backoffMillis() {
        int shift = Math.min(rateLimitRetries - 1, 10);
        long base = Math.min(MAX_BACKOFF_MILLIS, BASE_BACKOFF_MILLIS << shift);
        long jitter = ThreadLocalRandom.current().nextLong(base / 2L + 1L);
        return Math.min(MAX_BACKOFF_MILLIS, base + jitter);
    }

    /**
     * 当前尝试已经退出：结束在途计数，必要时归还渠道许可。
     */
    private void finishAttempt() {
        ModelCallTracker.Call current;
        synchronized (lock) {
            current = call;
            call = null;
            attemptActive = false;
        }
        if (current != null) {
            current.finished();
        }
        releasePermitIfDone();
    }

    /**
     * 这次逻辑调用已经定局。
     */
    private void finishLogical() {
        synchronized (lock) {
            logicalFinished = true;
        }
        releasePermitIfDone();
    }

    /**
     * 逻辑调用定局且没有在途尝试时归还渠道许可，只归还一次。
     */
    private void releasePermitIfDone() {
        boolean release = false;
        synchronized (lock) {
            if (logicalFinished && !attemptActive && permitAcquired && !permitReleased) {
                permitReleased = true;
                release = true;
            }
        }
        if (release) {
            runtime.gate.release();
        }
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
        reportCredentialSuccess();
        finishAttempt();
        finishLogical();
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
        finishAttempt();
        finishLogical();
        subscriber.onError(failure);
    }

    /**
     * 没有开始任何尝试的错误终止，例如等待许可超时。
     *
     * @param failure 模型异常
     */
    private void failWithoutAttempt(ModelException failure) {
        synchronized (lock) {
            if (terminal || cancelled) {
                return;
            }
            terminal = true;
            logicalFinished = true;
            pending.clear();
        }
        finishLogical();
        subscriber.onError(failure);
    }

    /**
     * 申请数不合法：以编程错误终止。
     */
    private void rejectDemand() {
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
        finishAttempt();
        finishLogical();
        subscriber.onError(new IllegalArgumentException(INVALID_DEMAND));
    }

    /**
     * 取消当前尝试的响应体。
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
                    if (!result.chunks().isEmpty()) {
                        contentSeen = true;
                    }
                    chunks.addAll(result.chunks());
                    done = done || result.done();
                }
            } catch (ModelException exception) {
                finishAttempt();
                handleFailure(exception, 0L);
                return;
            } catch (RuntimeException exception) {
                finishAttempt();
                handleFailure(unparseable(exception), 0L);
                return;
            }
            if (done) {
                synchronized (lock) {
                    bodyCompleted = true;
                }
                cancelBody();
                finishAttempt();
            }
            queue(chunks);
            drain();
        }

        /**
         * 响应体读取失败：结束原因已经出现时按完整响应收尾，否则按失败处理。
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
            finishAttempt();
            if (normalizer.canCompleteAfterBreak()) {
                runtime.endpoints.recordSuccess(endpointIndex);
                reportCredentialSuccess();
                queue(normalizer.finishAfterBreak());
                drain();
                return;
            }
            handleFailure(OpenAiErrors.transport(throwable), 0L);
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
            finishAttempt();
            List<ModelChunk> chunks = new ArrayList<>(1);
            try {
                for (String payload : parser.finish()) {
                    OpenAiChunkNormalizer.Result result = normalizer.accept(payload);
                    if (!result.chunks().isEmpty()) {
                        contentSeen = true;
                    }
                    chunks.addAll(result.chunks());
                }
                if (!normalizer.isFinished()) {
                    chunks.addAll(normalizer.finishAtEndOfStream());
                }
            } catch (ModelException exception) {
                handleFailure(exception, 0L);
                return;
            } catch (RuntimeException exception) {
                handleFailure(unparseable(exception), 0L);
                return;
            }
            runtime.endpoints.recordSuccess(endpointIndex);
            reportCredentialSuccess();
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

        /** 供应商要求的等待毫秒数。 */
        private final long retryAfterMillis;

        /** 已经读到的正文。 */
        private final ByteArrayOutputStream body = new ByteArrayOutputStream(256);

        /**
         * 用状态与等待时间构造。
         *
         * @param status           响应状态
         * @param retryAfterMillis 供应商要求的等待毫秒数
         */
        ErrorBodySubscriber(int status, long retryAfterMillis) {
            this.status = status;
            this.retryAfterMillis = retryAfterMillis;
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
            finishAttempt();
            handleFailure(OpenAiErrors.fromStatus(status), 0L);
        }

        /**
         * 正文读完，按状态与错误对象归类，并决定重试还是终止。
         */
        @Override
        public void onComplete() {
            if (isStopped()) {
                return;
            }
            ModelException failure = OpenAiErrors.fromErrorBody(status,
                    new String(body.toByteArray(), StandardCharsets.UTF_8), runtime.codec);
            finishAttempt();
            handleFailure(failure, retryAfterMillis);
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

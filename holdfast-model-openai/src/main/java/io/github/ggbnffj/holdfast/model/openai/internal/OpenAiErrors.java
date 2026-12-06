package io.github.ggbnffj.holdfast.model.openai.internal;

import io.github.ggbnffj.holdfast.port.JsonCodec;
import io.github.ggbnffj.holdfast.port.ModelErrorCategory;
import io.github.ggbnffj.holdfast.port.ModelException;

import java.io.IOException;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletionException;

/**
 * 供应商错误到九类错误类别的映射。
 *
 * 职责说明：
 * HTTP 状态给出基础类别，响应正文里的错误类型、错误码与说明用来细化：上下文超长、内容被过滤这些
 * 常常以 400 返回，只看状态会误判成参数错误。异常说明只带状态与错误码，不原样透传供应商报文。
 *
 * 约束说明：
 * 属于内核内部，不在公开面上。错误分类是模型端口的契约，内核只按类别处置。
 *
 * @author liushuo
 * @date 2026/12/06
 */
final class OpenAiErrors {

    /** 上下文超长的标记。 */
    private static final List<String> CONTEXT_MARKERS = List.of(
            "context_length_exceeded", "context length", "context window", "maximum context",
            "too many tokens", "token limit", "reduce the length");

    /** 内容被过滤的标记。 */
    private static final List<String> FILTER_MARKERS = List.of(
            "content_filter", "content_filtered", "content policy", "content_policy", "safety", "blocked by");

    /** 鉴权失败的标记。 */
    private static final List<String> AUTH_MARKERS = List.of(
            "authentication_error", "invalid_api_key", "invalid api key", "incorrect api key", "unauthorized",
            "permission_denied");

    /** 限流的标记。 */
    private static final List<String> RATE_MARKERS = List.of(
            "rate_limit", "rate limit", "insufficient_quota", "quota exceeded", "too many requests");

    /** 服务不可用的标记。 */
    private static final List<String> SERVER_MARKERS = List.of(
            "server_error", "service_unavailable", "service unavailable", "overloaded", "internal error");

    /** 参数错误的标记。 */
    private static final List<String> INVALID_MARKERS = List.of(
            "invalid_request", "invalid request", "bad request", "invalid parameter", "unknown parameter");

    /** 流式响应本身出错时的说明前缀。 */
    private static final String STREAM_PREFIX = "模型渠道返回流式错误";

    /** HTTP 错误时的说明前缀。 */
    private static final String HTTP_PREFIX = "模型渠道返回 HTTP ";

    /** 错误码前面的说明。 */
    private static final String CODE_SEPARATOR = "，错误码 ";

    /** 空字符串。 */
    private static final String EMPTY = "";

    /**
     * 工具类，不允许实例化。
     */
    private OpenAiErrors() {
    }

    /**
     * 把连接、读取与超时异常映射到错误类别。
     *
     * @param failure 底层异常
     * @return 带类别的模型异常
     */
    static ModelException transport(Throwable failure) {
        Throwable cause = failure;
        while (cause instanceof CompletionException && cause.getCause() != null) {
            cause = cause.getCause();
        }
        if (cause instanceof HttpTimeoutException) {
            return new ModelException(ModelErrorCategory.TIMEOUT, "等待模型服务响应超时", cause);
        }
        if (cause instanceof IOException) {
            return new ModelException(ModelErrorCategory.CONNECTION_FAILED, "连接模型服务失败", cause);
        }
        return new ModelException(ModelErrorCategory.UNPARSEABLE_RESPONSE, "模型调用失败", cause);
    }

    /**
     * 只按 HTTP 状态归类。
     *
     * @param status HTTP 状态
     * @return 带类别的模型异常
     */
    static ModelException fromStatus(int status) {
        return new ModelException(categoryForStatus(status), HTTP_PREFIX + status);
    }

    /**
     * 读取供应商要求的等待时间：支持秒数与 HTTP 日期两种写法，并夹在零到上限之间。
     *
     * @param response       响应
     * @param nowEpochMillis 当前墙钟毫秒数
     * @param maxMillis      允许的最长等待
     * @return 等待毫秒数，没有这个头或无法解析时为零
     */
    static long retryAfterMillis(HttpResponse<?> response, long nowEpochMillis, long maxMillis) {
        Optional<String> header = response.headers().firstValue("Retry-After");
        if (header.isEmpty()) {
            return 0L;
        }
        String value = header.get().strip();
        long millis;
        try {
            long seconds = Long.parseLong(value);
            if (seconds <= 0L) {
                return 0L;
            }
            millis = seconds > maxMillis / 1000L ? maxMillis : seconds * 1000L;
        } catch (NumberFormatException exception) {
            try {
                millis = ZonedDateTime.parse(value, DateTimeFormatter.RFC_1123_DATE_TIME)
                        .toInstant().toEpochMilli() - nowEpochMillis;
            } catch (DateTimeParseException ignored) {
                return 0L;
            }
        }
        return Math.max(0L, Math.min(maxMillis, millis));
    }

    /**
     * 把非成功响应映射到错误类别：正文是错误对象时按里面的类型与错误码细化，否则按状态归类。
     *
     * @param status HTTP 状态
     * @param body   响应正文
     * @param codec  JSON 编解码端口
     * @return 带类别的模型异常
     */
    @SuppressWarnings("unchecked")
    static ModelException fromErrorBody(int status, String body, JsonCodec codec) {
        Object error = null;
        if (body != null && !body.isBlank()) {
            try {
                Map<String, Object> payload = codec.decode(body, Map.class);
                if (payload != null) {
                    error = payload.get("error");
                }
            } catch (IllegalArgumentException exception) {
                error = null;
            }
        }
        return fromError(status, true, error);
    }

    /**
     * 把事件流里的错误对象映射到错误类别。
     *
     * @param error 错误对象
     * @return 带类别的模型异常
     */
    static ModelException fromStreamError(Object error) {
        return fromError(0, false, error);
    }

    /**
     * 按状态与错误对象构造异常。
     *
     * @param status       HTTP 状态，流式错误时为 0
     * @param statusKnown  是否有可用的 HTTP 状态
     * @param error        错误对象，可以为空
     * @return 带类别的模型异常
     */
    private static ModelException fromError(int status, boolean statusKnown, Object error) {
        ModelErrorCategory category = statusKnown
                ? categoryForStatus(status)
                : ModelErrorCategory.UNPARSEABLE_RESPONSE;
        String code = EMPTY;
        if (error instanceof Map<?, ?> map) {
            String type = text(map.get("type"));
            String errorCode = text(map.get("code"));
            String message = text(map.get("message"));
            category = refine(category, type + " " + errorCode + " " + message);
            code = firstNonBlank(errorCode, type);
        }
        String prefix = statusKnown ? HTTP_PREFIX + status : STREAM_PREFIX;
        String suffix = code.isEmpty() ? EMPTY : CODE_SEPARATOR + code;
        return new ModelException(category, prefix + suffix);
    }

    /**
     * 只看状态时的基础类别。
     *
     * @param status HTTP 状态
     * @return 错误类别
     */
    private static ModelErrorCategory categoryForStatus(int status) {
        if (status == 401 || status == 403) {
            return ModelErrorCategory.AUTHENTICATION_FAILED;
        }
        if (status == 408 || status == 504) {
            return ModelErrorCategory.TIMEOUT;
        }
        if (status == 429) {
            return ModelErrorCategory.RATE_LIMITED;
        }
        if (status >= 500) {
            return ModelErrorCategory.SERVICE_UNAVAILABLE;
        }
        if (status >= 400) {
            return ModelErrorCategory.INVALID_REQUEST;
        }
        return ModelErrorCategory.UNPARSEABLE_RESPONSE;
    }

    /**
     * 用错误类型、错误码与说明细化基础类别。
     *
     * @param fallback 基础类别
     * @param detail   错误类型、错误码与说明拼成的文本
     * @return 细化后的类别
     */
    private static ModelErrorCategory refine(ModelErrorCategory fallback, String detail) {
        String lower = detail.toLowerCase(Locale.ROOT);
        if (containsAny(lower, CONTEXT_MARKERS)) {
            return ModelErrorCategory.CONTEXT_OVERFLOW;
        }
        if (containsAny(lower, FILTER_MARKERS)) {
            return ModelErrorCategory.CONTENT_FILTERED;
        }
        if (containsAny(lower, AUTH_MARKERS)) {
            return ModelErrorCategory.AUTHENTICATION_FAILED;
        }
        if (containsAny(lower, RATE_MARKERS)) {
            return ModelErrorCategory.RATE_LIMITED;
        }
        if (containsAny(lower, SERVER_MARKERS)) {
            return ModelErrorCategory.SERVICE_UNAVAILABLE;
        }
        if (containsAny(lower, INVALID_MARKERS)) {
            return ModelErrorCategory.INVALID_REQUEST;
        }
        return fallback;
    }

    /**
     * 文本里是否含有任意一个标记。
     *
     * @param text    文本
     * @param markers 标记
     * @return 含有任意一个时为 true
     */
    private static boolean containsAny(String text, List<String> markers) {
        for (String marker : markers) {
            if (text.contains(marker)) {
                return true;
            }
        }
        return false;
    }

    /**
     * 取字符串值，不是字符串时返回空串。
     *
     * @param value 值
     * @return 字符串或空串
     */
    private static String text(Object value) {
        return value instanceof String string ? string : EMPTY;
    }

    /**
     * 取第一个非空白文本。
     *
     * @param first  第一个候选
     * @param second 第二个候选
     * @return 第一个非空白文本，都为空时返回空串
     */
    private static String firstNonBlank(String first, String second) {
        if (!first.isBlank()) {
            return first;
        }
        return second.isBlank() ? EMPTY : second;
    }
}

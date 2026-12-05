package io.github.ggbnffj.holdfast.port;

/**
 * 模型端口的错误类别：适配器必须把供应商的错误码与报文映射到这九类之一。
 *
 * 职责说明：
 * 这张表是模型端口的契约。重试、换端点、触发压缩、结束原因都依赖它，所以它放在端口上，
 * 由适配器归一，内核按类别处置。类别与动作的对应关系见设计 11.1。
 *
 * @author liushuo
 * @date 2026/12/05
 */
public enum ModelErrorCategory {

    /** 渠道限流：尊重供应商给的等待时间，有界退避重试。 */
    RATE_LIMITED,

    /** 服务不可用：换下一个端点重试。 */
    SERVICE_UNAVAILABLE,

    /** 连接失败：换下一个端点重试。 */
    CONNECTION_FAILED,

    /** 超时：换下一个端点重试。 */
    TIMEOUT,

    /** 上下文超长：不重试，压缩后重试一次。 */
    CONTEXT_OVERFLOW,

    /** 鉴权失败：不重试，运行失败。 */
    AUTHENTICATION_FAILED,

    /** 参数错误：不重试，运行失败。 */
    INVALID_REQUEST,

    /** 内容被过滤：不重试，按对应的结束原因收尾。 */
    CONTENT_FILTERED,

    /** 响应无法解析：不重试，运行失败，并记诊断。 */
    UNPARSEABLE_RESPONSE
}

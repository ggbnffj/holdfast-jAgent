package io.github.ggbnffj.holdfast.port;

/**
 * 模型流为什么结束：适配器把供应商的结束原因归一到这里。
 *
 * 职责说明：
 * 内核据此判断输出是否完整。长度截断且含有工具调用时，整批调用不得执行。
 *
 * @author liushuo
 * @date 2026/12/06
 */
public enum FinishReason {

    /** 正常结束，模型给出了完整响应。 */
    STOP,

    /** 输出被长度截断，内容可能不完整。 */
    LENGTH,

    /** 输出被内容过滤截断。 */
    CONTENT_FILTER,

    /** 模型发起了工具调用并结束这一回合。 */
    TOOL_CALLS,

    /** 适配器无法识别供应商的结束原因。 */
    UNKNOWN,

    /** 模型请求被崩溃打断，只留下已经生成的部分。 */
    ABORTED
}

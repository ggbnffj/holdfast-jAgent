package io.github.ggbnffj.holdfast;

import io.github.ggbnffj.holdfast.port.ToolSpec;

/**
 * 权限策略扩展点：宿主裁定调用者能否以这些参数调用这个工具。
 *
 * 职责说明：
 * 内核先检查智能体的工具白名单并校验参数结构，再询问本策略，两边都允许才执行，任何一边拒绝都不执行，
 * 拒绝原因作为这次调用的结果回传模型。默认实现是在白名单内允许，也就是本策略恒为允许；
 * 宿主实现它即可接入自有鉴权。策略会在运行线程上被调用，实现必须线程安全，且不应执行耗时操作。
 *
 * 约束说明：
 * 本策略只裁定工具调用，不负责解析调用者身份；调用者身份由门面参数传入并记在运行记录上。
 * 实现抛出的运行时异常按拒绝处理，失败关闭。
 *
 * @author liushuo
 * @date 2026/12/06
 */
@FunctionalInterface
public interface ToolPermissionPolicy {

    /**
     * 裁定一次工具调用是否放行。
     *
     * @param context       这次调用的上下文：调用者、智能体、运行与调用标识
     * @param tool          工具描述：名称、说明与参数结构
     * @param argumentsJson 模型给出的参数 JSON 文本
     * @return 放行时为 true
     */
    boolean permits(ToolContext context, ToolSpec tool, String argumentsJson);

    /**
     * 默认策略：在白名单内允许。白名单本身由内核检查，所以这里恒为允许。
     *
     * @return 恒为允许的权限策略
     */
    static ToolPermissionPolicy allowAll() {
        return (context, tool, argumentsJson) -> true;
    }
}

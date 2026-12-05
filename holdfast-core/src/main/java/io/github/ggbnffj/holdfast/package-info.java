/**
 * holdfast 门面：宿主进入内核的唯一入口。
 *
 * 职责说明：
 * 这里只放门面三个接口 AgentClient、AgentSession、RunHandle，以及它们的参数与返回值类型。
 * 宿主只依赖本包与扩展点契约，编排、租约、取消协议、恢复全部藏在接口之后。
 *
 * 约束说明：
 * 本包是契约，只声明类型，不含执行逻辑，也不引用任何 internal 包。
 * 本包里的每个类型都必须登记进公开面清单，清单之外的类型一律放进 internal 包。
 */
package io.github.ggbnffj.holdfast;

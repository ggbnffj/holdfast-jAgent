/**
 * 架构边界测试的自检样例。
 *
 * 职责说明：
 * 分层规则以 internal 包的根为入参。样例在自己的包下摆出与真实内核相同的层次，一半合规、一半故意违规，
 * LayeringRulesTest 用它们证明规则对向上访问、横向访问、分层之外的包、契约依赖 internal 包、端口不叶子这五种情形都会报错，
 * 对自上而下的访问则放行。
 *
 * 约束说明：
 * 这里只是样例，不是任何业务代码，除 LayeringRulesTest 外不要引用。新增或移动样例类时同步调整那个测试。
 */
package io.github.ggbnffj.holdfast.architecture.fixtures;

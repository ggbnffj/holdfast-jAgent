package io.github.ggbnffj.holdfast.routing;

/**
 * 请求路由器：宿主实现的薄路由扩展点，按场景信号与调用者上下文选择智能体与配置版本。
 *
 * 职责说明：
 * 内核只调用一次并原样采信结果：返回哪个智能体就用哪个，返回配置版本就按版本选择模型、提示词与工具。
 * 场景规则、实验分桶与自然语言意图分类都由宿主实现，内核不内置业务知识。
 *
 * 约束说明：
 * 实现必须同步返回、不得阻塞运行线程；返回空或没有智能体键时内核拒绝受理，不猜。属于公开面。
 *
 * @author liushuo
 * @date 2026/12/09
 */
public interface RequestRouter {

    /**
     * 为一次请求选择智能体与配置版本。
     *
     * @param signal    宿主传入的场景信号，不能为空
     * @param callerRef 调用者标识，不能为空白
     * @param scopeRef  作用域引用，可空
     * @return 路由决策，不能为空且必须给出智能体键
     */
    RouteDecision route(RequestSignal signal, String callerRef, String scopeRef);
}

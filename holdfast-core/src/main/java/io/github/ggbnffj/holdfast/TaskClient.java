package io.github.ggbnffj.holdfast;

import java.util.List;

/**
 * 门面：任务入口，用一个业务聚合承载目标、验收、作用域与回放归属。
 *
 * 职责说明：
 * 任务与会话一一对应，任务只承载业务头，执行仍走会话与运行已有的受理、排队与取消路径。
 * 宿主注入本门面即可创建任务、按标识取句柄、按作用域查询任务视图；一期的 AgentClient 保持不变。
 *
 * 约束说明：
 * 按作用域查询必须带作用域，不提供全库列表。任务没有独立状态机，状态由 TaskView 从运行派生。
 *
 * @author liushuo
 * @date 2026/12/08
 */
public interface TaskClient {

    /**
     * 创建任务：先按智能体与调用者打开会话，再在这个会话上绑定任务。
     *
     * @param spec 任务规格
     * @return 任务句柄
     * @throws IllegalArgumentException 智能体没有定义，或规格不合法
     * @throws java.util.NoSuchElementException 智能体或调用者不可用
     */
    TaskHandle open(TaskSpec spec);

    /**
     * 按任务标识取句柄。
     *
     * @param taskId 任务标识
     * @return 任务句柄
     * @throws java.util.NoSuchElementException 任务不存在
     */
    TaskHandle task(String taskId);

    /**
     * 按作用域查询任务视图，最多返回 limit 个。管理类查询必须带作用域。
     *
     * @param scopeRef 作用域引用，不能为空白
     * @param limit    最多返回几个，必须是正数
     * @return 任务视图，按创建顺序
     * @throws IllegalArgumentException 作用域缺失或返回条数不是正数
     */
    List<TaskView> views(String scopeRef, int limit);
}

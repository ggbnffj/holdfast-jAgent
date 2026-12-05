package io.github.ggbnffj.holdfast;

import io.github.ggbnffj.holdfast.port.SessionId;

/**
 * 门面：宿主进入内核的唯一入口，用来打开会话或发起一次性运行。
 *
 * 职责说明：
 * 宿主只依赖这一个门面接口。编排、租约、取消协议、恢复全部藏在接口之后，宿主写配置与工具就能用。
 * 替换行为靠实现扩展点接口，不靠拼装内核部件。
 *
 * @author liushuo
 * @date 2026/12/05
 */
public interface AgentClient {

    /**
     * 打开或创建会话。指定智能体时创建新会话；指定已有的会话标识时打开它，接着在同一个会话里继续。
     *
     * @param spec 会话规格
     * @return 会话
     * @throws NoSuchElementException 指定的会话不存在
     * @throws IllegalArgumentException 智能体没有定义，或规格不合法
     */
    AgentSession open(SessionSpec spec);

    /**
     * 发起没有会话的一次性运行，例如批处理或同步能力。每个一次性运行各建一个私有会话，与会话内运行走同一条路径。
     *
     * @param spec 运行请求
     * @return 运行句柄，立即返回，不等待执行权
     * @throws IllegalArgumentException 智能体没有定义，或请求不合法
     */
    RunHandle start(RunSpec spec);
}

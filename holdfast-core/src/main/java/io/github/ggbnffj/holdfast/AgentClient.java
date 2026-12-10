package io.github.ggbnffj.holdfast;

import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.SessionId;
import io.github.ggbnffj.holdfast.port.SessionRecord;

import java.util.concurrent.Flow;

/**
 * 门面：宿主进入内核的唯一入口，用来打开会话或发起一次性运行，并查看会话、运行与取消运行。
 *
 * 职责说明：
 * 宿主只依赖这一个门面接口。编排、租约、取消协议、恢复全部藏在接口之后，宿主写配置与工具就能用。
 * 替换行为靠实现扩展点接口，不靠拼装内核部件。除受理入口外，门面还提供按标识查看会话、查看运行与
 * 取消运行的只读或治理入口，供内置 REST 端点这类外部接入使用，不需要额外依赖执行存储。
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

    /**
     * 按场景信号发起一次性运行：由宿主注册的路由器选择智能体与配置版本。
     *
     * 没有路由器或路由结果没有智能体键时拒绝受理，不猜。默认实现明确不支持，由内核覆盖。
     *
     * @param spec 带场景信号的运行请求
     * @return 运行句柄，立即返回，不等待执行权
     * @throws IllegalArgumentException 没有路由器、路由结果缺失或请求不合法
     */
    default RunHandle start(RoutedRunSpec spec) {
        throw new UnsupportedOperationException("这个实现不支持按场景信号路由");
    }

    /**
     * 查看一个会话的元数据：归属的智能体、归属引用与创建时间。
     *
     * 只读操作，不占用执行权，也不改变会话状态。调用者身份与权限由调用方在打开会话或受理时校验。
     *
     * @param sessionId 会话标识
     * @return 会话记录
     * @throws NoSuchElementException 会话不存在
     */
    SessionRecord session(SessionId sessionId);

    /**
     * 查看一个运行的状态、结束原因、回合数与累计用量。
     *
     * 只读操作，不占用执行权。排队中的运行也能查到它已经受理的状态。
     *
     * @param runId 运行标识
     * @return 运行记录
     * @throws NoSuchElementException 运行不存在
     */
    RunRecord run(RunId runId);

    /**
     * 取消一次运行：登记取消请求并立即返回当前状态。
     *
     * 语义与运行句柄上的取消一致：按运行标识匹配，不影响同一会话里其他排队中的运行；首次登记生效，
     * 之后都是空操作；排队中的运行直接进入已取消，运行中的运行在安全点停止派发与输出。
     * 重复取消返回当前状态，不报错。供只有运行标识的外部入口使用。
     *
     * @param runId  运行标识
     * @param reason 取消原因，供诊断与遥测使用；不能为空，没有原因时传空串
     * @return 调用返回时的运行状态
     * @throws NoSuchElementException 运行记录不存在
     */
    RunStatus cancel(RunId runId, String reason);

    /**
     * 订阅一个运行的事件流。
     *
     * 本实例还在跟踪这个运行时返回实时事件流：先补发本实例内存里已经发生的持久事件，再接实时事件与文本增量。
     * 运行在别的实例上、已经结束但本实例不再保留信号，或标识不存在时，返回一个立即正常结束的空流；
     * 这时调用方要靠条目存储轮询补发持久事件，文本增量可以丢。
     *
     * @param runId 运行标识
     * @return 事件流
     */
    Flow.Publisher<AgentEvent> events(RunId runId);
}

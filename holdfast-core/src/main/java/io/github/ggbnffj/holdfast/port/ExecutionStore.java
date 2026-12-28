package io.github.ggbnffj.holdfast.port;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * 执行存储端口：会话、运行、条目、工具台账与配置快照的追加与读取，以及执行权的获取、过闸、续租与释放。
 *
 * 职责说明：
 * 内存适配器只用于测试，JDBC 适配器在 store-jdbc 制品里。执行权没有独立的端口：过闸必须和条目写入
 * 在同一个事务里，分成两个存储就做不到原子，所以随执行存储一起实现。
 *
 * 约束说明：
 * 带持有者令牌的提交是唯一的例行写入口。不带令牌的写操作都是显式例外：受理、获取执行权与配额预占发生在
 * 持有者出现之前；建会话、建任务、写收件箱、保存配置快照、投递信号、关闭等待与记录审批决定属于外部驱动或
 * 管理类写入。
 * 每个方法的说明里写明了适用场景。租约与过期的比较全部用存储自己的时钟，所以租约参数是时长而不是时刻。
 * 适配器无法完成读写或提交结果未知时抛出 StorageException；内核把它当作致命错误处理，不重试。
 *
 * @author liushuo
 * @date 2026/12/05
 */
public interface ExecutionStore {

    /**
     * 创建一个会话，标识由存储分配。
     *
     * @param agentKey  会话归属的智能体
     * @param ownerRef  归属引用
     * @param createdAt 创建时间
     * @return 带标识的会话记录
     */
    SessionRecord createSession(String agentKey, String ownerRef, Instant createdAt);

    /**
     * 受理一个运行：先按幂等键查重，再按会话排队上限裁定，最后写入一条排队中的运行记录。
     *
     * 幂等键相同且会话与用户输入一致时，不写入新记录，返回已有的运行；内容不一致时返回冲突。
     * 只有新键才看队列上限，命中已有运行不受上限影响。查重与计数在同一把锁或同一个事务里完成，
     * 所以同一会话的并发受理不会互相插队。
     * 受理内容带了临时配额预占凭据时，运行行写入时处于等待绑定，并把凭据作为跨实例可查的持久关联保存下来；
     * 同一个凭据不能关联到两条运行。
     *
     * @param sessionId  所属会话
     * @param draft      受理内容
     * @param queueLimit 每会话排队运行数上限，非负
     * @return 受理结论、带标识的运行记录与排队位置
     * @throws IllegalArgumentException 会话不存在，或队列上限为负数
     */
    AdmissionResult admitRun(SessionId sessionId, RunDraft draft, int queueLimit);

    /**
     * 取排队中的运行，按受理顺序，最多 limit 条，跨会话。巡检用它兜底推进排队。
     *
     * 配额绑定态为等待绑定的运行不参与调度，不会出现在结果里。
     *
     * @param limit 最多取几条，必须是正数
     * @return 排队中的运行记录
     */
    List<RunRecord> queuedRuns(int limit);

    /**
     * 是否具备配额绑定确认能力：受理写库时能区分等待绑定与可执行，能按临时预占凭据持久查到运行，
     * 能让等待绑定的运行不参与调度、巡检与接管，并能按等待绑定态分页扫描、收口无法绑定的运行。
     * 下面五个配额绑定方法与这个能力一起出现。
     *
     * 约束说明：
     * 这是加法式的默认方法，旧适配器不用改源码就能加载，默认为不具备。配额启用时内核要求它为 true，
     * 否则在受理写库前明确拒绝并说明差距，不会退回到没有绑定确认的旧行为；配额关闭时不受影响。
     *
     * @return 具备配额绑定确认能力时为 true
     */
    default boolean supportsQuotaBinding() {
        return false;
    }

    /**
     * 按受理时关联的临时配额预占凭据查运行，跨实例可查。配额过期回收用它判断凭据是否已经形成运行；
     * 没有运行时返回空。不具备配额绑定确认能力的旧适配器抛出 UnsupportedOperationException，调用方按无法判断处理，
     * 保留预占不回收。
     *
     * @param reservationId 临时配额预占凭据
     * @return 关联的运行记录，没有时为空
     * @throws UnsupportedOperationException 执行存储不具备配额绑定确认能力
     */
    default Optional<RunRecord> runByQuotaReservation(String reservationId) {
        throw new UnsupportedOperationException("当前执行存储不支持按配额预占凭据查运行");
    }

    /**
     * 确认配额绑定完成：把运行的配额绑定态从等待绑定改为已绑定，使其可被调度。
     * 已经是已绑定时返回 true；运行不存在或不在等待绑定态时返回 false，调用方不得把它当作绑定成功。
     * 不具备配额绑定确认能力的旧适配器抛出 UnsupportedOperationException。
     *
     * @param runId 运行标识
     * @return 本次确认成功或已经绑定时为 true
     * @throws UnsupportedOperationException 执行存储不具备配额绑定确认能力
     */
    default boolean markQuotaBound(RunId runId) {
        throw new UnsupportedOperationException("当前执行存储不支持确认配额绑定");
    }

    /**
     * 显式放行没有配额预占的运行：清掉等待绑定态与临时预占凭据，使其可被调度。只在存储故障且策略为显式放行时调用，
     * 凭据已被过期回收的运行不走这里。已经是无配额可执行时返回 true；运行不存在或已经是已绑定时返回 false。
     * 不具备配额绑定确认能力的旧适配器抛出 UnsupportedOperationException。
     *
     * @param runId 运行标识
     * @return 本次清除成功或已经是无配额可执行时为 true
     * @throws UnsupportedOperationException 执行存储不具备配额绑定确认能力
     */
    default boolean clearQuotaBinding(RunId runId) {
        throw new UnsupportedOperationException("当前执行存储不支持清除配额等待绑定态");
    }

    /**
     * 列出等待配额绑定的运行，按受理时间升序，同一受理时间按运行标识升序，最多 limit 条。
     * 恢复巡检用它找出已经落库、绑定未确认的运行，再按运行行上的临时预占凭据核对并补绑。
     * 不具备配额绑定确认能力的旧适配器抛出 UnsupportedOperationException。
     *
     * @param limit 最多取几条，必须是正数
     * @return 等待配额绑定的运行记录
     * @throws IllegalArgumentException 返回条数不是正数
     * @throws UnsupportedOperationException 执行存储不具备配额绑定确认能力
     */
    default List<RunRecord> runsPendingQuotaBinding(int limit) {
        throw new UnsupportedOperationException("当前执行存储不支持列出等待配额绑定的运行");
    }

    /**
     * 收口一个无法建立配额绑定的等待绑定运行：只对仍在排队、仍为等待绑定、还没有任何条目、
     * 也没有持有者握着执行权的运行生效。已经登记取消请求的进入已取消，否则以配额绑定失败结束；
     * 同时清掉等待绑定态与临时预占凭据，使它不再被恢复巡检选中，幂等键仍指向这条原运行。
     * 不具备配额绑定确认能力的旧适配器抛出 UnsupportedOperationException。
     *
     * @param runId      运行标识
     * @param finishedAt 结束时间
     * @return 本次调用把运行安全收口时为 true；已经结束、已经绑定、已有条目、被持有或不存在时为 false
     * @throws UnsupportedOperationException 执行存储不具备配额绑定确认能力
     */
    default boolean closeUnboundQuotaRun(RunId runId, Instant finishedAt) {
        throw new UnsupportedOperationException("当前执行存储不支持收口无法建立配额绑定的运行");
    }

    /**
     * 取租约已经过期的会话，按租约到期时间升序，最多 limit 条。接管巡检用它发现失去持有者的运行。
     * 过期比较用存储自己的时钟。
     *
     * @param limit 最多取几条，必须是正数
     * @return 租约已过期且还指着某个运行的会话
     */
    List<ExpiredLease> expiredLeases(int limit);

    /**
     * 会话里全部条目的结构版本都能被当前适配器读取时返回 true。接管前的版本兼容检查用它。
     *
     * @param sessionId 会话标识
     * @return 条目结构版本可迁移时为 true
     */
    boolean entriesCompatible(SessionId sessionId);

    /**
     * 按幂等键读已经受理的运行。一次性运行没有固定会话，重试时先用它找回原来的运行，避免再建私有会话。
     *
     * @param key 幂等键
     * @return 运行记录，没有受理过时为空
     */
    Optional<RunRecord> findRun(IdempotencyKey key);

    /**
     * 一个运行前面还有几个排队中的运行。不在排队中时为 0。
     *
     * @param runId 运行标识
     * @return 前面的排队数
     */
    int queuedPosition(RunId runId);

    /**
     * 会话当前握有执行权的运行。执行权空闲或租约已过期时为空。
     *
     * @param sessionId 会话标识
     * @return 正在运行的运行记录，空闲时为空
     */
    Optional<RunRecord> activeRun(SessionId sessionId);

    /**
     * 往运行的收件箱追加一条输入。每条一行，各写各的，不经过持有者的过闸提交。
     * 运行正在收尾、已经结束或不存在时不写入；排队中、运行中与重建中的运行接受输入。
     *
     * @param runId     运行标识
     * @param text      输入原文
     * @param createdAt 写入时间
     * @return 写入了一行时为 true
     */
    boolean appendRunInput(RunId runId, String text, Instant createdAt);

    /**
     * 读运行收件箱里还没被取走的输入，按写入顺序。
     *
     * @param runId 运行标识
     * @return 未取走的输入，没有时为空列表
     */
    List<RunInputRecord> unconsumedRunInputs(RunId runId);

    /**
     * 获取会话的执行权：一条带条件的更新，条件是没有租约，或租约已过期。影响行数为 1 才算获得。
     * 等待配额绑定的运行不能取得执行权，防止过期或失效的预占凭据使运行获得派发资格。
     *
     * @param sessionId 会话标识
     * @param runId     要取得执行权的运行
     * @param token     持有者令牌
     * @param lease     租约时长
     * @return 获得执行权时为 true，已有未过期的租约或运行仍在等待绑定时为 false
     */
    boolean acquire(SessionId sessionId, RunId runId, HolderToken token, Duration lease);

    /**
     * 续租：一条带令牌条件的更新，只有当前运行与令牌都匹配时才把租约从此刻重新起算。
     * 心跳调度器用它续租本实例持有的运行；影响行数为 0 说明执行权已经不属于这个令牌。
     *
     * @param sessionId 会话标识
     * @param runId     持有者的运行
     * @param token     持有者令牌
     * @param lease     续租的时长
     * @return 租约仍在原持有者手里并成功延长时为 true
     */
    boolean renew(SessionId sessionId, RunId runId, HolderToken token, Duration lease);

    /**
     * 过闸提交：事务的第一句是带令牌条件的更新并顺带续租，然后按顺序应用全部写入。
     * 令牌不匹配时影响行数为 0，整批写入作废，返回 false；写入违反约束时抛出异常，整批同样作废。
     *
     * @param sessionId 会话标识
     * @param runId     提交者的运行
     * @param token     持有者令牌
     * @param lease     续租的时长
     * @param writes    按顺序应用的写入
     * @return 过闸通过并全部写入时为 true，过闸不通过时为 false
     */
    boolean commit(SessionId sessionId, RunId runId, HolderToken token, Duration lease, List<Write> writes);

    /**
     * 按标识读会话。
     *
     * @param sessionId 会话标识
     * @return 会话记录，不存在时为空
     */
    Optional<SessionRecord> session(SessionId sessionId);

    /**
     * 按标识读运行。
     *
     * @param runId 运行标识
     * @return 运行记录，不存在时为空
     */
    Optional<RunRecord> run(RunId runId);

    /**
     * 按会话列出运行，按受理时间倒序，最多 limit 条。任务视图用它汇总当前、排队与最近失败的运行。
     *
     * 这是只读查询，不占用执行权。同一受理时间按运行标识倒序，保证结果稳定。
     *
     * @param sessionId 会话标识
     * @param limit     最多取几条，必须是正数
     * @return 运行记录
     * @throws IllegalArgumentException 会话标识为空或返回条数不是正数
     */
    List<RunRecord> runsBySession(SessionId sessionId, int limit);

    /**
     * 读运行上暂存的生成中文本。它是模型还在输出时的进度，不是条目；回合完成后由助手条目取代并清除。
     *
     * @param runId 运行标识
     * @return 暂存文本，没有时为空
     */
    Optional<String> progress(RunId runId);

    /**
     * 取会话里最早受理的、仍在排队中的运行。等待配额绑定的运行不参与接力调度。
     *
     * @param sessionId 会话标识
     * @return 运行记录，没有排队中的运行时为空
     */
    Optional<RunRecord> nextQueuedRun(SessionId sessionId);

    /**
     * 登记取消请求：在运行行上写取消受理时刻。一次带条件更新，只有运行未结束且还没有取消请求时生效，
     * 之后重复调用都是空操作。
     *
     * @param runId 运行标识
     * @param at    取消受理时刻
     * @return 本次调用首次登记成功时为 true；已经登记过、运行已结束或运行不存在时为 false
     */
    boolean requestCancel(RunId runId, Instant at);

    /**
     * 运行上是否已经登记取消请求。持有者在安全点读它，跨实例广播丢失时最晚在下一次检查发现。
     *
     * @param runId 运行标识
     * @return 已经登记取消请求时为 true
     */
    boolean cancelRequested(RunId runId);

    /**
     * 取消一个排队中的运行：直接进入已取消并写终态。只有运行仍在排队、已经登记取消请求，
     * 并且没有持有者握着这次运行的执行权时才生效。持有者已经获权时返回 false，由持有者在安全点收尾。
     *
     * @param runId      运行标识
     * @param finishedAt 结束时刻
     * @return 本次调用把运行推进到已取消时为 true
     */
    boolean cancelQueued(RunId runId, Instant finishedAt);

    /**
     * 丢弃一次刚受理、还没有调度也没有任何条目的排队运行：删除运行行与幂等映射，让同一个 requestId
     * 的重试重新走受理与配额判定，而不是命中一条已取消或注定不该存在的运行。这是受理阶段配额预占失败
     * 或调度失败时的补偿入口，只对仍然排队、没有条目、也没有持有者握着执行权的运行生效。
     *
     * 不实现这个能力的适配器退回 false，由调用方改用 cancelQueued(RunId, Instant) 兜底。
     *
     * @param runId 运行标识
     * @return 本次调用删除了这条排队运行时为 true；运行不在排队、已有条目、已被持有或不存在时为 false
     */
    default boolean discardQueued(RunId runId) {
        return false;
    }

    /**
     * 增量读取条目：顺序号大于 afterSeq 的全部条目，按顺序号升序。
     *
     * @param sessionId 会话标识
     * @param afterSeq  已读到的顺序号，从头读时传 0
     * @return 条目列表
     */
    List<Entry> entries(SessionId sessionId, long afterSeq);

    /**
     * 读一个运行的全部工具台账行，按落库顺序。
     *
     * @param runId 运行标识
     * @return 台账行列表，没有时为空列表
     */
    List<ToolLedgerRecord> toolCalls(RunId runId);

    /**
     * 保存一份配置快照：内容哈希是主键，已经存在时复用，不覆盖已有内容。
     *
     * @param snapshot 配置快照
     * @return 本次写入了一份新快照时为 true，已经存在时为 false
     */
    boolean saveConfigSnapshot(ConfigSnapshot snapshot);

    /**
     * 按内容哈希读配置快照，供接管与回放取回运行钉住的那份配置。
     *
     * @param hash 内容哈希
     * @return 配置快照，没有时为空
     */
    Optional<ConfigSnapshot> configSnapshot(ConfigSnapshotHash hash);

    /**
     * 创建一个任务并绑定会话。任务与会话一一对应，同一会话只能有一个任务。
     *
     * 这是持有者出现之前的写入：任务在受理运行之前建立，与建会话同属一类例外。会话不存在或已有任务时抛出异常。
     *
     * @param sessionId  所属会话
     * @param agentKey   任务使用的智能体
     * @param callerRef  调用者标识
     * @param scopeRef   作用域引用，可空
     * @param goal       业务目标
     * @param acceptance 验收条件
     * @param createdAt  创建时间
     * @return 带标识的任务记录
     * @throws IllegalArgumentException 会话不存在，或该会话已经绑定任务
     */
    TaskRecord createTask(SessionId sessionId, String agentKey, String callerRef, String scopeRef, String goal,
            String acceptance, Instant createdAt);

    /**
     * 按标识读任务。
     *
     * @param taskId 任务标识
     * @return 任务记录，不存在时为空
     */
    Optional<TaskRecord> task(String taskId);

    /**
     * 按会话读任务。任务与会话一一对应，所以最多一条。
     *
     * @param sessionId 会话标识
     * @return 任务记录，没有绑定任务时为空
     */
    Optional<TaskRecord> taskBySession(SessionId sessionId);

    /**
     * 按作用域列出任务，按创建时间升序，最多 limit 条。管理类查询必须带作用域。
     *
     * @param scopeRef 作用域引用，不能为空白
     * @param limit    最多取几条，必须是正数
     * @return 任务记录
     * @throws IllegalArgumentException 作用域缺失，或返回条数不是正数
     */
    List<TaskRecord> tasks(String scopeRef, int limit);

    /**
     * 关闭任务：写入关闭时间，已经关闭时是空操作。任务关闭不改变它下面运行的状态。
     *
     * @param taskId   任务标识
     * @param closedAt 关闭时间
     * @return 本次调用首次关闭任务时为 true
     */
    boolean closeTask(String taskId, Instant closedAt);

    /**
     * 按运行读等待记录。
     *
     * @param runId 运行标识
     * @return 等待记录，没有等待时为空
     */
    Optional<RunWaitRecord> runWait(RunId runId);

    /**
     * 取已经到期、尚未关闭的等待记录，按截止时间升序，最多 limit 条。唤醒巡检用它发现需要推进的运行。
     *
     * @param now   当前时间
     * @param limit 最多取几条，必须是正数
     * @return 到期的等待记录
     */
    List<RunWaitRecord> dueRunWaits(Instant now, int limit);

    /**
     * 投递一个信号：把信号键交给运行的等待。这是外部驱动的写入，发生在持有者之外。
     *
     * 等待不存在时信号作为提前信号保存，运行睡下时立即消费；等待存在时只接受等待声明的信号键。
     * 同一个键只服务一次等待，重复投递不会再次唤醒。
     *
     * @param runId     运行标识
     * @param signalKey 信号键
     * @param at        投递时间
     * @return 投递结论：已送达、重复、无效、已关闭或未找到
     */
    SignalDelivery deliverSignal(RunId runId, String signalKey, Instant at);

    /**
     * 关闭等待：写入状态与关闭时间，并清除运行的唤醒时间。等待不存在或已经关闭时返回 false。
     * 这是外部驱动或管理类写入，取消与超时收口都走它。
     *
     * @param runId    运行标识
     * @param status   关闭后的等待状态
     * @param closedAt 关闭时间
     * @return 本次调用关闭了一个未关闭的等待时为 true
     */
    boolean closeRunWait(RunId runId, String status, Instant closedAt);

    /**
     * 取消一个挂起中的运行：直接进入已取消并写终态，同时关闭等待、清除唤醒时间。
     * 只有运行仍在挂起、已经登记取消请求，并且没有持有者握着这次运行的执行权时才生效。
     * 取消之后投递的信号不再唤醒这个运行。
     *
     * @param runId      运行标识
     * @param finishedAt 结束时刻
     * @return 本次调用把运行推进到已取消时为 true
     */
    boolean cancelWaiting(RunId runId, Instant finishedAt);

    /**
     * 读一个运行的全部审批记录，按创建顺序。
     *
     * @param runId 运行标识
     * @return 审批记录列表，没有时为空列表
     */
    List<ApprovalRecord> approvals(RunId runId);

    /**
     * 按作用域列出待确认的审批，按创建时间升序，最多 limit 条。管理类查询必须带作用域。
     *
     * @param scopeRef 作用域引用
     * @param limit    最多取几条，必须是正数
     * @return 待确认的审批记录
     */
    List<ApprovalRecord> pendingApprovals(String scopeRef, int limit);

    /**
     * 按作用域、状态与创建时间列出审批，按创建时间升序，最多 limit 条。管理类查询必须带作用域。
     *
     * 这是审批域服务的只读查询入口。状态为空表示不限状态；起止时间为空表示不限时间，两端都是闭区间。
     *
     * @param scopeRef 作用域引用
     * @param status   审批状态，可空
     * @param from     创建时间下界，可空
     * @param to       创建时间上界，可空
     * @param limit    最多取几条，必须是正数
     * @return 审批记录
     */
    List<ApprovalRecord> queryApprovals(String scopeRef, ApprovalStatus status, Instant from, Instant to, int limit);

    /**
     * 按作用域、状态与创建时间列出审批，并从游标之后继续，按（创建时间、运行标识、调用标识）升序。
     *
     * 游标为上一页最后一条的创建时间、运行标识与调用标识；三者都为空表示第一页。三者一起构成稳定顺序，
     * 同一创建时间下的多条审批不会漏发或重发。管理类查询必须带作用域。
     *
     * @param scopeRef       作用域引用
     * @param status         审批状态，可空
     * @param from           创建时间下界，可空
     * @param to             创建时间上界，可空
     * @param afterCreatedAt 游标的创建时间，第一页为空
     * @param afterRunId     游标的运行标识，第一页为空
     * @param afterCallId    游标的调用标识，第一页为空
     * @param limit          最多取几条，必须是正数
     * @return 审批记录
     * @throws IllegalArgumentException 作用域缺失、游标部分缺失或返回条数不是正数
     */
    List<ApprovalRecord> queryApprovals(String scopeRef, ApprovalStatus status, Instant from, Instant to,
            Instant afterCreatedAt, RunId afterRunId, String afterCallId, int limit);

    /**
     * 记录一次审批决定：把待确认的审批改为新状态并记下审批人、决定理由与决定时间。
     *
     * 这是外部驱动的管理类写入，发生在运行挂起、没有持有者的时候。它只更新审批行，不写条目；
     * 唤醒后的持有者以 approval.decided 条目把决定落成事实。影响行数为 1 才算生效，已经决定或不存在时返回 false。
     *
     * @param runId        运行标识
     * @param callId       工具调用标识
     * @param status       决定后的状态，不能是待确认
     * @param approverRef  审批人标识
     * @param reason       决定理由，可空
     * @param decidedAt    决定时间
     * @return 本次调用把审批从待确认推进到终态时为 true
     */
    boolean recordApprovalDecision(RunId runId, String callId, ApprovalStatus status, String approverRef,
            String reason, Instant decidedAt);

    /**
     * 按原运行取它的后继运行。恢复游标记在运行行上，一个原运行最多对应一个后继运行。
     *
     * @param runId 原运行标识
     * @return 后继运行记录，还没有时为 empty
     */
    Optional<RunRecord> successorOf(RunId runId);

    /**
     * 读一个原运行的全部对账记录，按决定时间升序。
     *
     * @param runId 原运行标识
     * @return 对账记录列表，没有时为空列表
     */
    List<ReconciliationRecord> reconciliations(RunId runId);

    /**
     * 按运行与调用读一条对账记录。
     *
     * @param runId  原运行标识
     * @param callId 调用标识
     * @return 对账记录，没有裁决时为空
     */
    Optional<ReconciliationRecord> reconciliation(RunId runId, String callId);

    /**
     * 按作用域与受理时间列出还在等待人工裁决的对账运行，按受理时间升序，最多 limit 条。
     *
     * 待对账指运行以 RECONCILIATION_REQUIRED 结束、且还没有任何对账记录。管理类查询必须带作用域。
     *
     * @param scopeRef 作用域引用
     * @param from     受理时间下界，可空
     * @param to       受理时间上界，可空
     * @param limit    最多取几条，必须是正数
     * @return 待对账的运行记录
     */
    List<RunRecord> pendingReconciliations(String scopeRef, Instant from, Instant to, int limit);

    /**
     * 按作用域与受理时间列出待对账运行，并从游标之后继续，按（受理时间、运行标识）升序。
     *
     * 游标为上一页最后一条的受理时间与运行标识；二者都为空表示第一页。二者一起构成稳定顺序，
     * 同一受理时间下的多个运行不会漏发或重发。管理类查询必须带作用域。
     *
     * @param scopeRef       作用域引用
     * @param from           受理时间下界，可空
     * @param to             受理时间上界，可空
     * @param afterCreatedAt 游标的受理时间，第一页为空
     * @param afterRunId     游标的运行标识，第一页为空
     * @param limit          最多取几条，必须是正数
     * @return 待对账的运行记录
     * @throws IllegalArgumentException 作用域缺失、游标部分缺失或返回条数不是正数
     */
    List<RunRecord> pendingReconciliations(String scopeRef, Instant from, Instant to, Instant afterCreatedAt,
            RunId afterRunId, int limit);

    /**
     * 按作用域、裁决与决定时间列出已裁决的对账记录，按决定时间升序，最多 limit 条。
     * 裁决为空表示不限结论；起止时间为空表示不限时间，两端都是闭区间。管理类查询必须带作用域。
     *
     * @param scopeRef 作用域引用
     * @param decision 裁决，可空
     * @param from     决定时间下界，可空
     * @param to       决定时间上界，可空
     * @param limit    最多取几条，必须是正数
     * @return 对账记录
     */
    List<ReconciliationRecord> queryReconciliations(String scopeRef, ReconciliationDecision decision, Instant from,
            Instant to, int limit);

    /**
     * 记录一次对账裁决：原运行与调用标识组合唯一，只写入一次。
     *
     * 这是外部驱动的管理类写入，发生在原运行已经失败、没有持有者的时候。它只写对账行，不写条目；
     * 后继运行的持有者在启动提交里以 reconciliation.decided 条目把裁决落成事实。
     *
     * @param record 对账记录
     * @return 本次写入生效时为 true，已经裁决过时为 false
     */
    boolean recordReconciliationDecision(ReconciliationRecord record);

    /**
     * 追加一条运行尝试记录：运行与尝试序号的组合唯一。
     *
     * 这是执行事实的独立写入，发生在模型尝试结束时。它不追加条目、不改运行状态，所以不走持有者提交；
     * 适配器写入失败时抛出 StorageException。重复的尝试序号违反约束，由调用方决定是否忽略。
     *
     * @param attempt 尝试记录
     */
    void appendRunAttempt(RunAttemptRecord attempt);

    /**
     * 读一个运行的全部模型尝试，按尝试序号升序。
     *
     * @param runId 运行标识
     * @return 尝试记录列表，没有时为空列表
     */
    List<RunAttemptRecord> runAttempts(RunId runId);

    /**
     * 删除开始时间早于截止时刻的尝试记录，返回删除行数。清理任务按保留期调用它，不删除条目。
     *
     * @param cutoff 截止时刻
     * @return 删除的尝试记录数
     */
    default int deleteRunAttemptsBefore(Instant cutoff) {
        return deleteRunAttemptsBefore(cutoff, Integer.MAX_VALUE);
    }

    /**
     * 有上限地删除开始时间早于截止时刻的尝试记录，返回删除行数。清理任务分批调用它，单次不把库压满。
     *
     * @param cutoff 截止时刻
     * @param limit  本次最多删除几行，必须是正数
     * @return 删除的尝试记录数
     */
    int deleteRunAttemptsBefore(Instant cutoff, int limit);

    /**
     * 读一个作用域在某个周期的配额用量。
     *
     * @param scopeRef    作用域引用
     * @param periodStart 周期起点
     * @return 配额用量，还没有记录时为空
     */
    Optional<QuotaUsage> quotaUsage(String scopeRef, Instant periodStart);

    /**
     * 原子累加配额用量：没有记录时新建，有记录时在存储里累加。这是配额用量的一期入口，受理写库前的预占、
     * 过期回收的退还与运行结束的结算都通过配额存储完成，每次都返回累加后的完整用量。它发生在调度之前。
     *
     * @param scopeRef    作用域引用
     * @param callerRef   调用者标识
     * @param periodStart 周期起点
     * @param runs        本次增加或减少的运行次数，可以为负数
     * @param tokens      本次增加或减少的 token 数，可以为负数
     * @param updatedAt   更新时间
     * @return 累加后的配额用量
     */
    QuotaUsage addQuotaUsage(String scopeRef, String callerRef, Instant periodStart, int runs, long tokens,
            Instant updatedAt);

    /**
     * 保存一个大对象：内容哈希已经存在时复用，不覆盖已有内容。
     *
     * @param blob 大对象记录
     * @return 本次写入了一个新大对象时为 true
     */
    boolean saveBlob(BlobRecord blob);

    /**
     * 按内容哈希读大对象。
     *
     * @param sha256 内容哈希
     * @return 大对象记录，不存在时为空
     */
    Optional<BlobRecord> blob(String sha256);

    /**
     * 按内容哈希删除大对象。删除不存在的哈希时返回 false。
     *
     * @param sha256 内容哈希
     * @return 删除了一行时为 true
     */
    boolean deleteBlob(String sha256);

    /**
     * 读一个运行里属于某个编排节点或阶段的条目，按顺序号升序。
     *
     * @param runId  运行标识
     * @param nodeId 节点或阶段标识
     * @return 条目列表，没有时为空列表
     */
    List<Entry> entriesByNode(RunId runId, String nodeId);

    /**
     * 一条已经过期的执行权：哪个会话、当时握着的运行、租约在什么时候到期。
     *
     * @param sessionId  会话标识
     * @param runId      过期时握有执行权的运行
     * @param leaseUntil 租约到期时间
     */
    record ExpiredLease(SessionId sessionId, RunId runId, Instant leaseUntil) {

        /**
         * 校验三个组成部分存在。
         */
        public ExpiredLease {
            Objects.requireNonNull(sessionId, "会话标识不能为空");
            Objects.requireNonNull(runId, "运行标识不能为空");
            Objects.requireNonNull(leaseUntil, "租约到期时间不能为空");
        }
    }

    /**
     * 受理内容：写入运行记录之前的字段。
     *
     * @param callerRef  调用者标识
     * @param requestId  请求标识，不带时为空
     * @param configHash 钉住的配置快照哈希
     * @param input      用户输入
     * @param createdAt  受理时间
     * @param scopeRef   宿主传入的作用域引用，不带时为空
     * @param resumeFromRunId 后继运行继承的原运行，不是后继运行时为空
     * @param resumeSeq  后继运行从哪一条条目之后继续，不是后继运行时为 0
     * @param quotaReservationId 受理写库前已经预占的临时配额凭据，没有预占时为空；带了凭据的运行写入时处于等待绑定
     */
    record RunDraft(String callerRef, String requestId, ConfigSnapshotHash configHash, String input,
            Instant createdAt, String scopeRef, RunId resumeFromRunId, long resumeSeq, String quotaReservationId) {

        /**
         * 校验调用者、配置快照哈希、用户输入与受理时间存在；续跑游标与来源运行一致；预占凭据非空白。
         */
        public RunDraft {
            Objects.requireNonNull(callerRef, "调用者标识不能为空");
            Objects.requireNonNull(configHash, "配置快照哈希不能为空");
            Objects.requireNonNull(input, "用户输入不能为空");
            Objects.requireNonNull(createdAt, "受理时间不能为空");
            if (resumeFromRunId == null && resumeSeq != 0L) {
                throw new IllegalArgumentException("不是后继运行就不能带续跑游标，实际是 " + resumeSeq);
            }
            if (resumeFromRunId != null && resumeSeq < 1L) {
                throw new IllegalArgumentException("后继运行的续跑游标必须是正数，实际是 " + resumeSeq);
            }
            if (quotaReservationId != null && quotaReservationId.isBlank()) {
                throw new IllegalArgumentException("临时配额预占凭据不能为空白");
            }
        }

        /**
         * 不带临时配额预占凭据的受理内容，兼容一期与未启用配额的调用方。
         *
         * @param callerRef  调用者标识
         * @param requestId  请求标识
         * @param configHash 钉住的配置快照哈希
         * @param input      用户输入
         * @param createdAt  受理时间
         * @param scopeRef   宿主传入的作用域引用，不带时为空
         * @param resumeFromRunId 后继运行继承的原运行
         * @param resumeSeq  后继运行的续跑游标
         */
        public RunDraft(String callerRef, String requestId, ConfigSnapshotHash configHash, String input,
                Instant createdAt, String scopeRef, RunId resumeFromRunId, long resumeSeq) {
            this(callerRef, requestId, configHash, input, createdAt, scopeRef, resumeFromRunId, resumeSeq, null);
        }

        /**
         * 不带续跑游标的受理内容，兼容一期与普通运行。
         *
         * @param callerRef  调用者标识
         * @param requestId  请求标识
         * @param configHash 钉住的配置快照哈希
         * @param input      用户输入
         * @param createdAt  受理时间
         * @param scopeRef   宿主传入的作用域引用，不带时为空
         */
        public RunDraft(String callerRef, String requestId, ConfigSnapshotHash configHash, String input,
                Instant createdAt, String scopeRef) {
            this(callerRef, requestId, configHash, input, createdAt, scopeRef, null, 0L, null);
        }

        /**
         * 不带作用域与续跑游标的受理内容，兼容一期与尚未接入作用域的调用方。
         *
         * @param callerRef  调用者标识
         * @param requestId  请求标识
         * @param configHash 钉住的配置快照哈希
         * @param input      用户输入
         * @param createdAt  受理时间
         */
        public RunDraft(String callerRef, String requestId, ConfigSnapshotHash configHash, String input,
                Instant createdAt) {
            this(callerRef, requestId, configHash, input, createdAt, null, null, 0L, null);
        }
    }

    /**
     * 一次提交里的一条写入。
     */
    sealed interface Write permits AppendEntry, AppendToolLedger, PermitToolLedger, FinishToolLedger, UpdateRun,
            ReleaseExecutionRight, UpdateProgress, ConsumeRunInputs, OpenRunWait, CloseRunWait, AppendApproval,
            DecideApproval, AppendRunAttempt {
    }

    /**
     * 追加一条条目。顺序号由持有者分配，存储保证会话内唯一。
     *
     * @param entry 条目
     */
    record AppendEntry(Entry entry) implements Write {
    }

    /**
     * 追加一条待派发的工具台账行。幂等键在台账里唯一，重复追加违反约束，整批写入作废。
     *
     * @param record 台账行，状态必须是待派发
     */
    record AppendToolLedger(ToolLedgerRecord record) implements Write {

        /**
         * 校验台账行存在且处于待派发状态。
         */
        public AppendToolLedger {
            Objects.requireNonNull(record, "台账行不能为空");
            if (record.status() != ToolLedgerStatus.PENDING) {
                throw new IllegalArgumentException("追加的台账行必须是待派发状态");
            }
        }
    }

    /**
     * 放行一次写调用：把台账行从待派发改为派发中。行不存在或已经不在待派发时整批写入作废。
     *
     * @param idempotencyKey 工具幂等键
     */
    record PermitToolLedger(ToolIdempotencyKey idempotencyKey) implements Write {

        /**
         * 校验幂等键存在。
         */
        public PermitToolLedger {
            Objects.requireNonNull(idempotencyKey, "工具幂等键不能为空");
        }
    }

    /**
     * 结束一次工具调用：把台账行改为已结束并记下耗时。行不存在或已经结束时整批写入作废。
     *
     * @param idempotencyKey 工具幂等键
     * @param durationMillis 调用耗时毫秒数
     */
    record FinishToolLedger(ToolIdempotencyKey idempotencyKey, long durationMillis) implements Write {

        /**
         * 校验幂等键存在、耗时非负。
         */
        public FinishToolLedger {
            Objects.requireNonNull(idempotencyKey, "工具幂等键不能为空");
            if (durationMillis < 0L) {
                throw new IllegalArgumentException("调用耗时不能为负数，实际是 " + durationMillis);
            }
        }
    }

    /**
     * 更新运行记录的状态行。运行已经进入终态时更新不生效，整批提交返回 false：
     * 排队中的运行可能已被取消，持有人在开场提交里不能把终态覆盖回运行中。
     *
     * @param run 新的运行记录
     */
    record UpdateRun(RunRecord run) implements Write {
    }

    /**
     * 释放执行权：清掉会话行上的当前运行、持有者令牌与租约。
     */
    record ReleaseExecutionRight() implements Write {
    }

    /**
     * 取走收件箱里的若干行：把它们标记为已取走并记下落成的条目顺序号。
     * 取走与对应的用户条目追加在同一次提交里；行不存在、不属于本次提交的运行或已经取走时整批作废。
     *
     * @param inputIds    收件箱行标识
     * @param consumedSeq 落成的最后一条用户条目的顺序号
     */
    record ConsumeRunInputs(List<Long> inputIds, long consumedSeq) implements Write {

        /**
         * 校验标识列表存在且非空，顺序号为正数。
         */
        public ConsumeRunInputs {
            Objects.requireNonNull(inputIds, "收件箱行标识不能为空");
            if (inputIds.isEmpty()) {
                throw new IllegalArgumentException("收件箱行标识不能为空列表");
            }
            inputIds = List.copyOf(inputIds);
            if (consumedSeq < 1L) {
                throw new IllegalArgumentException("落成条目的顺序号必须是正数，实际是 " + consumedSeq);
            }
        }
    }

    /**
     * 开启一次等待：写入等待记录，消费已经提前到达的信号，并把运行的唤醒时间设为截止时间或最早信号到达时间。
     * 运行已有未关闭的等待时整批作废；已经关闭的等待可以被新等待覆盖。
     *
     * @param waitRecord 等待记录
     */
    record OpenRunWait(RunWaitRecord waitRecord) implements Write {

        /**
         * 校验等待记录存在，且属于本次提交的运行。
         */
        public OpenRunWait {
            Objects.requireNonNull(waitRecord, "等待记录不能为空");
        }
    }

    /**
     * 关闭本次运行的等待：写入状态与关闭时间，并清除唤醒时间。运行没有等待时整批作废。
     *
     * @param status   关闭后的等待状态
     * @param closedAt 关闭时间
     */
    record CloseRunWait(String status, Instant closedAt) implements Write {

        /**
         * 校验状态非空白、关闭时间存在。
         */
        public CloseRunWait {
            Objects.requireNonNull(status, "等待状态不能为空");
            Objects.requireNonNull(closedAt, "关闭时间不能为空");
            if (status.isBlank()) {
                throw new IllegalArgumentException("等待状态不能为空白");
            }
        }
    }

    /**
     * 追加一条待确认的审批。运行与调用标识的组合在存储里唯一。
     *
     * @param approval 审批记录
     */
    record AppendApproval(ApprovalRecord approval) implements Write {

        /**
         * 校验审批记录存在。
         */
        public AppendApproval {
            Objects.requireNonNull(approval, "审批记录不能为空");
        }
    }

    /**
     * 记录审批决定：把待确认的审批改为新状态并记下审批人、理由与决定时间。记录不存在或已经决定时整批作废。
     *
     * 这是持有者在等待之外补记决定的写法；运行挂起、没有持有者时用端口上的管理类写入。
     *
     * @param callId      工具调用标识
     * @param status      决定后的状态，不能是待确认
     * @param approverRef 审批人标识
     * @param reason      决定理由，可空
     * @param decidedAt   决定时间
     */
    record DecideApproval(String callId, String status, String approverRef, String reason, Instant decidedAt)
            implements Write {

        /**
         * 校验调用标识、状态、审批人与决定时间存在，状态已经离开待确认。
         */
        public DecideApproval {
            Objects.requireNonNull(callId, "调用标识不能为空");
            Objects.requireNonNull(status, "审批状态不能为空");
            Objects.requireNonNull(approverRef, "审批人标识不能为空");
            Objects.requireNonNull(decidedAt, "决定时间不能为空");
            if (!ApprovalStatus.fromCode(status).decided()) {
                throw new IllegalArgumentException("决定后的审批状态不能是待确认");
            }
        }
    }

    /**
     * 追加一条运行尝试记录。运行与尝试序号的组合在存储里唯一。
     *
     * @param attempt 运行尝试记录
     */
    record AppendRunAttempt(RunAttemptRecord attempt) implements Write {

        /**
         * 校验尝试记录存在。
         */
        public AppendRunAttempt {
            Objects.requireNonNull(attempt, "运行尝试记录不能为空");
        }
    }

    /**
     * 更新运行上暂存的生成中文本：只改动进度，不碰状态、计数与结束信息。空串表示清除。
     *
     * 只有仅包含这一条写入的提交才允许延迟，写条目、改运行状态、放行写工具的提交都不得延迟。
     *
     * @param text 暂存文本，空串表示清除
     */
    record UpdateProgress(String text) implements Write {

        /**
         * 校验暂存文本存在。
         */
        public UpdateProgress {
            Objects.requireNonNull(text, "暂存文本不能为空");
        }
    }
}

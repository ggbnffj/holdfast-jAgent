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
 * 带持有者令牌的提交是唯一的写入口。不带令牌的方法只有受理与获取执行权，它们必然发生在持有者存在之前，
 * 各自有带条件的语义。租约与过期的比较全部用存储自己的时钟，所以租约参数是时长而不是时刻。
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
     * @param limit 最多取几条，必须是正数
     * @return 排队中的运行记录
     */
    List<RunRecord> queuedRuns(int limit);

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
     *
     * @param sessionId 会话标识
     * @param runId     要取得执行权的运行
     * @param token     持有者令牌
     * @param lease     租约时长
     * @return 获得执行权时为 true，已有未过期的租约时为 false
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
     * 读运行上暂存的生成中文本。它是模型还在输出时的进度，不是条目；回合完成后由助手条目取代并清除。
     *
     * @param runId 运行标识
     * @return 暂存文本，没有时为空
     */
    Optional<String> progress(RunId runId);

    /**
     * 取会话里最早受理的、仍在排队中的运行。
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
     */
    record RunDraft(String callerRef, String requestId, ConfigSnapshotHash configHash, String input,
            Instant createdAt) {

        /**
         * 校验调用者、配置快照哈希、用户输入与受理时间存在。
         */
        public RunDraft {
            Objects.requireNonNull(callerRef, "调用者标识不能为空");
            Objects.requireNonNull(configHash, "配置快照哈希不能为空");
            Objects.requireNonNull(input, "用户输入不能为空");
            Objects.requireNonNull(createdAt, "受理时间不能为空");
        }
    }

    /**
     * 一次提交里的一条写入。
     */
    sealed interface Write permits AppendEntry, AppendToolLedger, PermitToolLedger, FinishToolLedger, UpdateRun,
            ReleaseExecutionRight, UpdateProgress, ConsumeRunInputs {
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

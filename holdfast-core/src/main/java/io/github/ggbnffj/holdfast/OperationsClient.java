package io.github.ggbnffj.holdfast;

import io.github.ggbnffj.holdfast.port.ApprovalRecord;
import io.github.ggbnffj.holdfast.port.ApprovalStatus;
import io.github.ggbnffj.holdfast.port.ModelChannelConfig;
import io.github.ggbnffj.holdfast.port.ReconciliationDecision;
import io.github.ggbnffj.holdfast.port.ReconciliationRecord;
import io.github.ggbnffj.holdfast.port.RiskLevel;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunRecord;
import io.github.ggbnffj.holdfast.port.SignalDelivery;
import io.github.ggbnffj.holdfast.replay.CandidateComparison;
import io.github.ggbnffj.holdfast.replay.ReplayMode;
import io.github.ggbnffj.holdfast.replay.ReplayReport;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * 门面：管理类操作，向挂起运行投递输入信号，以及查询与裁决审批和对账。
 *
 * 职责说明：
 * 内置 REST 端点经本门面进入内核，不直接依赖 internal 的治理服务。投递输入只写运行的收件箱并投递信号；
 * 审批与对账只做查询与人工裁决，审批决定与台账放行保持既有的事务语义，裁决由后继运行落成事实。
 *
 * 约束说明：
 * 管理类查询必须带作用域，不提供全库列表。审批人身份由宿主安全框架解析后传入，权限由审批策略裁定。
 *
 * @author liushuo
 * @date 2026/12/08
 */
public interface OperationsClient {

    /**
     * 向一个运行投递输入与信号，用于唤醒挂起中的运行。
     *
     * 输入文本非空时写入运行的收件箱，由唤醒后的持有者落成用户条目；信号键投递遵循等待的一次性语义。
     *
     * @param runId     运行标识
     * @param signalKey 信号键
     * @param input     输入文本，可空
     * @return 信号投递结论：已送达、重复、无效、已关闭或未找到
     * @throws IllegalArgumentException 运行标识或信号键为空白
     */
    SignalDelivery deliverInput(RunId runId, String signalKey, String input);

    /**
     * 按作用域、状态、智能体与创建时间列出一页审批。状态为空表示不限状态。
     *
     * 分页游标是不透明文本，由上一页的 nextCursor 原样带回；第一页传空。游标与完整的排序键绑定，
     * 同一创建时间下的多条审批不会漏发或重发。管理类查询必须带作用域，不提供全库列表。
     *
     * @param scopeRef 作用域引用，不能为空白
     * @param status   审批状态，可空
     * @param agentKey 智能体键，可空表示不限智能体
     * @param from     创建时间下界，可空
     * @param to       创建时间上界，可空
     * @param cursor   分页游标，第一页为空
     * @param limit    最多取几条，必须是正数
     * @return 审批页与下一页游标
     * @throws IllegalArgumentException 作用域缺失、游标非法，或返回条数不是正数
     */
    ApprovalPage approvals(String scopeRef, ApprovalStatus status, String agentKey, Instant from, Instant to,
            String cursor, int limit);

    /**
     * 批准或拒绝一次审批。重复同一结论是幂等的，不同结论按冲突拒绝，未授权审批人拒绝。
     *
     * @param runId       运行标识
     * @param callId      调用标识
     * @param approverRef 审批人标识
     * @param decision    结论，只能是已批准或已拒绝
     * @param reason      决定理由，可空
     * @return 裁决结果
     * @throws IllegalArgumentException 结论不是批准或拒绝
     */
    ApprovalDecision decideApproval(RunId runId, String callId, String approverRef, ApprovalStatus decision,
            String reason);

    /**
     * 按作用域与受理时间列出一页待对账运行及其未知写调用。管理类查询必须带作用域。
     *
     * 分页游标是不透明文本，由上一页的 nextCursor 原样带回；第一页传空。游标与完整的排序键绑定，
     * 同一受理时间下的多个运行不会漏发或重发。不提供全库列表。
     *
     * @param scopeRef 作用域引用，不能为空白
     * @param from     受理时间下界，可空
     * @param to       受理时间上界，可空
     * @param cursor   分页游标，第一页为空
     * @param limit    最多取几条，必须是正数
     * @return 待对账页与下一页游标
     * @throws IllegalArgumentException 作用域缺失、游标非法，或返回条数不是正数
     */
    ReconciliationPage reconciliations(String scopeRef, Instant from, Instant to, String cursor, int limit);

    /**
     * 提交一次人工对账裁决。成功与失败注入后继运行，重试由后继运行沿用原幂等键重新执行。
     *
     * @param runId     原运行标识
     * @param callId    调用标识
     * @param decidedBy 裁决人标识
     * @param decision  人工裁决
     * @param reason    裁决理由或人工结论，可空
     * @return 裁决结果与后继运行
     */
    ReconciliationResult reconcile(RunId runId, String callId, String decidedBy, ReconciliationDecision decision,
            String reason);

    /**
     * 从一次已结束的运行生成回放，返回回放报告。
     *
     * 回放使用隔离的临时会话，写工具永不真实执行，原会话、原台账与原运行只读。材料缺失或版本不兼容时
     * 返回带失败说明的报告，不创建空回放。作用域非空时必须与原运行一致；幂等键非空时同一实例内重复调用
     * 返回首次的报告，不重复创建回放运行。
     *
     * @param runId          原运行标识
     * @param mode           回放模式
     * @param scopeRef       调用方作用域，可空；非空时必须与原运行一致
     * @param idempotencyKey 可选幂等键，空或空白表示不去重
     * @return 回放报告
     * @throws IllegalArgumentException 作用域不匹配
     * @throws java.util.NoSuchElementException 原运行不存在
     */
    ReplayReport replay(RunId runId, ReplayMode mode, String scopeRef, String idempotencyKey);

    /**
     * 从一次已结束的运行生成回放，并允许为半量回放与只读实跑显式指定候选渠道配置。
     *
     * 半量回放与只读实跑需要实时调用模型：运行钉住的渠道配置可还原时按历史值还原，宿主传入的候选渠道配置
     * 优先于钉住值并作为显式候选使用；无法判定时预检拒绝，不创建回放运行。全量回放只使用录制的模型与工具
     * 结果，忽略候选配置。报告按渠道列出实际使用的配置来源与限制说明。
     *
     * @param runId             原运行标识
     * @param mode              回放模式
     * @param scopeRef          调用方作用域，可空；非空时必须与原运行一致
     * @param idempotencyKey    可选幂等键，空或空白表示不去重
     * @param candidateChannels 候选渠道配置，按渠道名索引；空映射表示不使用候选值
     * @return 回放报告
     * @throws IllegalArgumentException 作用域不匹配，或候选渠道配置的键与描述符渠道名不一致
     * @throws java.util.NoSuchElementException 原运行不存在
     */
    default ReplayReport replay(RunId runId, ReplayMode mode, String scopeRef, String idempotencyKey,
            Map<String, ModelChannelConfig> candidateChannels) {
        if (candidateChannels == null || candidateChannels.isEmpty()) {
            return replay(runId, mode, scopeRef, idempotencyKey);
        }
        throw new UnsupportedOperationException("当前实现不支持显式指定候选渠道配置的回放");
    }

    /**
     * 按回放运行标识取回放报告，供报告下载或审计查看。
     *
     * @param replayRunId 回放运行标识
     * @return 回放报告
     * @throws java.util.NoSuchElementException 报告不存在或已经过期
     */
    ReplayReport replayReport(RunId replayRunId);

    /**
     * 对比两次已结束运行：同一输入下两个候选配置的完成度、工具正确性、结果质量、成本与延迟。
     *
     * 只汇总执行事实，不自动发布任何配置；两次运行输入不同或尚未结束时拒绝。
     *
     * @param baselineRunId  基线运行标识
     * @param candidateRunId 候选运行标识
     * @return 候选配置对比
     * @throws IllegalArgumentException 两次运行输入不同
     * @throws java.util.NoSuchElementException 任一次运行不存在
     * @throws IllegalStateException 任一次运行尚未结束
     */
    CandidateComparison compareRuns(RunId baselineRunId, RunId candidateRunId);

    /**
     * 一次审批裁决的结果：结论类别与裁决后的记录。
     *
     * @param outcome  结论类别
     * @param approval 裁决后的审批记录，未找到时为空
     * @author liushuo
     * @date 2026/12/08
     */
    record ApprovalDecision(Outcome outcome, ApprovalRecord approval) {

        /**
         * 校验结论类别存在。
         */
        public ApprovalDecision {
            Objects.requireNonNull(outcome, "裁决结论类别不能为空");
        }

        /**
         * 审批裁决结论类别。
         *
         * @author liushuo
         * @date 2026/12/08
         */
        public enum Outcome {

            /** 本次调用把审批推进到了终态。 */
            DECIDED,

            /** 已有同一结论，重复决定幂等。 */
            DUPLICATE,

            /** 已有不同结论，冲突决定被拒绝。 */
            CONFLICT,

            /** 审批人不在授权名单里。 */
            UNAUTHORIZED,

            /** 审批不存在。 */
            NOT_FOUND,

            /** 截止时间还没有到，不能过期。 */
            NOT_DUE
        }
    }

    /**
     * 审批列表的一页：本页记录与下一页游标。
     *
     * @param items      本页审批
     * @param nextCursor 下一页游标，没有下一页时为空
     * @author liushuo
     * @date 2026/12/08
     */
    record ApprovalPage(List<ApprovalRecord> items, String nextCursor) {

        /**
         * 校验组成部分存在，冻结本页列表。
         */
        public ApprovalPage {
            Objects.requireNonNull(items, "审批列表不能为空");
            items = List.copyOf(items);
        }
    }

    /**
     * 待对账列表的一页：本页详情与下一页游标。
     *
     * @param items      本页待对账详情
     * @param nextCursor 下一页游标，没有下一页时为空
     * @author liushuo
     * @date 2026/12/08
     */
    record ReconciliationPage(List<ReconciliationView> items, String nextCursor) {

        /**
         * 校验组成部分存在，冻结本页列表。
         */
        public ReconciliationPage {
            Objects.requireNonNull(items, "待对账列表不能为空");
            items = List.copyOf(items);
        }
    }

    /**
     * 一次待对账运行：原运行与结果未知的写调用。
     *
     * @param run   原运行
     * @param calls 结果未知的写调用，按台账落库顺序
     * @author liushuo
     * @date 2026/12/08
     */
    record ReconciliationView(RunRecord run, List<ReconciliationCall> calls) {

        /**
         * 校验组成部分存在，冻结调用列表。
         */
        public ReconciliationView {
            Objects.requireNonNull(run, "运行记录不能为空");
            Objects.requireNonNull(calls, "未知写调用不能为空");
            calls = List.copyOf(calls);
        }
    }

    /**
     * 一次结果未知的写调用：工具、参数、参数摘要、幂等键与风险等级。
     *
     * @param callId            调用标识
     * @param toolName          工具名
     * @param parameters        调用参数，JSON 文本
     * @param parametersSummary 参数摘要
     * @param idempotencyKey    原工具调用的幂等键文本
     * @param riskLevel         风险等级
     * @author liushuo
     * @date 2026/12/08
     */
    record ReconciliationCall(String callId, String toolName, String parameters, String parametersSummary,
            String idempotencyKey, RiskLevel riskLevel) {
    }

    /**
     * 一次对账裁决的结果：结论类别、对账记录与后继运行。
     *
     * @param outcome        结论类别
     * @param record         对账记录，未找到或不可对账时为空
     * @param successorRunId 后继运行标识，未创建时为空
     * @author liushuo
     * @date 2026/12/08
     */
    record ReconciliationResult(Outcome outcome, ReconciliationRecord record, RunId successorRunId) {

        /**
         * 校验结论类别存在。
         */
        public ReconciliationResult {
            Objects.requireNonNull(outcome, "裁决结论类别不能为空");
        }

        /**
         * 对账裁决结论类别。
         *
         * @author liushuo
         * @date 2026/12/08
         */
        public enum Outcome {

            /** 本次写入裁决并创建后继运行。 */
            DECIDED,

            /** 已有同一结论，重复裁决幂等。 */
            DUPLICATE,

            /** 已有不同结论，冲突裁决被拒绝。 */
            CONFLICT,

            /** 裁决人不在授权名单里。 */
            UNAUTHORIZED,

            /** 运行不存在。 */
            NOT_FOUND,

            /** 运行不是以待对账结束，或调用不是结果未知的写调用。 */
            NOT_RECONCILABLE
        }
    }
}

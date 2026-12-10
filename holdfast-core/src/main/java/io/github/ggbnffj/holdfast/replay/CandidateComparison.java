package io.github.ggbnffj.holdfast.replay;

import io.github.ggbnffj.holdfast.port.ConfigSnapshotHash;
import io.github.ggbnffj.holdfast.port.FinishCause;
import io.github.ggbnffj.holdfast.port.RunId;
import io.github.ggbnffj.holdfast.port.RunStatus;
import io.github.ggbnffj.holdfast.port.Usage;

import java.util.Objects;

/**
 * 候选配置对比：同一输入在两次运行上的完成度、工具正确性、结果质量、成本与延迟。
 *
 * 职责说明：
 * 宿主用两个候选配置各跑一次同输入运行，再把两次运行交给内核对比。内核只汇总执行事实：完成度看终态与
 * 结束原因，工具正确性看工具调用成功比例，结果质量按完成度与工具正确性归一成 GOOD/PARTIAL/FAILED，
 * 成本按 token 计，延迟按受理到结束的墙钟时长计。报告只作决策输入，不自动发布任何配置。
 *
 * 约束说明：
 * 两次运行必须已经结束，输入必须相同；不同输入直接拒绝，不猜、不静默对齐。导出为版本化 JSONL，
 * 每行带格式版本，格式与训练平台解耦。
 *
 * @param input     两次运行共用的输入文本
 * @param baseline  基线候选
 * @param candidate 对比候选
 * @author liushuo
 * @date 2026/12/09
 */
public record CandidateComparison(String input, Candidate baseline, Candidate candidate) {

    /** 导出格式版本。 */
    public static final int EXPORT_VERSION = 1;

    /**
     * 校验输入与两个候选存在。
     */
    public CandidateComparison {
        Objects.requireNonNull(input, "输入文本不能为空");
        Objects.requireNonNull(baseline, "基线候选不能为空");
        Objects.requireNonNull(candidate, "对比候选不能为空");
    }

    /**
     * 导出为版本化 JSONL：每个候选一行，行内带格式版本。
     *
     * @return JSONL 文本，以换行结尾
     */
    public String toJsonl() {
        return line(baseline) + line(candidate);
    }

    /**
     * 一个候选的一行 JSONL。
     *
     * @param candidate 候选
     * @return 一行 JSON
     */
    private static String line(Candidate candidate) {
        StringBuilder json = new StringBuilder(256);
        json.append('{');
        json.append("\"version\":").append(EXPORT_VERSION);
        json.append(',');
        field(json, "type", "candidate");
        json.append(',');
        field(json, "runId", candidate.runId().value());
        json.append(',');
        field(json, "agentKey", candidate.agentKey());
        json.append(',');
        field(json, "configHash", candidate.configHash().value());
        json.append(',');
        field(json, "skillHash", candidate.skillHash());
        json.append(',');
        field(json, "status", candidate.status().name());
        json.append(',');
        field(json, "finishCause", candidate.finishCause().name());
        json.append(',');
        json.append("\"completed\":").append(candidate.completed()).append(',');
        json.append("\"toolCalls\":").append(candidate.toolCalls()).append(',');
        json.append("\"failedToolCalls\":").append(candidate.failedToolCalls()).append(',');
        json.append("\"toolCorrectness\":").append(candidate.toolCorrectness()).append(',');
        field(json, "quality", candidate.quality().name());
        json.append(',');
        json.append("\"inputTokens\":").append(candidate.usage().inputTokens()).append(',');
        json.append("\"outputTokens\":").append(candidate.usage().outputTokens()).append(',');
        json.append("\"costTokens\":").append(candidate.costTokens()).append(',');
        json.append("\"latencyMillis\":").append(candidate.latencyMillis());
        json.append('}').append('\n');
        return json.toString();
    }

    /**
     * 写一个字符串字段。
     *
     * @param json  目标
     * @param name  字段名
     * @param value 字段值，可以为空
     */
    private static void field(StringBuilder json, String name, String value) {
        json.append('"').append(name).append("\":");
        if (value == null) {
            json.append("null");
            return;
        }
        json.append('"');
        for (int index = 0; index < value.length(); index++) {
            char ch = value.charAt(index);
            switch (ch) {
                case '"' -> json.append("\\\"");
                case '\\' -> json.append("\\\\");
                case '\n' -> json.append("\\n");
                case '\r' -> json.append("\\r");
                case '\t' -> json.append("\\t");
                default -> {
                    if (ch < 0x20) {
                        json.append(String.format("\\u%04x", (int) ch));
                    } else {
                        json.append(ch);
                    }
                }
            }
        }
        json.append('"');
    }

    /**
     * 一个候选的运行事实与派生指标。
     *
     * @param runId          运行标识
     * @param agentKey       智能体键
     * @param configHash     配置快照哈希
     * @param skillHash      技能哈希，没有技能时为空
     * @param status         终态
     * @param finishCause    结束原因
     * @param completed      是否目标达成
     * @param toolCalls      工具调用总数
     * @param failedToolCalls 失败的工具调用数
     * @param toolCorrectness 工具正确率，没有工具调用时为 1
     * @param quality        归一后的结果质量
     * @param usage          累计用量
     * @param costTokens     成本，按输入与输出 token 之和计
     * @param latencyMillis  受理到结束的毫秒数
     */
    public record Candidate(RunId runId, String agentKey, ConfigSnapshotHash configHash, String skillHash,
            RunStatus status, FinishCause finishCause, boolean completed, int toolCalls, int failedToolCalls,
            double toolCorrectness, Quality quality, Usage usage, long costTokens, long latencyMillis) {

        /**
         * 校验必要组成部分存在，计数与耗时不为负数。
         */
        public Candidate {
            Objects.requireNonNull(runId, "运行标识不能为空");
            Objects.requireNonNull(agentKey, "智能体键不能为空");
            Objects.requireNonNull(configHash, "配置快照哈希不能为空");
            Objects.requireNonNull(status, "终态不能为空");
            Objects.requireNonNull(finishCause, "结束原因不能为空");
            Objects.requireNonNull(quality, "结果质量不能为空");
            Objects.requireNonNull(usage, "用量不能为空");
            if (toolCalls < 0 || failedToolCalls < 0 || costTokens < 0L || latencyMillis < 0L) {
                throw new IllegalArgumentException("候选指标不能为负数");
            }
        }
    }

    /**
     * 结果质量：完成且工具全对为 GOOD，完成但工具有失败为 PARTIAL，其余为 FAILED。
     */
    public enum Quality {

        /** 目标达成且工具全对。 */
        GOOD,

        /** 目标达成但工具有失败。 */
        PARTIAL,

        /** 没有达成目标。 */
        FAILED
    }
}

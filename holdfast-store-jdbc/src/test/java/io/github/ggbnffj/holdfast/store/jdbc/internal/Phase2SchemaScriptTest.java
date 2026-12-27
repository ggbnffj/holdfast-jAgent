package io.github.ggbnffj.holdfast.store.jdbc.internal;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 二期升级脚本的静态检查：两个方言都覆盖新增表、运行行与条目的列变更。
 *
 * 测试接缝说明：
 * 从类路径读取 V3 脚本原文，不连接数据库。数据库可用时，SchemaVersionTest 与存储契约测试负责执行验证。
 *
 * @author liushuo
 * @date 2026/12/08
 */
class Phase2SchemaScriptTest {

    /** 脚本所在的类路径根目录。 */
    private static final String RESOURCE_ROOT = "holdfast/store/";

    /** 二期升级脚本文件名。 */
    private static final String SCRIPT = "V3__phase2_schema.sql";

    /** 信号收件箱升级脚本文件名。 */
    private static final String SIGNAL_SCRIPT = "V4__run_signal.sql";

    /** 审批策略升级脚本文件名。 */
    private static final String APPROVAL_SCRIPT = "V5__approval_policy.sql";

    /** 对账升级脚本文件名。 */
    private static final String RECONCILIATION_SCRIPT = "V6__reconciliation.sql";

    /** 运行尝试输出升级脚本文件名。 */
    private static final String ATTEMPT_OUTPUT_SCRIPT = "V7__run_attempt_output.sql";

    /** 配额预占与遥测 sink 升级脚本文件名。 */
    private static final String QUOTA_LEASE_SCRIPT = "V8__quota_lease_and_telemetry.sql";

    /** 回放报告升级脚本文件名。 */
    private static final String REPLAY_REPORT_SCRIPT = "V9__replay_report.sql";

    /** 配额绑定与临时预占过期升级脚本文件名。 */
    private static final String QUOTA_BINDING_SCRIPT = "V10__quota_binding.sql";

    /** 待补绑扫描索引升级脚本文件名。 */
    private static final String QUOTA_RECOVERY_SCRIPT = "V11__quota_binding_recovery.sql";

    /** 终态补结扫描索引升级脚本文件名。 */
    private static final String QUOTA_SETTLEMENT_SCRIPT = "V12__quota_settlement_recovery.sql";

    /** 两个方言的脚本目录。 */
    private static final String[] DIALECTS = {"mysql", "postgresql"};

    /** 脚本必须出现的表名片段。 */
    private static final String[] TABLES = {"_task", "_run_wait", "_approval", "_run_attempt", "_quota_usage",
            "_blob"};

    @Test
    void shouldCoverEveryPhaseTwoTableAndColumnInBothDialects() {
        for (String dialect : DIALECTS) {
            String content = read(dialect, SCRIPT);
            for (String table : TABLES) {
                assertThat(content).as(dialect + " 脚本缺少表 " + table).contains(table);
            }
            assertThat(content).as(dialect + " 脚本缺少运行行新列").contains("task_id").contains("scope_ref")
                    .contains("resume_from_run_id").contains("resume_seq");
            assertThat(content).as(dialect + " 脚本缺少条目节点列").contains("node_id");
            assertThat(content).as(dialect + " 脚本缺少版本记录").contains("_schema_version");
        }
    }

    @Test
    void shouldCoverTheSignalInboxInBothDialects() {
        for (String dialect : DIALECTS) {
            String content = read(dialect, SIGNAL_SCRIPT);
            assertThat(content).as(dialect + " 脚本缺少信号收件箱表").contains("_run_signal")
                    .contains("signal_key").contains("consumed_at");
            assertThat(content).as(dialect + " 脚本缺少版本记录").contains("_schema_version");
        }
    }

    @Test
    void shouldCoverTheApprovalPolicyColumnsInBothDialects() {
        for (String dialect : DIALECTS) {
            String content = read(dialect, APPROVAL_SCRIPT);
            assertThat(content).as(dialect + " 脚本缺少审批列").contains("_approval")
                    .contains("risk_level").contains("decision_reason");
            assertThat(content).as(dialect + " 脚本缺少版本记录").contains("_schema_version");
        }
    }

    @Test
    void shouldCoverTheReconciliationTableInBothDialects() {
        for (String dialect : DIALECTS) {
            String content = read(dialect, RECONCILIATION_SCRIPT);
            assertThat(content).as(dialect + " 脚本缺少对账表").contains("_reconciliation")
                    .contains("call_id").contains("idempotency_key").contains("decided_at");
            assertThat(content).as(dialect + " 脚本缺少版本记录").contains("_schema_version");
        }
    }

    @Test
    void shouldCoverTheRunAttemptOutputColumnsInBothDialects() {
        for (String dialect : DIALECTS) {
            String content = read(dialect, ATTEMPT_OUTPUT_SCRIPT);
            assertThat(content).as(dialect + " 脚本缺少尝试输出列").contains("_run_attempt")
                    .contains("output").contains("output_truncated");
            assertThat(content).as(dialect + " 脚本缺少版本记录").contains("_schema_version");
        }
    }

    @Test
    void shouldCoverTheQuotaLeaseAndTelemetryTablesInBothDialects() {
        for (String dialect : DIALECTS) {
            String content = read(dialect, QUOTA_LEASE_SCRIPT);
            assertThat(content).as(dialect + " 脚本缺少配额凭据表").contains("_quota_lease")
                    .contains("reservation_id").contains("reserved_tokens");
            assertThat(content).as(dialect + " 脚本缺少遥测表").contains("_telemetry")
                    .contains("trace_id").contains("attempt_no");
            assertThat(content).as(dialect + " 脚本缺少版本记录").contains("_schema_version");
        }
    }

    @Test
    void shouldCoverTheReplayReportTableInBothDialects() {
        for (String dialect : DIALECTS) {
            String content = read(dialect, REPLAY_REPORT_SCRIPT);
            assertThat(content).as(dialect + " 脚本缺少回放报告表").contains("_replay_report")
                    .contains("replay_run_id").contains("original_run_id").contains("idempotency_key")
                    .contains("report_json").contains("created_at");
            assertThat(content).as(dialect + " 脚本缺少长文本列")
                    .contains("mysql".equals(dialect) ? "LONGTEXT" : "TEXT");
            assertThat(content).as(dialect + " 脚本缺少版本记录").contains("_schema_version")
                    .contains("VALUES (9");
        }
    }

    @Test
    void shouldCoverTheQuotaBindingColumnsAndIndexesInBothDialects() {
        for (String dialect : DIALECTS) {
            String content = read(dialect, QUOTA_BINDING_SCRIPT);
            assertThat(content).as(dialect + " 脚本缺少运行行配额关联列").contains("_run")
                    .contains("quota_reservation_id").contains("quota_bind_state");
            assertThat(content).as(dialect + " 脚本缺少运行行配额关联唯一索引").contains("_run_quota_res_idx");
            assertThat(content).as(dialect + " 脚本缺少配额租约临时标记与过期列").contains("_quota_lease")
                    .contains("temporary").contains("expires_at");
            assertThat(content).as(dialect + " 脚本缺少过期扫描索引").contains("_quota_lease_expiry_idx");
            assertThat(content).as(dialect + " 脚本缺少版本记录").contains("_schema_version")
                    .contains("VALUES (10");
        }
    }

    @Test
    void shouldCoverThePendingBindingRecoveryIndexInBothDialects() {
        for (String dialect : DIALECTS) {
            String content = read(dialect, QUOTA_RECOVERY_SCRIPT);
            assertThat(content).as(dialect + " 脚本缺少待补绑扫描索引").contains("_run")
                    .contains("_run_quota_bind_idx").contains("quota_bind_state").contains("created_at");
            assertThat(content).as(dialect + " 脚本缺少版本记录").contains("_schema_version")
                    .contains("VALUES (11");
        }
    }

    @Test
    void shouldCoverTheTerminalSettlementIndexInBothDialects() {
        for (String dialect : DIALECTS) {
            String content = read(dialect, QUOTA_SETTLEMENT_SCRIPT);
            assertThat(content).as(dialect + " 脚本缺少待补结扫描索引").contains("_quota_lease")
                    .contains("_quota_lease_settle_idx").contains("is_temporary").contains("created_at")
                    .contains("reservation_id");
            assertThat(content).as(dialect + " 脚本缺少版本记录").contains("_schema_version")
                    .contains("VALUES (12");
        }
    }

    /**
     * 从类路径读取某个方言的脚本。
     *
     * @param dialect 方言目录
     * @param script  脚本文件名
     * @return 脚本原文
     */
    private static String read(String dialect, String script) {
        String resource = RESOURCE_ROOT + dialect + "/" + script;
        try (InputStream stream = Phase2SchemaScriptTest.class.getClassLoader().getResourceAsStream(resource)) {
            assertThat(stream).as("类路径上找不到 " + resource).isNotNull();
            return new String(stream.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException exception) {
            throw new IllegalStateException("读取脚本失败：" + resource, exception);
        }
    }
}

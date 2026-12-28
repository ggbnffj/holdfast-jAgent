package io.github.ggbnffj.holdfast.store.jdbc.internal;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Map;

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

    /** 已发布 MySQL 迁移脚本的冻结摘要，防止修改已发布的 V1 到 V12。 */
    private static final Map<String, String> MYSQL_DIGESTS = Map.ofEntries(
            Map.entry("V1__init.sql", "5b51707a3d520daa7d7d3d095429869d6de8670b9331bb54a002a5c788995e18"),
            Map.entry("V2__progress.sql", "10198f96bbf2fdfb055cb150eef879289ca48035d819f8d5ed5325a9da4bf22d"),
            Map.entry("V3__phase2_schema.sql", "9263bcb86a9e83bf59ee20647915e63269d830cbabd07a9f7f4a93fb9a2df01f"),
            Map.entry("V4__run_signal.sql", "8cc2714a580c5c403096ddb33f6f0cd32a94645d7a44a3e5c4b7818bb819ca4a"),
            Map.entry("V5__approval_policy.sql", "1413e8011c0a50f7b8faa38ab8addff3f87cc1163154279f18941a3ec037c87e"),
            Map.entry("V6__reconciliation.sql", "ce9893834d31f8922d7886bb6ea1bb379efbc501e4fe4dfec4e4a36250becbe9"),
            Map.entry("V7__run_attempt_output.sql", "f664ea9fdd9be3d230fada3dd47579a56ce16649067f40931439e212827b6595"),
            Map.entry("V8__quota_lease_and_telemetry.sql",
                    "011cfc3a13b07a36379f60c0a62af75ffa679d525c25764fa1f6817a73c5d8d0"),
            Map.entry("V9__replay_report.sql", "275023a2b9370fb49547a0865f4d0f414504a3aa134c467729e8f6b8ed302c35"),
            Map.entry("V10__quota_binding.sql", "2c4892235dea02fd8595567a8ca27e4f2545cc4815084473fe42f4d2e7bc5c6e"),
            Map.entry("V11__quota_binding_recovery.sql",
                    "f918c95127186f59133dbd1e437006303f88c1c69260c8f760befefaa7d9e43d"),
            Map.entry("V12__quota_settlement_recovery.sql",
                    "64b3f6762e1cdf540afc0ddb11772d5b44fccdf8126e28d90d48770e39d97bef"));

    /** 已发布 PostgreSQL 迁移脚本的冻结摘要，防止修改已发布的 V1 到 V12。 */
    private static final Map<String, String> POSTGRESQL_DIGESTS = Map.ofEntries(
            Map.entry("V1__init.sql", "f72e52fec2a1a1d8e253e636f6643278e875d5ac16f1fe8045ca06548248d6cf"),
            Map.entry("V2__progress.sql", "fa4f398d5b683de2ddf06143664c337fdd2979dd053836e27ab21d0b70d20c2b"),
            Map.entry("V3__phase2_schema.sql", "752985a6c68b2aeb81277eff2e74b110f0d74440585662214cd57d3eca6bc317"),
            Map.entry("V4__run_signal.sql", "0fe333c779a06a332a0934bb1c81b1320408cfcadbaa079d032276c9005309be"),
            Map.entry("V5__approval_policy.sql", "858218c4620854c9db13e8cb618f77ef709eceda656cffc574771daa5f68c210"),
            Map.entry("V6__reconciliation.sql", "6483ae122558a202bf6c40c37c34d0ae5d3b04941692954ee2015aad4af30bea"),
            Map.entry("V7__run_attempt_output.sql", "6a972df667084565906b7e6c47bc4bb0a17a45bc418e957caaee5b8ed8187757"),
            Map.entry("V8__quota_lease_and_telemetry.sql",
                    "3c68ab1365a9b87968aa8478583ff66b1e66dc654c359bfa6be14762aed0a534"),
            Map.entry("V9__replay_report.sql", "7c83c053a27850d902d9e7b60c6615af74b1bc306cb428e642c171b96b649ac4"),
            Map.entry("V10__quota_binding.sql", "86e5832769bf4868481f1d2e075c16ccd8974aeb94d42a3700c3f8e12549475c"),
            Map.entry("V11__quota_binding_recovery.sql",
                    "55987b2d267b15a03c809e9852e8502bb3c13f36820465a3b145c82439e45641"),
            Map.entry("V12__quota_settlement_recovery.sql",
                    "7b2331ceae950289a184f179552ee5be8c427ef986ca86ad9dccf5d705ee320e"));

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

    @Test
    void shouldKeepPublishedMigrationScriptsUnchanged() {
        assertPublishedScriptsUnchanged("mysql", MYSQL_DIGESTS);
        assertPublishedScriptsUnchanged("postgresql", POSTGRESQL_DIGESTS);
    }

    /**
     * 核对某个方言已发布脚本的摘要与冻结值一致。
     *
     * @param dialect 方言目录
     * @param digests 脚本名到冻结 SHA-256 的映射
     */
    private static void assertPublishedScriptsUnchanged(String dialect, Map<String, String> digests) {
        for (Map.Entry<String, String> entry : digests.entrySet()) {
            assertThat(sha256(read(dialect, entry.getKey())))
                    .as(dialect + " 已发布脚本被改写：" + entry.getKey())
                    .isEqualTo(entry.getValue());
        }
    }

    /**
     * 计算文本的 SHA-256 十六进制摘要。
     *
     * @param text 文本
     * @return 小写十六进制摘要
     */
    private static String sha256(String text) {
        try {
            return HexFormat.of().formatHex(
                    MessageDigest.getInstance("SHA-256").digest(text.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException exception) {
            throw new IllegalStateException("当前 JDK 不支持 SHA-256", exception);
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

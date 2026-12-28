-- holdfast 1.0 模式升级到 12：终态补结的已绑定未结算凭据扫描索引。
-- 终态对账按非临时凭据的创建时刻与凭据分页扫描，新增覆盖该筛选与排序的索引。
-- 不修改已发布的 V1 到 V11 脚本。MySQL 8 不支持 ADD KEY IF NOT EXISTS，先查信息模式再动态执行。
-- 幂等：先查索引是否存在再决定是否执行，中断后在任意位置重跑都只补缺失的部分；
-- 改索引的语句（包括它的预处理语句名）都带着 quota_lease 字样，改版本表的语句带着 schema_version 字样，
-- 便于中断模拟按语句特征把整块跳过。

SET @holdfast_q12_lease_idx := (
    SELECT COUNT(*) FROM information_schema.STATISTICS
    WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = '${prefix}_quota_lease'
        AND INDEX_NAME = '${prefix}_quota_lease_settle_idx'
);
SET @holdfast_q12_lease_idx_sql := IF(@holdfast_q12_lease_idx = 0,
    'ALTER TABLE ${prefix}_quota_lease ADD KEY ${prefix}_quota_lease_settle_idx (is_temporary, created_at, reservation_id)',
    'SELECT 1');
PREPARE holdfast_q12_quota_lease_settle_idx_stmt FROM @holdfast_q12_lease_idx_sql;
EXECUTE holdfast_q12_quota_lease_settle_idx_stmt;
DEALLOCATE PREPARE holdfast_q12_quota_lease_settle_idx_stmt;

INSERT INTO ${prefix}_schema_version (version, applied_at) VALUES (12, CURRENT_TIMESTAMP(6))
ON DUPLICATE KEY UPDATE version = version;

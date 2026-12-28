-- holdfast 1.0 模式升级到 11：按等待绑定态扫描待补绑运行的索引。
-- 恢复巡检按 quota_bind_state 分页取等待绑定的运行，新增覆盖该筛选与排序的索引。
-- 不修改已发布的 V1 到 V10 脚本。MySQL 8 不支持 ADD KEY IF NOT EXISTS，先查信息模式再动态执行。
-- 幂等：先查索引是否存在再决定是否执行，中断后在任意位置重跑都只补缺失的部分；
-- 改索引的语句（包括它的预处理语句名）都带着 quota_bind_idx 字样，改版本表的语句带着 schema_version 字样，
-- 便于中断模拟按语句特征把整块跳过。

SET @holdfast_q11_run_idx := (
    SELECT COUNT(*) FROM information_schema.STATISTICS
    WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = '${prefix}_run'
        AND INDEX_NAME = '${prefix}_run_quota_bind_idx'
);
SET @holdfast_q11_run_idx_sql := IF(@holdfast_q11_run_idx = 0,
    'ALTER TABLE ${prefix}_run ADD KEY ${prefix}_run_quota_bind_idx (quota_bind_state, created_at, id)',
    'SELECT 1');
PREPARE holdfast_q11_run_quota_bind_idx_stmt FROM @holdfast_q11_run_idx_sql;
EXECUTE holdfast_q11_run_quota_bind_idx_stmt;
DEALLOCATE PREPARE holdfast_q11_run_quota_bind_idx_stmt;

INSERT INTO ${prefix}_schema_version (version, applied_at) VALUES (11, CURRENT_TIMESTAMP(6))
ON DUPLICATE KEY UPDATE version = version;

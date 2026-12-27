-- holdfast 1.0 模式升级到 10：配额预占与运行的持久关联、临时凭据过期。
-- 运行行新增受理时的临时预占凭据（唯一、可空）与配额绑定态（NONE、PENDING、BOUND），不新增运行状态；
-- 配额租约新增临时标记与到期时刻，绑定后转为非临时并清掉到期时刻。
-- 不修改已发布的 V1 到 V9 脚本。MySQL 8 不支持 ADD COLUMN IF NOT EXISTS，先查信息模式再动态执行。
-- 幂等：每一块先查信息模式再决定是否执行，中断后在任意位置重跑都只补缺失的部分；
-- 每块用自己命名的会话变量与预处理语句，块与块之间不会互相重放对方的语句。
-- 改配额租约表的语句（包括它的预处理语句名）都带着 quota_lease 字样，改版本表的语句带着 schema_version 字样，
-- 便于中断模拟按语句特征把整块跳过。

SET @holdfast_q10_run_res := (
    SELECT COUNT(*) FROM information_schema.COLUMNS
    WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = '${prefix}_run' AND COLUMN_NAME = 'quota_reservation_id'
);
SET @holdfast_q10_run_res_sql := IF(@holdfast_q10_run_res = 0,
    'ALTER TABLE ${prefix}_run ADD COLUMN quota_reservation_id VARCHAR(128) NULL',
    'SELECT 1');
PREPARE holdfast_q10_run_res_stmt FROM @holdfast_q10_run_res_sql;
EXECUTE holdfast_q10_run_res_stmt;
DEALLOCATE PREPARE holdfast_q10_run_res_stmt;

SET @holdfast_q10_run_state := (
    SELECT COUNT(*) FROM information_schema.COLUMNS
    WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = '${prefix}_run' AND COLUMN_NAME = 'quota_bind_state'
);
SET @holdfast_q10_run_state_sql := IF(@holdfast_q10_run_state = 0,
    'ALTER TABLE ${prefix}_run ADD COLUMN quota_bind_state VARCHAR(16) NOT NULL DEFAULT ''NONE''',
    'SELECT 1');
PREPARE holdfast_q10_run_state_stmt FROM @holdfast_q10_run_state_sql;
EXECUTE holdfast_q10_run_state_stmt;
DEALLOCATE PREPARE holdfast_q10_run_state_stmt;

SET @holdfast_q10_run_idx := (
    SELECT COUNT(*) FROM information_schema.STATISTICS
    WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = '${prefix}_run'
        AND INDEX_NAME = '${prefix}_run_quota_res_idx'
);
SET @holdfast_q10_run_idx_sql := IF(@holdfast_q10_run_idx = 0,
    'ALTER TABLE ${prefix}_run ADD UNIQUE KEY ${prefix}_run_quota_res_idx (quota_reservation_id)',
    'SELECT 1');
PREPARE holdfast_q10_run_idx_stmt FROM @holdfast_q10_run_idx_sql;
EXECUTE holdfast_q10_run_idx_stmt;
DEALLOCATE PREPARE holdfast_q10_run_idx_stmt;

SET @holdfast_q10_lease_temp := (
    SELECT COUNT(*) FROM information_schema.COLUMNS
    WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = '${prefix}_quota_lease' AND COLUMN_NAME = 'is_temporary'
);
SET @holdfast_q10_lease_temp_sql := IF(@holdfast_q10_lease_temp = 0,
    'ALTER TABLE ${prefix}_quota_lease ADD COLUMN is_temporary BOOLEAN NOT NULL DEFAULT TRUE',
    'SELECT 1');
PREPARE holdfast_q10_quota_lease_temp_stmt FROM @holdfast_q10_lease_temp_sql;
EXECUTE holdfast_q10_quota_lease_temp_stmt;
DEALLOCATE PREPARE holdfast_q10_quota_lease_temp_stmt;

SET @holdfast_q10_lease_exp := (
    SELECT COUNT(*) FROM information_schema.COLUMNS
    WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = '${prefix}_quota_lease' AND COLUMN_NAME = 'expires_at'
);
SET @holdfast_q10_lease_exp_sql := IF(@holdfast_q10_lease_exp = 0,
    'ALTER TABLE ${prefix}_quota_lease ADD COLUMN expires_at DATETIME(6) NULL',
    'SELECT 1');
PREPARE holdfast_q10_quota_lease_exp_stmt FROM @holdfast_q10_lease_exp_sql;
EXECUTE holdfast_q10_quota_lease_exp_stmt;
DEALLOCATE PREPARE holdfast_q10_quota_lease_exp_stmt;

SET @holdfast_q10_lease_idx := (
    SELECT COUNT(*) FROM information_schema.STATISTICS
    WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = '${prefix}_quota_lease'
        AND INDEX_NAME = '${prefix}_quota_lease_expiry_idx'
);
SET @holdfast_q10_lease_idx_sql := IF(@holdfast_q10_lease_idx = 0,
    'ALTER TABLE ${prefix}_quota_lease ADD KEY ${prefix}_quota_lease_expiry_idx (is_temporary, expires_at)',
    'SELECT 1');
PREPARE holdfast_q10_quota_lease_idx_stmt FROM @holdfast_q10_lease_idx_sql;
EXECUTE holdfast_q10_quota_lease_idx_stmt;
DEALLOCATE PREPARE holdfast_q10_quota_lease_idx_stmt;

INSERT INTO ${prefix}_schema_version (version, applied_at) VALUES (10, CURRENT_TIMESTAMP(6))
ON DUPLICATE KEY UPDATE version = version;

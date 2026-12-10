-- holdfast 二期模式升级到 5：审批补齐风险等级与决定理由。
-- 风险等级供审批策略判断谁可以批准；决定理由供唤醒时补写审批决定条目。
-- MySQL 8 不支持 ADD COLUMN IF NOT EXISTS，先查信息模式再动态执行，重复执行不报错。

SET @holdfast_approval_column := (
    SELECT COUNT(*) FROM information_schema.COLUMNS
    WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = '${prefix}_approval' AND COLUMN_NAME = 'risk_level'
);
SET @holdfast_approval_sql := IF(@holdfast_approval_column = 0,
    'ALTER TABLE ${prefix}_approval ADD COLUMN risk_level VARCHAR(16) NOT NULL DEFAULT ''READ_ONLY'' AFTER suggestion',
    'SELECT 1');
PREPARE holdfast_approval_statement FROM @holdfast_approval_sql;
EXECUTE holdfast_approval_statement;
DEALLOCATE PREPARE holdfast_approval_statement;

SET @holdfast_approval_column := (
    SELECT COUNT(*) FROM information_schema.COLUMNS
    WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = '${prefix}_approval' AND COLUMN_NAME = 'decision_reason'
);
SET @holdfast_approval_sql := IF(@holdfast_approval_column = 0,
    'ALTER TABLE ${prefix}_approval ADD COLUMN decision_reason MEDIUMTEXT NULL AFTER decided_at',
    'SELECT 1');
PREPARE holdfast_approval_statement FROM @holdfast_approval_sql;
EXECUTE holdfast_approval_statement;
DEALLOCATE PREPARE holdfast_approval_statement;

INSERT INTO ${prefix}_schema_version (version, applied_at) VALUES (5, CURRENT_TIMESTAMP(6))
ON DUPLICATE KEY UPDATE version = version;

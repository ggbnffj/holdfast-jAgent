-- holdfast 二期模式升级到 7：运行尝试补齐内联模型输出与截断标记。
-- 输出按单条上限截断后内联存储；工具结果仍以条目截断版为准，全文留给大对象端口。
-- MySQL 8 不支持 ADD COLUMN IF NOT EXISTS，先查信息模式再动态执行，重复执行不报错。

SET @holdfast_attempt_column := (
    SELECT COUNT(*) FROM information_schema.COLUMNS
    WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = '${prefix}_run_attempt' AND COLUMN_NAME = 'output'
);
SET @holdfast_attempt_sql := IF(@holdfast_attempt_column = 0,
    'ALTER TABLE ${prefix}_run_attempt ADD COLUMN output MEDIUMTEXT NULL AFTER result_ref',
    'SELECT 1');
PREPARE holdfast_attempt_statement FROM @holdfast_attempt_sql;
EXECUTE holdfast_attempt_statement;
DEALLOCATE PREPARE holdfast_attempt_statement;

SET @holdfast_attempt_column := (
    SELECT COUNT(*) FROM information_schema.COLUMNS
    WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = '${prefix}_run_attempt' AND COLUMN_NAME = 'output_truncated'
);
SET @holdfast_attempt_sql := IF(@holdfast_attempt_column = 0,
    'ALTER TABLE ${prefix}_run_attempt ADD COLUMN output_truncated TINYINT(1) NOT NULL DEFAULT 0 AFTER output',
    'SELECT 1');
PREPARE holdfast_attempt_statement FROM @holdfast_attempt_sql;
EXECUTE holdfast_attempt_statement;
DEALLOCATE PREPARE holdfast_attempt_statement;

INSERT INTO ${prefix}_schema_version (version, applied_at) VALUES (7, CURRENT_TIMESTAMP(6))
ON DUPLICATE KEY UPDATE version = version;

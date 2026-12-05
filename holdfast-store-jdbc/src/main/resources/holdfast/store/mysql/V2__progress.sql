-- holdfast 一期模式升级到 2：运行行增加生成中的文本。
-- MySQL 8 不支持 ADD COLUMN IF NOT EXISTS，先查信息模式再动态执行，重复执行不报错。

SET @holdfast_progress_column := (
    SELECT COUNT(*) FROM information_schema.COLUMNS
    WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = '${prefix}_run' AND COLUMN_NAME = 'progress_text'
);
SET @holdfast_progress_sql := IF(@holdfast_progress_column = 0,
    'ALTER TABLE ${prefix}_run ADD COLUMN progress_text MEDIUMTEXT NULL',
    'SELECT 1');
PREPARE holdfast_progress_statement FROM @holdfast_progress_sql;
EXECUTE holdfast_progress_statement;
DEALLOCATE PREPARE holdfast_progress_statement;

INSERT INTO ${prefix}_schema_version (version, applied_at) VALUES (2, CURRENT_TIMESTAMP(6))
ON DUPLICATE KEY UPDATE version = version;

-- holdfast 二期模式升级到 3：任务、等待、审批、运行尝试、配额与大对象。
-- 运行行增加任务与续跑定位；条目增加可空的节点标识；等待、审批与尝试都按运行归档。
-- 条目内容与参数仍用文本列存 JSON，不使用数据库的 JSON 类型。
-- MySQL 8 不支持 ADD COLUMN IF NOT EXISTS，先查信息模式再动态执行，重复执行不报错。

SET @holdfast_phase2_column := (
    SELECT COUNT(*) FROM information_schema.COLUMNS
    WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = '${prefix}_run' AND COLUMN_NAME = 'task_id'
);
SET @holdfast_phase2_sql := IF(@holdfast_phase2_column = 0,
    'ALTER TABLE ${prefix}_run ADD COLUMN task_id BIGINT NULL',
    'SELECT 1');
PREPARE holdfast_phase2_statement FROM @holdfast_phase2_sql;
EXECUTE holdfast_phase2_statement;
DEALLOCATE PREPARE holdfast_phase2_statement;

SET @holdfast_phase2_column := (
    SELECT COUNT(*) FROM information_schema.COLUMNS
    WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = '${prefix}_run' AND COLUMN_NAME = 'scope_ref'
);
SET @holdfast_phase2_sql := IF(@holdfast_phase2_column = 0,
    'ALTER TABLE ${prefix}_run ADD COLUMN scope_ref VARCHAR(128) NULL',
    'SELECT 1');
PREPARE holdfast_phase2_statement FROM @holdfast_phase2_sql;
EXECUTE holdfast_phase2_statement;
DEALLOCATE PREPARE holdfast_phase2_statement;

SET @holdfast_phase2_column := (
    SELECT COUNT(*) FROM information_schema.COLUMNS
    WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = '${prefix}_run' AND COLUMN_NAME = 'resume_from_run_id'
);
SET @holdfast_phase2_sql := IF(@holdfast_phase2_column = 0,
    'ALTER TABLE ${prefix}_run ADD COLUMN resume_from_run_id BIGINT NULL',
    'SELECT 1');
PREPARE holdfast_phase2_statement FROM @holdfast_phase2_sql;
EXECUTE holdfast_phase2_statement;
DEALLOCATE PREPARE holdfast_phase2_statement;

SET @holdfast_phase2_column := (
    SELECT COUNT(*) FROM information_schema.COLUMNS
    WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = '${prefix}_run' AND COLUMN_NAME = 'resume_seq'
);
SET @holdfast_phase2_sql := IF(@holdfast_phase2_column = 0,
    'ALTER TABLE ${prefix}_run ADD COLUMN resume_seq BIGINT NULL',
    'SELECT 1');
PREPARE holdfast_phase2_statement FROM @holdfast_phase2_sql;
EXECUTE holdfast_phase2_statement;
DEALLOCATE PREPARE holdfast_phase2_statement;

SET @holdfast_phase2_column := (
    SELECT COUNT(*) FROM information_schema.COLUMNS
    WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = '${prefix}_entry' AND COLUMN_NAME = 'node_id'
);
SET @holdfast_phase2_sql := IF(@holdfast_phase2_column = 0,
    'ALTER TABLE ${prefix}_entry ADD COLUMN node_id VARCHAR(128) NULL',
    'SELECT 1');
PREPARE holdfast_phase2_statement FROM @holdfast_phase2_sql;
EXECUTE holdfast_phase2_statement;
DEALLOCATE PREPARE holdfast_phase2_statement;

SET @holdfast_phase2_index := (
    SELECT COUNT(*) FROM information_schema.STATISTICS
    WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = '${prefix}_entry'
        AND INDEX_NAME = '${prefix}_entry_node_idx'
);
SET @holdfast_phase2_sql := IF(@holdfast_phase2_index = 0,
    'ALTER TABLE ${prefix}_entry ADD KEY ${prefix}_entry_node_idx (run_id, node_id)',
    'SELECT 1');
PREPARE holdfast_phase2_statement FROM @holdfast_phase2_sql;
EXECUTE holdfast_phase2_statement;
DEALLOCATE PREPARE holdfast_phase2_statement;

CREATE TABLE IF NOT EXISTS ${prefix}_task (
    task_id BIGINT NOT NULL AUTO_INCREMENT,
    session_id BIGINT NOT NULL,
    agent_key VARCHAR(128) NOT NULL,
    caller_ref VARCHAR(128) NOT NULL,
    scope_ref VARCHAR(128) NULL,
    goal MEDIUMTEXT NOT NULL,
    acceptance MEDIUMTEXT NOT NULL,
    created_at DATETIME(6) NOT NULL,
    closed_at DATETIME(6) NULL,
    PRIMARY KEY (task_id),
    UNIQUE KEY ${prefix}_task_session_uk (session_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS ${prefix}_run_wait (
    run_id BIGINT NOT NULL,
    signal_keys MEDIUMTEXT NOT NULL,
    deadline DATETIME(6) NULL,
    checkpoint MEDIUMTEXT NULL,
    reason VARCHAR(32) NOT NULL,
    status VARCHAR(32) NOT NULL,
    created_at DATETIME(6) NOT NULL,
    closed_at DATETIME(6) NULL,
    PRIMARY KEY (run_id),
    KEY ${prefix}_run_wait_due_idx (status, deadline)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS ${prefix}_approval (
    id BIGINT NOT NULL AUTO_INCREMENT,
    run_id BIGINT NOT NULL,
    call_id VARCHAR(128) NOT NULL,
    tool_name VARCHAR(128) NOT NULL,
    parameters MEDIUMTEXT NOT NULL,
    suggestion MEDIUMTEXT NULL,
    status VARCHAR(32) NOT NULL,
    approver_ref VARCHAR(128) NULL,
    decided_at DATETIME(6) NULL,
    deadline DATETIME(6) NULL,
    scope_ref VARCHAR(128) NULL,
    created_at DATETIME(6) NOT NULL,
    PRIMARY KEY (id),
    UNIQUE KEY ${prefix}_approval_call_uk (run_id, call_id),
    KEY ${prefix}_approval_scope_idx (scope_ref, status, created_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS ${prefix}_run_attempt (
    id BIGINT NOT NULL AUTO_INCREMENT,
    run_id BIGINT NOT NULL,
    attempt_no INT NOT NULL,
    model VARCHAR(128) NOT NULL,
    error_category VARCHAR(64) NULL,
    token_in INT NOT NULL DEFAULT 0,
    token_out INT NOT NULL DEFAULT 0,
    config_hash VARCHAR(64) NOT NULL,
    skill_hash VARCHAR(64) NULL,
    started_at DATETIME(6) NOT NULL,
    finished_at DATETIME(6) NULL,
    result_ref VARCHAR(512) NULL,
    PRIMARY KEY (id),
    UNIQUE KEY ${prefix}_attempt_no_uk (run_id, attempt_no),
    KEY ${prefix}_attempt_started_idx (started_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS ${prefix}_quota_usage (
    id BIGINT NOT NULL AUTO_INCREMENT,
    scope_ref VARCHAR(128) NOT NULL,
    caller_ref VARCHAR(128) NOT NULL,
    period_start DATETIME(6) NOT NULL,
    runs INT NOT NULL DEFAULT 0,
    tokens BIGINT NOT NULL DEFAULT 0,
    updated_at DATETIME(6) NOT NULL,
    PRIMARY KEY (id),
    UNIQUE KEY ${prefix}_quota_period_uk (scope_ref, period_start),
    KEY ${prefix}_quota_caller_idx (caller_ref, period_start)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS ${prefix}_blob (
    sha256 CHAR(64) NOT NULL,
    content_type VARCHAR(128) NOT NULL,
    size_bytes BIGINT NOT NULL,
    content MEDIUMTEXT NULL,
    storage_ref VARCHAR(512) NULL,
    created_at DATETIME(6) NOT NULL,
    PRIMARY KEY (sha256)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

INSERT INTO ${prefix}_schema_version (version, applied_at) VALUES (3, CURRENT_TIMESTAMP(6))
ON DUPLICATE KEY UPDATE version = version;

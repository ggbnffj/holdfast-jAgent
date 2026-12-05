-- holdfast 一期建表脚本（MySQL 8）。
-- 表前缀由模式管理器替换，默认 agent。
-- 条目内容与配置快照用文本列存 JSON，不使用数据库的 JSON 类型。

CREATE TABLE IF NOT EXISTS ${prefix}_schema_version (
    version INT NOT NULL,
    applied_at DATETIME(6) NOT NULL,
    PRIMARY KEY (version)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS ${prefix}_session (
    id BIGINT NOT NULL AUTO_INCREMENT,
    agent_key VARCHAR(128) NOT NULL,
    owner_ref VARCHAR(128) NOT NULL,
    active_run_id BIGINT NULL,
    owner_token VARCHAR(64) NULL,
    lease_until DATETIME(6) NULL,
    created_at DATETIME(6) NOT NULL,
    PRIMARY KEY (id),
    KEY ${prefix}_session_lease_idx (lease_until)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS ${prefix}_run (
    id BIGINT NOT NULL AUTO_INCREMENT,
    session_id BIGINT NOT NULL,
    status VARCHAR(32) NOT NULL,
    mode VARCHAR(32) NULL,
    caller_ref VARCHAR(128) NOT NULL,
    request_id VARCHAR(128) NULL,
    request_hash VARCHAR(64) NULL,
    config_hash VARCHAR(64) NOT NULL,
    input_text MEDIUMTEXT NOT NULL,
    finish_cause VARCHAR(32) NULL,
    turn_count INT NOT NULL DEFAULT 0,
    token_in INT NOT NULL DEFAULT 0,
    token_out INT NOT NULL DEFAULT 0,
    interruptions INT NOT NULL DEFAULT 0,
    cancel_requested_at DATETIME(6) NULL,
    wake_at DATETIME(6) NULL,
    created_at DATETIME(6) NOT NULL,
    finished_at DATETIME(6) NULL,
    PRIMARY KEY (id),
    UNIQUE KEY ${prefix}_run_idempotency_uk (caller_ref, request_id),
    KEY ${prefix}_run_queue_idx (status, created_at),
    KEY ${prefix}_run_wake_idx (wake_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS ${prefix}_entry (
    id BIGINT NOT NULL AUTO_INCREMENT,
    session_id BIGINT NOT NULL,
    run_id BIGINT NOT NULL,
    seq BIGINT NOT NULL,
    turn_no INT NOT NULL,
    schema_version INT NOT NULL,
    type VARCHAR(32) NOT NULL,
    payload MEDIUMTEXT NOT NULL,
    call_id VARCHAR(128) NULL,
    created_at DATETIME(6) NOT NULL,
    PRIMARY KEY (id),
    UNIQUE KEY ${prefix}_entry_seq_uk (session_id, seq)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS ${prefix}_run_input (
    id BIGINT NOT NULL AUTO_INCREMENT,
    run_id BIGINT NOT NULL,
    payload MEDIUMTEXT NOT NULL,
    consumed_at DATETIME(6) NULL,
    consumed_seq BIGINT NULL,
    created_at DATETIME(6) NOT NULL,
    PRIMARY KEY (id),
    KEY ${prefix}_run_input_idx (run_id, consumed_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS ${prefix}_tool_call (
    id BIGINT NOT NULL AUTO_INCREMENT,
    run_id BIGINT NOT NULL,
    call_id VARCHAR(128) NOT NULL,
    tool_name VARCHAR(128) NOT NULL,
    risk_level VARCHAR(32) NOT NULL,
    replay_safe BOOLEAN NOT NULL,
    status VARCHAR(32) NOT NULL,
    idempotency_key VARCHAR(200) NOT NULL,
    duration_ms INT NOT NULL DEFAULT 0,
    PRIMARY KEY (id),
    UNIQUE KEY ${prefix}_tool_call_key_uk (idempotency_key),
    KEY ${prefix}_tool_call_run_idx (run_id, status)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- config_hash 存 SHA-256 的十六进制文本（64 位）；设计 12.1 的 bigint 与内容哈希不一致，以内容哈希为准。
CREATE TABLE IF NOT EXISTS ${prefix}_config_version (
    config_hash VARCHAR(64) NOT NULL,
    agent_key VARCHAR(128) NOT NULL,
    snapshot MEDIUMTEXT NOT NULL,
    created_at DATETIME(6) NOT NULL,
    PRIMARY KEY (config_hash)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

INSERT INTO ${prefix}_schema_version (version, applied_at) VALUES (1, CURRENT_TIMESTAMP(6))
ON DUPLICATE KEY UPDATE version = version;

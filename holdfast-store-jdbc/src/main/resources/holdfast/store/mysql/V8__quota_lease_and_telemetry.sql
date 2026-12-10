-- holdfast 二期模式升级到 8：配额预占凭据与可选遥测 sink。
-- 配额凭据按运行标识唯一，结算或释放即删除，未结算的凭据数就是并发占用。
-- 遥测表只存元数据，不含条目正文、工具参数或模型输出。

CREATE TABLE IF NOT EXISTS ${prefix}_quota_lease (
    reservation_id VARCHAR(128) NOT NULL,
    scope_ref VARCHAR(128) NOT NULL,
    caller_ref VARCHAR(128) NOT NULL,
    period_start DATETIME(6) NOT NULL,
    reserved_tokens BIGINT NOT NULL,
    created_at DATETIME(6) NOT NULL,
    PRIMARY KEY (reservation_id),
    KEY ${prefix}_quota_lease_scope_idx (scope_ref, period_start),
    KEY ${prefix}_quota_lease_created_idx (created_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS ${prefix}_telemetry (
    id BIGINT NOT NULL AUTO_INCREMENT,
    run_id VARCHAR(128) NULL,
    kind VARCHAR(64) NOT NULL,
    trace_id VARCHAR(64) NULL,
    span_id VARCHAR(64) NULL,
    attempt_no INT NOT NULL DEFAULT 0,
    status VARCHAR(64) NULL,
    cause VARCHAR(64) NULL,
    channel VARCHAR(128) NULL,
    tool_name VARCHAR(128) NULL,
    duration_ms BIGINT NOT NULL DEFAULT 0,
    input_tokens INT NOT NULL DEFAULT 0,
    output_tokens INT NOT NULL DEFAULT 0,
    occurred_at DATETIME(6) NOT NULL,
    PRIMARY KEY (id),
    KEY ${prefix}_telemetry_run_idx (run_id, occurred_at),
    KEY ${prefix}_telemetry_occurred_idx (occurred_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

INSERT INTO ${prefix}_schema_version (version, applied_at) VALUES (8, CURRENT_TIMESTAMP(6))
ON DUPLICATE KEY UPDATE version = version;

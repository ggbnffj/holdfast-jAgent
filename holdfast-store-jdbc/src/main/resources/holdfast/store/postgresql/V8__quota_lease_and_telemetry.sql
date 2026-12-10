-- holdfast 二期模式升级到 8：配额预占凭据与可选遥测 sink。
-- 配额凭据按运行标识唯一，结算或释放即删除，未结算的凭据数就是并发占用。
-- 遥测表只存元数据，不含条目正文、工具参数或模型输出。

CREATE TABLE IF NOT EXISTS ${prefix}_quota_lease (
    reservation_id VARCHAR(128) NOT NULL,
    scope_ref VARCHAR(128) NOT NULL,
    caller_ref VARCHAR(128) NOT NULL,
    period_start TIMESTAMP NOT NULL,
    reserved_tokens BIGINT NOT NULL,
    created_at TIMESTAMP NOT NULL,
    PRIMARY KEY (reservation_id)
);

CREATE INDEX IF NOT EXISTS ${prefix}_quota_lease_scope_idx
    ON ${prefix}_quota_lease (scope_ref, period_start);
CREATE INDEX IF NOT EXISTS ${prefix}_quota_lease_created_idx
    ON ${prefix}_quota_lease (created_at);

CREATE TABLE IF NOT EXISTS ${prefix}_telemetry (
    id BIGSERIAL NOT NULL,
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
    occurred_at TIMESTAMP NOT NULL,
    PRIMARY KEY (id)
);

CREATE INDEX IF NOT EXISTS ${prefix}_telemetry_run_idx
    ON ${prefix}_telemetry (run_id, occurred_at);
CREATE INDEX IF NOT EXISTS ${prefix}_telemetry_occurred_idx
    ON ${prefix}_telemetry (occurred_at);

INSERT INTO ${prefix}_schema_version (version, applied_at) VALUES (8, LOCALTIMESTAMP)
ON CONFLICT (version) DO NOTHING;

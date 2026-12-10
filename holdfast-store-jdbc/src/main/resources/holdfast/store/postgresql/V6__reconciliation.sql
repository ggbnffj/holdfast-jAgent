-- holdfast 二期模式升级到 6：对账裁决表。
-- 一行对应一次结果未知的写调用与人工裁决；原运行与调用标识组合唯一，只允许写入一次。
-- 原运行的台账行保持派发中不改写，后继运行按这条记录把人工结论注入自己的条目流。

CREATE TABLE IF NOT EXISTS ${prefix}_reconciliation (
    id BIGSERIAL PRIMARY KEY,
    run_id BIGINT NOT NULL,
    call_id VARCHAR(128) NOT NULL,
    tool_name VARCHAR(128) NOT NULL,
    parameters TEXT NOT NULL,
    idempotency_key VARCHAR(256) NOT NULL,
    decision VARCHAR(32) NOT NULL,
    decided_by VARCHAR(128) NOT NULL,
    decision_reason TEXT NULL,
    scope_ref VARCHAR(128) NULL,
    decided_at TIMESTAMP(6) NOT NULL,
    CONSTRAINT ${prefix}_reconciliation_call_uk UNIQUE (run_id, call_id)
);

CREATE INDEX IF NOT EXISTS ${prefix}_reconciliation_scope_idx
    ON ${prefix}_reconciliation (scope_ref, decision, decided_at);

INSERT INTO ${prefix}_schema_version (version, applied_at) VALUES (6, LOCALTIMESTAMP)
ON CONFLICT (version) DO NOTHING;

-- holdfast 二期模式升级到 6：对账裁决表。
-- 一行对应一次结果未知的写调用与人工裁决；原运行与调用标识组合唯一，只允许写入一次。
-- 原运行的台账行保持派发中不改写，后继运行按这条记录把人工结论注入自己的条目流。

CREATE TABLE IF NOT EXISTS ${prefix}_reconciliation (
    id BIGINT NOT NULL AUTO_INCREMENT,
    run_id BIGINT NOT NULL,
    call_id VARCHAR(128) NOT NULL,
    tool_name VARCHAR(128) NOT NULL,
    parameters MEDIUMTEXT NOT NULL,
    idempotency_key VARCHAR(256) NOT NULL,
    decision VARCHAR(32) NOT NULL,
    decided_by VARCHAR(128) NOT NULL,
    decision_reason MEDIUMTEXT NULL,
    scope_ref VARCHAR(128) NULL,
    decided_at DATETIME(6) NOT NULL,
    PRIMARY KEY (id),
    UNIQUE KEY ${prefix}_reconciliation_call_uk (run_id, call_id),
    KEY ${prefix}_reconciliation_scope_idx (scope_ref, decision, decided_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

INSERT INTO ${prefix}_schema_version (version, applied_at) VALUES (6, CURRENT_TIMESTAMP(6))
ON DUPLICATE KEY UPDATE version = version;

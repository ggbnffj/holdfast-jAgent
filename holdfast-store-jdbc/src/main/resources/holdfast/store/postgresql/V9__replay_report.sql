-- holdfast 二期模式升级到 9：回放报告与一键回放幂等键。
-- 报告只记录回放事实，不改动原会话；文本列存 JSON 报告，条目差异与工具调用都在里面。
-- 幂等键唯一且可空：同一个键只有一个赢家，不带键的写入按回放运行标识覆盖。

CREATE TABLE IF NOT EXISTS ${prefix}_replay_report (
    replay_run_id VARCHAR(128) NOT NULL,
    original_run_id VARCHAR(128) NOT NULL,
    idempotency_key VARCHAR(512) NULL,
    report_json TEXT NOT NULL,
    created_at TIMESTAMP NOT NULL,
    PRIMARY KEY (replay_run_id)
);

CREATE UNIQUE INDEX IF NOT EXISTS ${prefix}_replay_report_key_uk
    ON ${prefix}_replay_report (idempotency_key);
CREATE INDEX IF NOT EXISTS ${prefix}_replay_report_created_idx
    ON ${prefix}_replay_report (created_at);

INSERT INTO ${prefix}_schema_version (version, applied_at) VALUES (9, LOCALTIMESTAMP)
ON CONFLICT (version) DO NOTHING;

-- holdfast 二期模式升级到 4：运行信号收件箱。
-- 等待建立之前到达的信号先落在这里，运行睡下时消费；一个键只服务一次等待。
-- 条目内容仍用文本列存 JSON，不使用数据库的 JSON 类型。

CREATE TABLE IF NOT EXISTS ${prefix}_run_signal (
    run_id BIGINT NOT NULL,
    signal_key VARCHAR(128) NOT NULL,
    delivered_at TIMESTAMP NOT NULL,
    consumed_at TIMESTAMP NULL,
    CONSTRAINT ${prefix}_run_signal_pk PRIMARY KEY (run_id, signal_key)
);

CREATE INDEX IF NOT EXISTS ${prefix}_run_signal_pending_idx
    ON ${prefix}_run_signal (run_id, consumed_at);

INSERT INTO ${prefix}_schema_version (version, applied_at) VALUES (4, LOCALTIMESTAMP)
ON CONFLICT (version) DO NOTHING;

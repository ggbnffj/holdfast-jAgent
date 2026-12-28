-- holdfast 1.0 模式升级到 11：按等待绑定态扫描待补绑运行的索引。
-- 恢复巡检按 quota_bind_state 分页取等待绑定的运行，新增覆盖该筛选与排序的索引。
-- 不修改已发布的 V1 到 V10 脚本。

CREATE INDEX IF NOT EXISTS ${prefix}_run_quota_bind_idx
    ON ${prefix}_run (quota_bind_state, created_at, id);

INSERT INTO ${prefix}_schema_version (version, applied_at) VALUES (11, LOCALTIMESTAMP)
ON CONFLICT (version) DO NOTHING;

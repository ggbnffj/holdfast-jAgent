-- holdfast 1.0 模式升级到 12：终态补结的已绑定未结算凭据扫描索引。
-- 终态对账按非临时凭据的创建时刻与凭据分页扫描，新增覆盖该筛选与排序的索引。
-- 不修改已发布的 V1 到 V11 脚本。

CREATE INDEX IF NOT EXISTS ${prefix}_quota_lease_settle_idx
    ON ${prefix}_quota_lease (is_temporary, created_at, reservation_id);

INSERT INTO ${prefix}_schema_version (version, applied_at) VALUES (12, LOCALTIMESTAMP)
ON CONFLICT (version) DO NOTHING;

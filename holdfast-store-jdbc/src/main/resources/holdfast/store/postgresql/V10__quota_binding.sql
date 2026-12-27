-- holdfast 1.0 模式升级到 10：配额预占与运行的持久关联、临时凭据过期。
-- 运行行新增受理时的临时预占凭据（唯一、可空）与配额绑定态（NONE、PENDING、BOUND），不新增运行状态；
-- 配额租约新增临时标记与到期时刻，绑定后转为非临时并清掉到期时刻。
-- 不修改已发布的 V1 到 V9 脚本。

ALTER TABLE ${prefix}_run ADD COLUMN IF NOT EXISTS quota_reservation_id VARCHAR(128) NULL;
ALTER TABLE ${prefix}_run ADD COLUMN IF NOT EXISTS quota_bind_state VARCHAR(16) NOT NULL DEFAULT 'NONE';

CREATE UNIQUE INDEX IF NOT EXISTS ${prefix}_run_quota_res_idx
    ON ${prefix}_run (quota_reservation_id);

ALTER TABLE ${prefix}_quota_lease ADD COLUMN IF NOT EXISTS is_temporary BOOLEAN NOT NULL DEFAULT TRUE;
ALTER TABLE ${prefix}_quota_lease ADD COLUMN IF NOT EXISTS expires_at TIMESTAMP NULL;

CREATE INDEX IF NOT EXISTS ${prefix}_quota_lease_expiry_idx
    ON ${prefix}_quota_lease (is_temporary, expires_at);

INSERT INTO ${prefix}_schema_version (version, applied_at) VALUES (10, LOCALTIMESTAMP)
ON CONFLICT (version) DO NOTHING;

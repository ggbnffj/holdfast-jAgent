-- holdfast 二期模式升级到 5：审批补齐风险等级与决定理由。
-- 风险等级供审批策略判断谁可以批准；决定理由供唤醒时补写审批决定条目。

ALTER TABLE ${prefix}_approval ADD COLUMN IF NOT EXISTS risk_level VARCHAR(16) NOT NULL DEFAULT 'READ_ONLY';
ALTER TABLE ${prefix}_approval ADD COLUMN IF NOT EXISTS decision_reason TEXT NULL;

INSERT INTO ${prefix}_schema_version (version, applied_at) VALUES (5, LOCALTIMESTAMP)
ON CONFLICT (version) DO NOTHING;

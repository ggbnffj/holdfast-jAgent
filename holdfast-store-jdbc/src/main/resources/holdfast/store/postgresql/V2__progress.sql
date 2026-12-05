-- holdfast 一期模式升级到 2：运行行增加生成中的文本。

ALTER TABLE ${prefix}_run ADD COLUMN IF NOT EXISTS progress_text TEXT;

INSERT INTO ${prefix}_schema_version (version, applied_at) VALUES (2, LOCALTIMESTAMP)
ON CONFLICT (version) DO NOTHING;

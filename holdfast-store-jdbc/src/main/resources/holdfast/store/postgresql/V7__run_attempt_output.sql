-- holdfast 二期模式升级到 7：运行尝试补齐内联模型输出与截断标记。
-- 输出按单条上限截断后内联存储；工具结果仍以条目截断版为准，全文留给大对象端口。

ALTER TABLE ${prefix}_run_attempt ADD COLUMN IF NOT EXISTS output TEXT NULL;
ALTER TABLE ${prefix}_run_attempt ADD COLUMN IF NOT EXISTS output_truncated BOOLEAN NOT NULL DEFAULT FALSE;

INSERT INTO ${prefix}_schema_version (version, applied_at) VALUES (7, LOCALTIMESTAMP)
ON CONFLICT (version) DO NOTHING;

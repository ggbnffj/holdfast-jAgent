-- PostgreSQL 在显式写入固定标识后，把标识序列推进到最大标识之后，便于后续新增写入。
-- 表前缀用 ${prefix} 占位，由加载器替换。

SELECT setval(pg_get_serial_sequence('${prefix}_session', 'id'), COALESCE((SELECT MAX(id) FROM ${prefix}_session), 0) + 1, false);
SELECT setval(pg_get_serial_sequence('${prefix}_run', 'id'), COALESCE((SELECT MAX(id) FROM ${prefix}_run), 0) + 1, false);
SELECT setval(pg_get_serial_sequence('${prefix}_entry', 'id'), COALESCE((SELECT MAX(id) FROM ${prefix}_entry), 0) + 1, false);
SELECT setval(pg_get_serial_sequence('${prefix}_run_input', 'id'), COALESCE((SELECT MAX(id) FROM ${prefix}_run_input), 0) + 1, false);
SELECT setval(pg_get_serial_sequence('${prefix}_tool_call', 'id'), COALESCE((SELECT MAX(id) FROM ${prefix}_tool_call), 0) + 1, false);
SELECT setval(pg_get_serial_sequence('${prefix}_task', 'task_id'), COALESCE((SELECT MAX(task_id) FROM ${prefix}_task), 0) + 1, false);
SELECT setval(pg_get_serial_sequence('${prefix}_approval', 'id'), COALESCE((SELECT MAX(id) FROM ${prefix}_approval), 0) + 1, false);
SELECT setval(pg_get_serial_sequence('${prefix}_reconciliation', 'id'), COALESCE((SELECT MAX(id) FROM ${prefix}_reconciliation), 0) + 1, false);
SELECT setval(pg_get_serial_sequence('${prefix}_run_attempt', 'id'), COALESCE((SELECT MAX(id) FROM ${prefix}_run_attempt), 0) + 1, false);
SELECT setval(pg_get_serial_sequence('${prefix}_quota_usage', 'id'), COALESCE((SELECT MAX(id) FROM ${prefix}_quota_usage), 0) + 1, false);

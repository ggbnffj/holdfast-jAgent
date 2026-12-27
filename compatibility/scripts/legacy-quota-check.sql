-- V9 存量配额凭据的停机核查查询（MySQL 与 PostgreSQL 通用）。
-- 表前缀用 ${prefix} 占位，执行前替换为目标前缀；只读查询，不修改数据。
-- 升级前停写后逐项核对，不按时间猜测旧凭据的归属。

-- 1. 旧凭据与同名运行的关联：reservation_id 恰好等于某条运行标识时，可在人工确认后按该运行事实处置。
SELECT l.reservation_id, l.scope_ref, l.caller_ref, l.period_start, l.reserved_tokens, l.created_at,
       r.id AS run_id, r.status AS run_status, r.finish_cause, r.token_in, r.token_out,
       r.scope_ref AS run_scope, r.request_id
FROM ${prefix}_quota_lease l
LEFT JOIN ${prefix}_run r ON CONCAT('', r.id) = l.reservation_id
ORDER BY l.created_at, l.reservation_id;

-- 2. 无法按标识关联到运行的旧凭据：不能证明是否形成运行，也不能按创建时间猜测归属。
SELECT l.reservation_id, l.scope_ref, l.caller_ref, l.period_start, l.reserved_tokens, l.created_at
FROM ${prefix}_quota_lease l
WHERE NOT EXISTS (SELECT 1 FROM ${prefix}_run r WHERE CONCAT('', r.id) = l.reservation_id)
ORDER BY l.created_at, l.reservation_id;

-- 3. 无法按标识关联时，同作用域下的运行只作为人工核查候选，不作为自动绑定依据。
SELECT l.reservation_id AS lease_id, r.id AS candidate_run_id, r.status, r.finish_cause,
       r.caller_ref, r.scope_ref, r.request_id, r.created_at
FROM ${prefix}_quota_lease l
JOIN ${prefix}_run r ON r.scope_ref = l.scope_ref
WHERE NOT EXISTS (SELECT 1 FROM ${prefix}_run x WHERE CONCAT('', x.id) = l.reservation_id)
ORDER BY l.created_at, r.created_at, r.id;

-- 4. 尚未进入终态的运行：升级前必须先排空、取消或确认可恢复，不能留给配置已知的新实例猜测。
SELECT id, session_id, status, finish_cause, caller_ref, scope_ref, created_at, wake_at
FROM ${prefix}_run
WHERE status NOT IN ('COMPLETED', 'FAILED', 'CANCELLED')
ORDER BY created_at, id;

-- 5. 升级后的遗留凭据：V10 把它们标成临时但没有到期时刻，内核不按时间回收，也不当作已绑定终态补结候选。
SELECT reservation_id, scope_ref, caller_ref, period_start, reserved_tokens, is_temporary, expires_at
FROM ${prefix}_quota_lease
WHERE is_temporary = TRUE AND expires_at IS NULL
ORDER BY created_at, reservation_id;

-- 6. 升级后带配额关联的运行：等待绑定或已绑定的运行应能按持久关联继续恢复，历史 V9 运行应为无配额态。
SELECT id, session_id, status, quota_bind_state, quota_reservation_id, caller_ref, scope_ref, created_at
FROM ${prefix}_run
WHERE quota_bind_state <> 'NONE' OR quota_reservation_id IS NOT NULL
ORDER BY created_at, id;

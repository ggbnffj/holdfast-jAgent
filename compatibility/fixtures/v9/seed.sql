-- holdfast 二期基线 V9 历史数据样例（MySQL 与 PostgreSQL 共用）。
-- 表前缀用 ${prefix} 占位，由加载器替换；所有标识与时间戳固定，重复加载结果一致。
-- 覆盖：完成运行、失败运行、等待审批运行、挂起检查点运行、工具台账、配置快照、
-- 配额用量与预占、对账记录与后继运行、运行尝试、回放报告。

INSERT INTO ${prefix}_config_version (config_hash, agent_key, snapshot, created_at) VALUES
('c0a1b2c3d4e5f60718293a4b5c6d7e8fc0a1b2c3d4e5f60718293a4b5c6d7e8f', 'assistant',
 '{"hash":"c0a1b2c3d4e5f60718293a4b5c6d7e8fc0a1b2c3d4e5f60718293a4b5c6d7e8f","agentKey":"assistant","systemPrompt":"你是业务助理。","modelChannel":"default","tools":["lookupOrder","writeNote"],"mode":"REACT","maxTurns":8,"maxToolCalls":20,"maxTokens":40000,"maxWallClock":"PT5M","defaultBusyPolicy":"FOLLOW_UP","noProgressTurns":3,"parallelism":4,"toolSchemaHashes":{"lookupOrder":"schema-lookup-1","writeNote":"schema-write-1"},"skillHashes":{},"chainedPlan":"","dagPlan":""}',
 '2026-12-01 00:00:00.000000');

INSERT INTO ${prefix}_session (id, agent_key, owner_ref, active_run_id, owner_token, lease_until, created_at) VALUES
(1001, 'assistant', 'alice', NULL, NULL, NULL, '2026-12-01 00:00:00.000000'),
(1002, 'assistant', 'bob', NULL, NULL, NULL, '2026-12-01 00:01:00.000000'),
(1003, 'assistant', 'alice', NULL, NULL, NULL, '2026-12-01 00:02:00.000000'),
(1004, 'assistant', 'carol', NULL, NULL, NULL, '2026-12-01 00:03:00.000000'),
(1005, 'assistant', 'alice', NULL, NULL, NULL, '2026-12-01 00:04:00.000000');

INSERT INTO ${prefix}_run (id, session_id, status, mode, caller_ref, request_id, request_hash, config_hash,
 input_text, finish_cause, turn_count, token_in, token_out, interruptions, wake_at, created_at, finished_at,
 scope_ref, resume_from_run_id, resume_seq) VALUES
(2001, 1001, 'COMPLETED', 'REACT', 'alice', 'req-completed-1', 'reqhash-completed-1',
 'c0a1b2c3d4e5f60718293a4b5c6d7e8fc0a1b2c3d4e5f60718293a4b5c6d7e8f',
 '总结订单 1001', 'GOAL_REACHED', 1, 120, 45, 0, NULL,
 '2026-12-01 00:00:01.000000', '2026-12-01 00:00:05.000000', 'tenant-a', NULL, NULL),
(2002, 1002, 'FAILED', 'REACT', 'bob', 'req-failed-1', 'reqhash-failed-1',
 'c0a1b2c3d4e5f60718293a4b5c6d7e8fc0a1b2c3d4e5f60718293a4b5c6d7e8f',
 '查询订单 1002', 'CALL_FAILED', 1, 80, 0, 0, NULL,
 '2026-12-01 00:01:01.000000', '2026-12-01 00:01:03.000000', 'tenant-a', NULL, NULL),
(2003, 1003, 'WAITING', 'REACT', 'alice', 'req-approval-1', 'reqhash-approval-1',
 'c0a1b2c3d4e5f60718293a4b5c6d7e8fc0a1b2c3d4e5f60718293a4b5c6d7e8f',
 '写入备注 n-1003', NULL, 1, 60, 20, 0, '2026-12-01 00:07:01.000000',
 '2026-12-01 00:02:01.000000', NULL, 'tenant-a', NULL, NULL),
(2004, 1004, 'WAITING', 'REACT', 'carol', 'req-suspend-1', 'reqhash-suspend-1',
 'c0a1b2c3d4e5f60718293a4b5c6d7e8fc0a1b2c3d4e5f60718293a4b5c6d7e8f',
 '补充客户信息', NULL, 1, 50, 30, 0, '2026-12-02 00:03:01.000000',
 '2026-12-01 00:03:01.000000', NULL, 'tenant-b', NULL, NULL),
(2005, 1005, 'FAILED', 'REACT', 'alice', 'req-reconcile-1', 'reqhash-reconcile-1',
 'c0a1b2c3d4e5f60718293a4b5c6d7e8fc0a1b2c3d4e5f60718293a4b5c6d7e8f',
 '写入备注 n-1005', 'RECONCILIATION_REQUIRED', 1, 40, 0, 0, NULL,
 '2026-12-01 00:04:01.000000', '2026-12-01 00:04:03.000000', 'tenant-a', NULL, NULL),
(2006, 1005, 'COMPLETED', 'REACT', 'alice', 'req-reconcile-successor-1', 'reqhash-reconcile-successor-1',
 'c0a1b2c3d4e5f60718293a4b5c6d7e8fc0a1b2c3d4e5f60718293a4b5c6d7e8f',
 '继续：写入备注 n-1005', 'GOAL_REACHED', 1, 60, 20, 0, NULL,
 '2026-12-01 00:05:00.000000', '2026-12-01 00:05:04.000000', 'tenant-a', 2005, 5);

INSERT INTO ${prefix}_entry (id, session_id, run_id, seq, turn_no, schema_version, type, payload, call_id,
 created_at, node_id) VALUES
(3001, 1001, 2001, 1, 0, 1, 'session.created', '{"agentKey":"assistant"}', NULL,
 '2026-12-01 00:00:01.000000', NULL),
(3002, 1001, 2001, 2, 0, 1, 'run.started',
 '{"configHash":"c0a1b2c3d4e5f60718293a4b5c6d7e8fc0a1b2c3d4e5f60718293a4b5c6d7e8f"}', NULL,
 '2026-12-01 00:00:01.000000', NULL),
(3003, 1001, 2001, 3, 1, 1, 'message.user', '{"text":"总结订单 1001","interjection":false}', NULL,
 '2026-12-01 00:00:01.000000', NULL),
(3004, 1001, 2001, 4, 1, 1, 'tool.call',
 '{"callId":"call-1","toolName":"lookupOrder","arguments":"orderId=1001","riskLevel":"READ_ONLY"}', 'call-1',
 '2026-12-01 00:00:02.000000', NULL),
(3005, 1001, 2001, 5, 1, 1, 'tool.result',
 '{"callId":"call-1","status":"SUCCEEDED","content":"order-1001-paid","truncated":false,"sourceIndex":0}', 'call-1',
 '2026-12-01 00:00:02.000000', NULL),
(3006, 1001, 2001, 6, 1, 1, 'message.assistant',
 '{"text":"订单 1001 已支付。","usage":{"inputTokens":120,"outputTokens":45},"finishReason":"STOP"}', NULL,
 '2026-12-01 00:00:04.000000', NULL),
(3007, 1001, 2001, 7, 0, 1, 'run.finished',
 '{"status":"COMPLETED","cause":"GOAL_REACHED","usage":{"inputTokens":120,"outputTokens":45}}', NULL,
 '2026-12-01 00:00:05.000000', NULL),
(3011, 1002, 2002, 1, 0, 1, 'session.created', '{"agentKey":"assistant"}', NULL,
 '2026-12-01 00:01:01.000000', NULL),
(3012, 1002, 2002, 2, 0, 1, 'run.started',
 '{"configHash":"c0a1b2c3d4e5f60718293a4b5c6d7e8fc0a1b2c3d4e5f60718293a4b5c6d7e8f"}', NULL,
 '2026-12-01 00:01:01.000000', NULL),
(3013, 1002, 2002, 3, 1, 1, 'message.user', '{"text":"查询订单 1002","interjection":false}', NULL,
 '2026-12-01 00:01:01.000000', NULL),
(3014, 1002, 2002, 4, 1, 1, 'tool.call',
 '{"callId":"call-f1","toolName":"lookupOrder","arguments":"orderId=1002","riskLevel":"READ_ONLY"}', 'call-f1',
 '2026-12-01 00:01:02.000000', NULL),
(3015, 1002, 2002, 5, 1, 1, 'tool.result',
 '{"callId":"call-f1","status":"FAILED","content":"上游超时","truncated":false,"sourceIndex":0}', 'call-f1',
 '2026-12-01 00:01:02.000000', NULL),
(3016, 1002, 2002, 6, 0, 1, 'run.finished',
 '{"status":"FAILED","cause":"CALL_FAILED","usage":{"inputTokens":80,"outputTokens":0}}', NULL,
 '2026-12-01 00:01:03.000000', NULL),
(3021, 1003, 2003, 1, 0, 1, 'session.created', '{"agentKey":"assistant"}', NULL,
 '2026-12-01 00:02:01.000000', NULL),
(3022, 1003, 2003, 2, 0, 1, 'run.started',
 '{"configHash":"c0a1b2c3d4e5f60718293a4b5c6d7e8fc0a1b2c3d4e5f60718293a4b5c6d7e8f"}', NULL,
 '2026-12-01 00:02:01.000000', NULL),
(3023, 1003, 2003, 3, 1, 1, 'message.user', '{"text":"写入备注 n-1003","interjection":false}', NULL,
 '2026-12-01 00:02:01.000000', NULL),
(3024, 1003, 2003, 4, 1, 1, 'tool.call',
 '{"callId":"call-w1","toolName":"writeNote","arguments":"noteId=n-1003,text=confirmed","riskLevel":"WRITE"}',
 'call-w1', '2026-12-01 00:02:02.000000', NULL),
(3025, 1003, 2003, 5, 1, 1, 'approval.requested',
 '{"callId":"call-w1","toolName":"writeNote","parameters":"noteId=n-1003,text=confirmed","riskLevel":"WRITE","suggestion":"确认写入备注 n-1003","scopeRef":"tenant-a","deadline":"2026-12-01T00:07:01Z"}',
 'call-w1', '2026-12-01 00:02:02.000000', NULL),
(3031, 1004, 2004, 1, 0, 1, 'session.created', '{"agentKey":"assistant"}', NULL,
 '2026-12-01 00:03:01.000000', NULL),
(3032, 1004, 2004, 2, 0, 1, 'run.started',
 '{"configHash":"c0a1b2c3d4e5f60718293a4b5c6d7e8fc0a1b2c3d4e5f60718293a4b5c6d7e8f"}', NULL,
 '2026-12-01 00:03:01.000000', NULL),
(3033, 1004, 2004, 3, 1, 1, 'message.user', '{"text":"补充客户信息","interjection":false}', NULL,
 '2026-12-01 00:03:01.000000', NULL),
(3034, 1004, 2004, 4, 1, 1, 'message.assistant',
 '{"text":"请提供客户编号。","usage":{"inputTokens":50,"outputTokens":30},"finishReason":"STOP"}', NULL,
 '2026-12-01 00:03:02.000000', NULL),
(3041, 1005, 2005, 1, 0, 1, 'session.created', '{"agentKey":"assistant"}', NULL,
 '2026-12-01 00:04:01.000000', NULL),
(3042, 1005, 2005, 2, 0, 1, 'run.started',
 '{"configHash":"c0a1b2c3d4e5f60718293a4b5c6d7e8fc0a1b2c3d4e5f60718293a4b5c6d7e8f"}', NULL,
 '2026-12-01 00:04:01.000000', NULL),
(3043, 1005, 2005, 3, 1, 1, 'message.user', '{"text":"写入备注 n-1005","interjection":false}', NULL,
 '2026-12-01 00:04:01.000000', NULL),
(3044, 1005, 2005, 4, 1, 1, 'tool.call',
 '{"callId":"call-r1","toolName":"writeNote","arguments":"noteId=n-1005,text=verified","riskLevel":"WRITE"}',
 'call-r1', '2026-12-01 00:04:02.000000', NULL),
(3045, 1005, 2005, 5, 0, 1, 'run.finished',
 '{"status":"FAILED","cause":"RECONCILIATION_REQUIRED","usage":{"inputTokens":40,"outputTokens":0}}', NULL,
 '2026-12-01 00:04:03.000000', NULL),
(3046, 1005, 2006, 6, 0, 1, 'run.started',
 '{"configHash":"c0a1b2c3d4e5f60718293a4b5c6d7e8fc0a1b2c3d4e5f60718293a4b5c6d7e8f"}', NULL,
 '2026-12-01 00:05:00.000000', NULL),
(3047, 1005, 2006, 7, 0, 1, 'reconciliation.decided',
 '{"callId":"call-r1","decision":"SUCCEEDED","decidedBy":"ops-lead","reason":"人工确认已写入","decidedAt":"2026-12-01T00:04:30Z","originalRunId":"2005"}',
 'call-r1', '2026-12-01 00:05:00.000000', NULL),
(3048, 1005, 2006, 8, 1, 1, 'tool.result',
 '{"callId":"call-r1","status":"SUCCEEDED","content":"人工确认：已写入","truncated":false,"sourceIndex":0}', 'call-r1',
 '2026-12-01 00:05:01.000000', NULL),
(3049, 1005, 2006, 9, 1, 1, 'message.assistant',
 '{"text":"已继续并确认写入。","usage":{"inputTokens":60,"outputTokens":20},"finishReason":"STOP"}', NULL,
 '2026-12-01 00:05:03.000000', NULL),
(3050, 1005, 2006, 10, 0, 1, 'run.finished',
 '{"status":"COMPLETED","cause":"GOAL_REACHED","usage":{"inputTokens":60,"outputTokens":20}}', NULL,
 '2026-12-01 00:05:04.000000', NULL);

INSERT INTO ${prefix}_tool_call (id, run_id, call_id, tool_name, risk_level, replay_safe, status,
 idempotency_key, duration_ms) VALUES
(4001, 2001, 'call-1', 'lookupOrder', 'READ_ONLY', TRUE, 'FINISHED', '2001:call-1', 15),
(4002, 2002, 'call-f1', 'lookupOrder', 'READ_ONLY', TRUE, 'FINISHED', '2002:call-f1', 200),
(4003, 2003, 'call-w1', 'writeNote', 'WRITE', FALSE, 'PENDING', '2003:call-w1', 0),
(4004, 2005, 'call-r1', 'writeNote', 'WRITE', FALSE, 'DISPATCHING', '2005:call-r1', 0);

INSERT INTO ${prefix}_run_wait (run_id, signal_keys, deadline, checkpoint, reason, status, created_at, closed_at) VALUES
(2003, '{"keys":["approval:2003:call-w1"]}', '2026-12-01 00:07:01.000000',
 '{"cursor":"approval:call-w1"}', 'APPROVAL', 'OPEN', '2026-12-01 00:02:02.000000', NULL),
(2004, '{"keys":["input:2004"]}', '2026-12-02 00:03:01.000000',
 '{"phase":"await_input","nextSeq":4}', 'USER_INPUT', 'OPEN', '2026-12-01 00:03:02.000000', NULL);

INSERT INTO ${prefix}_approval (id, run_id, call_id, tool_name, parameters, suggestion, status, approver_ref,
 decided_at, deadline, scope_ref, created_at, risk_level, decision_reason) VALUES
(5001, 2003, 'call-w1', 'writeNote', 'noteId=n-1003,text=confirmed', '确认写入备注 n-1003', 'PENDING',
 NULL, NULL, '2026-12-01 00:07:01.000000', 'tenant-a', '2026-12-01 00:02:02.000000', 'WRITE', NULL);

INSERT INTO ${prefix}_reconciliation (id, run_id, call_id, tool_name, parameters, idempotency_key,
 decision, decided_by, decision_reason, scope_ref, decided_at) VALUES
(6001, 2005, 'call-r1', 'writeNote', 'noteId=n-1005,text=verified', '2005:call-r1', 'SUCCEEDED',
 'ops-lead', '人工确认已写入', 'tenant-a', '2026-12-01 00:04:30.000000');

INSERT INTO ${prefix}_run_attempt (id, run_id, attempt_no, model, error_category, token_in, token_out,
 config_hash, skill_hash, started_at, finished_at, result_ref, output, output_truncated) VALUES
(7001, 2001, 1, 'example-model', NULL, 120, 45,
 'c0a1b2c3d4e5f60718293a4b5c6d7e8fc0a1b2c3d4e5f60718293a4b5c6d7e8f', NULL,
 '2026-12-01 00:00:02.000000', '2026-12-01 00:00:04.000000', NULL, '订单 1001 已支付。', FALSE),
(7002, 2002, 1, 'example-model', 'TIMEOUT', 80, 0,
 'c0a1b2c3d4e5f60718293a4b5c6d7e8fc0a1b2c3d4e5f60718293a4b5c6d7e8f', NULL,
 '2026-12-01 00:01:02.000000', '2026-12-01 00:01:03.000000', NULL, '', FALSE);

INSERT INTO ${prefix}_quota_usage (id, scope_ref, caller_ref, period_start, runs, tokens, updated_at) VALUES
(8001, 'tenant-a', 'alice', '2026-12-01 00:00:00.000000', 6, 877, '2026-12-01 00:05:04.000000');

INSERT INTO ${prefix}_quota_lease (reservation_id, scope_ref, caller_ref, period_start, reserved_tokens, created_at) VALUES
('2003', 'tenant-a', 'alice', '2026-12-01 00:00:00.000000', 256, '2026-12-01 00:02:01.000000'),
('res-2026-12-01-orphan', 'tenant-a', 'alice', '2026-12-01 00:00:00.000000', 256, '2026-12-01 00:04:30.000000');

INSERT INTO ${prefix}_replay_report (replay_run_id, original_run_id, idempotency_key, report_json, created_at) VALUES
('replay-9001', '2002', 'replay-key-1',
 '{"originalRunId":"2002","replayRunId":"replay-9001","replaySessionId":"replay-session-9001","mode":"FULL","status":"COMPLETED","finishCause":"GOAL_REACHED","usage":{"inputTokens":80,"outputTokens":0},"configHashMatched":true,"skillHashMatched":true,"entriesMatch":true,"entryDifferences":[],"toolCalls":[{"callId":"call-f1","toolName":"lookupOrder","arguments":"orderId=1002","source":"RECORDED","recordedStatus":"FAILED","replayedStatus":"FAILED","paired":true}],"elapsedMillis":25,"failureReason":null}',
 '2026-12-01 00:06:00.000000');

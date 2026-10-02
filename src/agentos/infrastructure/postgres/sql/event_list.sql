-- 加载 Session 事件流，可从指定 sequence 后分页加载，按 sequence 升序
-- 参数：$1=session_id, $2=tenant_id, $3=after_sequence（NULL 时从头加载）
SELECT id, tenant_id, session_id, task_id, event_type,
       payload, schema_version, sequence, step_index,
       correlation_id, occurred_at
FROM agent_events
WHERE session_id = $1
  AND tenant_id = $2
  AND ($3::bigint IS NULL OR sequence > $3)
ORDER BY sequence ASC;

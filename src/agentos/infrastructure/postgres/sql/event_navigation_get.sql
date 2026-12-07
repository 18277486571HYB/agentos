-- 读取单个 Event Chain 导航节点。
-- $1 tenant_id, $2 session_id, $3 event_id
SELECT tenant_id, session_id, event_id, sequence, prev_event_id, next_event_id
FROM agent_event_navigation
WHERE tenant_id = $1
  AND session_id = $2
  AND event_id = $3

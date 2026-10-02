-- 按租户和 ID 查询 Session
-- 参数：$1=session_id, $2=tenant_id
SELECT id, tenant_id, agent_id, agent_version_id, user_id, title,
       status, metadata, created_at, updated_at
FROM sessions
WHERE id = $1
  AND tenant_id = $2;

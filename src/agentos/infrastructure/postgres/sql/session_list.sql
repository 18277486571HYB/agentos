-- 分页列出 Agent 下的 Session，按 created_at 降序
-- 参数：$1=agent_id, $2=tenant_id, $3=limit, $4=offset
SELECT id, tenant_id, agent_id, agent_version_id, user_id, title,
       status, metadata, created_at, updated_at
FROM sessions
WHERE agent_id = $1
  AND tenant_id = $2
ORDER BY created_at DESC
LIMIT $3 OFFSET $4;

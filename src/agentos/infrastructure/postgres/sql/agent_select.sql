-- 按租户和 ID 查询 Agent
-- 参数：$1=agent_id, $2=tenant_id
SELECT id, tenant_id, name, slug, description, status, created_at, updated_at, default_for
FROM agents
WHERE id = $1
  AND tenant_id = $2;

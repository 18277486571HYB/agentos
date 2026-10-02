-- 按租户和运行 ID 查询 agent_runs，天然隔离租户
-- 参数：$1=tenant_id, $2=id
SELECT id, tenant_id, agent_id, status, metadata, created_at, updated_at, finished_at
FROM agent_runs
WHERE tenant_id = $1
  AND id = $2;

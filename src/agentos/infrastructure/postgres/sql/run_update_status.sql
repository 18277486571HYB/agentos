-- 按租户和 ID 更新 agent_runs 的状态，天然隔离租户
-- 参数：$1=status, $2=updated_at, $3=finished_at, $4=tenant_id, $5=id
UPDATE agent_runs
SET
    status     = $1,
    updated_at = $2,
    finished_at = $3
WHERE tenant_id = $4
  AND id        = $5
RETURNING id, tenant_id, agent_id, status, metadata, created_at, updated_at, finished_at;

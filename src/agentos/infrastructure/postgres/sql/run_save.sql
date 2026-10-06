-- 新增或更新一条 agent_runs 记录。
-- 仅允许同一租户更新已有记录，避免 ID 冲突造成跨租户写入。
-- 参数顺序：$1=id, $2=tenant_id, $3=agent_id, $4=status, $5=metadata,
--           $6=created_at, $7=updated_at, $8=finished_at
INSERT INTO agent_runs (id, tenant_id, agent_id, status, metadata, created_at, updated_at, finished_at)
VALUES ($1, $2, $3, $4, $5::jsonb, $6, $7, $8)
ON CONFLICT (id) DO UPDATE SET
    status      = EXCLUDED.status,
    metadata    = EXCLUDED.metadata,
    updated_at  = EXCLUDED.updated_at,
    finished_at = EXCLUDED.finished_at
WHERE agent_runs.tenant_id = EXCLUDED.tenant_id
RETURNING id, tenant_id, agent_id, status, metadata, created_at, updated_at, finished_at;

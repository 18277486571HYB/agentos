-- 插入一条新的 agent_runs 记录
-- 参数顺序：$1=id, $2=tenant_id, $3=agent_id, $4=status, $5=metadata, $6=created_at, $7=updated_at
INSERT INTO agent_runs (id, tenant_id, agent_id, status, metadata, created_at, updated_at)
VALUES ($1, $2, $3, $4, $5::jsonb, $6, $7)
RETURNING id, tenant_id, agent_id, status, metadata, created_at, updated_at, finished_at;

-- 新增或更新 Session（幂等 upsert）
-- 参数：$1=id, $2=tenant_id, $3=agent_id, $4=agent_version_id, $5=user_id,
--       $6=title, $7=status, $8=metadata, $9=created_at, $10=updated_at
INSERT INTO sessions (id, tenant_id, agent_id, agent_version_id, user_id,
                      title, status, metadata, created_at, updated_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8::jsonb, $9, $10)
ON CONFLICT (id) DO UPDATE
    SET title      = EXCLUDED.title,
        status     = EXCLUDED.status,
        metadata   = EXCLUDED.metadata,
        updated_at = EXCLUDED.updated_at
RETURNING id, tenant_id, agent_id, agent_version_id, user_id,
          title, status, metadata, created_at, updated_at;

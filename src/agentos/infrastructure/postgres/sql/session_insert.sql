-- 新增或更新 Session（幂等 upsert）
-- 参数：$1=id, $2=tenant_id, $3=user_id, $4=title, $5=status,
--       $6=metadata, $7=config, $8=created_at, $9=updated_at
INSERT INTO sessions (id, tenant_id, user_id, title, status, metadata, config,
                      created_at, updated_at)
VALUES ($1, $2, $3, $4, $5, $6::jsonb, $7::jsonb, $8, $9)
ON CONFLICT (id) DO UPDATE
    SET title      = EXCLUDED.title,
        status     = EXCLUDED.status,
        metadata   = EXCLUDED.metadata,
        config     = EXCLUDED.config,
        updated_at = EXCLUDED.updated_at
RETURNING id, tenant_id, user_id, title, status, metadata, config,
          created_at, updated_at;

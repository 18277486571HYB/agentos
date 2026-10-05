-- 新增或更新 Agent（幂等 upsert）
-- 参数：$1=id, $2=tenant_id, $3=name, $4=slug, $5=description, $6=status, $7=created_at, $8=updated_at, $9=default_for
INSERT INTO agents (id, tenant_id, name, slug, description, status, created_at, updated_at, default_for)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
ON CONFLICT (id) DO UPDATE
    SET name        = EXCLUDED.name,
        description = EXCLUDED.description,
        status      = EXCLUDED.status,
        default_for = EXCLUDED.default_for,
        updated_at  = EXCLUDED.updated_at
RETURNING id, tenant_id, name, slug, description, status, created_at, updated_at, default_for;

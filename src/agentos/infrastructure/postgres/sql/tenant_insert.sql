-- 新增或更新租户（幂等 upsert；slug 冲突时更新 name/status/updated_at）
-- 参数：$1=id, $2=slug, $3=name, $4=status, $5=created_at, $6=updated_at
INSERT INTO tenants (id, slug, name, status, created_at, updated_at)
VALUES ($1, $2, $3, $4, $5, $6)
ON CONFLICT (id) DO UPDATE
    SET name       = EXCLUDED.name,
        status     = EXCLUDED.status,
        updated_at = EXCLUDED.updated_at
RETURNING id, slug, name, status, created_at, updated_at;

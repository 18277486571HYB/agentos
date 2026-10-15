-- 新增或更新租户（幂等 upsert；slug 冲突时更新 name/status/dsn/updated_at）
-- 参数：$1=id, $2=slug, $3=name, $4=status, $5=dsn, $6=created_at, $7=updated_at
INSERT INTO tenants (id, slug, name, status, dsn, created_at, updated_at)
VALUES ($1, $2, $3, $4, $5, $6, $7)
ON CONFLICT (id) DO UPDATE
    SET name       = EXCLUDED.name,
        status     = EXCLUDED.status,
        dsn        = EXCLUDED.dsn,
        updated_at = EXCLUDED.updated_at
RETURNING id, slug, name, status, dsn, created_at, updated_at;

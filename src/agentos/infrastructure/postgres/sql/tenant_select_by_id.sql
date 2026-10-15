-- 按 UUID 主键查询租户
-- 参数：$1=id（UUID）
SELECT id, slug, name, status, dsn, created_at, updated_at
FROM tenants
WHERE id = $1;
